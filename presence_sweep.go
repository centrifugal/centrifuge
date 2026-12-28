package centrifuge

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/redis/rueidis"
)

// The presence expiry sweep of RedisPresenceManager (LeaveOnExpire). Without it
// reads delete expired entries, the presence keys expire with their last entry,
// and no leave is published for either.
//
// The nodes remove expired presence entries and publish the leaves of the
// entries added with join/leave (the mark), so the clients of a crashed node
// leave, up to TTL + a few sweep intervals late. A sweep index (a zset of
// channels, scored no later than the channel's earliest expiry the sweep is
// responsible for) tells which channels are due. Refreshes move the score on,
// so a channel is only due when some entry was not refreshed: a removal was
// lost. presence_sweep.lua does a channel in one call (find, delete, publish,
// rescore), so concurrent sweepers and a sweeper crashing are safe. The nodes share the reads of an
// index (sharedReadTurn), so their number, and the channels swept by several
// nodes at once, do not grow with nodes. After a read a node waits for the
// earliest channel, at most a presence TTL. Presence reads only leave expired
// entries out: a read deleting an entry would be a removal without a leave, and
// the next presence update would publish a second join.
//
// The index must share the slot of the presence keys, which the scripts
// update it with: standalone Redis (one index per shard), Redis Cluster with
// sharded PUB/SUB (one per partition). In a Redis Cluster without partitions
// presence keys are tagged by channel and the index could not be updated
// atomically with them: LeaveOnExpire is refused.

const (
	// defaultPresenceSweepInterval is the default interval of the sweep, see
	// RedisPresenceManager.sweepInterval.
	defaultPresenceSweepInterval = 10 * time.Second
	// presenceSweepChannelBatch is the most due channels taken from an index
	// per round; rounds repeat until none is due.
	presenceSweepChannelBatch = 1000
	// presenceSweepEntryBatch is the most entries one sweep call removes, and
	// separately the most expired users (user mapping); a channel with more
	// stays due and is taken again in the next round.
	presenceSweepEntryBatch = 1000
	// presenceSweepConcurrency is the number of sweep calls in flight per
	// index key.
	presenceSweepConcurrency = 16
)

// sweepEnabled reports whether the shard has the sweep (see above).
func (m *RedisPresenceManager) sweepEnabled(s *RedisShard) bool {
	return redisPresenceSweeps(s, m.config)
}

// redisPresenceSweeps tells whether a shard's presence is swept: with
// LeaveOnExpire, which needs the co-located sweep index. A Redis Cluster only
// has it with sharded PUB/SUB partitions.
func redisPresenceSweeps(s *RedisShard, config RedisPresenceManagerConfig) bool {
	return config.LeaveOnExpire && (!s.isCluster || config.NumShardedPubSubPartitions > 0)
}

// sweepKeyExpireSeconds is the expiry of a channel's presence keys with the
// sweep: they outlive the last entry by a grace, so the sweep sees it expire
// and publishes its leave before Redis drops the keys. An index not read for
// many intervals in a row is very unlikely (sharedReadTurn).
func (m *RedisPresenceManager) sweepKeyExpireSeconds() int {
	ttl := int(m.config.PresenceTTL.Seconds())
	return ttl + max(ttl, 10, int((10*m.sweepInterval()).Seconds()))
}

// sweepInterval is the interval of the sweep. Not short by default: a leave of
// a client whose node crashed comes a presence TTL late anyway, and what reads
// return does not depend on the sweep.
func (m *RedisPresenceManager) sweepInterval() time.Duration {
	if m.config.sweepInterval > 0 {
		return m.config.sweepInterval
	}
	return min(defaultPresenceSweepInterval, max(m.config.PresenceTTL/6, time.Second))
}

// sweepOnlyExpireSeconds is the expiry of what only the sweep removes: a
// channel's mark key, the sweep index, and marked entries' fields in hash field
// TTL mode. Without it they would stay in Redis for good once no node sweeps
// (all nodes gone, or the sweep off). Refreshes renew it when they move the
// channel's index score on, the sweep on each visit of a channel: one of them
// comes about once per entry TTL while the channel has entries, so it is long:
// a sweep held off by Redis errors never lets it run out under live entries. It outlives the presence keys (sweepKeyExpire), whose
// expiry drops the infos a leave needs anyway.
func sweepOnlyExpireSeconds(sweepKeyExpire int) int {
	return max(int(time.Hour.Seconds()), 4*sweepKeyExpire)
}

func (m *RedisPresenceManager) sweepIndexPrefix() string {
	return m.sweepIndexBase
}

// sweepIndexKey is the sweep index the channel is in.
func (m *RedisPresenceManager) sweepIndexKey(s *RedisShard, ch string) string {
	if !m.useShardedPubSub(s) {
		return m.sweepIndexPrefix()
	}
	return m.sweepIndexPrefix() + ".{" + m.pubSubPartitionHashTag(m.partition(ch)) + "}"
}

// sweepIndexKeyOrSlot is the sweep index key passed to presence_add.lua: in
// a cluster without the sweep a key of the channel's slot instead, which the
// script does not use (a script's keys must share a slot).
func (m *RedisPresenceManager) sweepIndexKeyOrSlot(s *RedisShard, ch string) string {
	if !m.sweepEnabled(s) {
		return string(m.presenceHashKey(s, ch))
	}
	return m.sweepIndexKey(s, ch)
}

// sweepIndexKeys are the index keys of a shard.
func (m *RedisPresenceManager) sweepIndexKeys(s *RedisShard) []string {
	if !m.useShardedPubSub(s) {
		return []string{m.sweepIndexPrefix()}
	}
	keys := make([]string, 0, m.config.NumShardedPubSubPartitions)
	for i := 0; i < m.config.NumShardedPubSubPartitions; i++ {
		keys = append(keys, m.sweepIndexPrefix()+".{"+m.pubSubPartitionHashTag(i)+"}")
	}
	return keys
}

// startSweep starts a sweep loop per index key of every shard with the sweep.
// The sweep starts held: the node may start just after an outage of Redis it
// didn't see, while the clients of other nodes have not updated their expired
// entries yet. The hold is there without the sweep too: other loops which act on
// expired presence go by it.
func (m *RedisPresenceManager) startSweep() {
	interval := m.sweepInterval()
	for _, s := range m.shards {
		m.holdSweep(s, errPresenceSweepStarted)
		if !m.sweepEnabled(s) {
			continue
		}
		for _, key := range m.sweepIndexKeys(s) {
			go m.runSweep(s, key, interval)
		}
	}
}

// holdSweep puts off this node's sweep of the shard after an error on it:
// presence updates may have failed meanwhile (Redis unavailable), so entries
// of live clients may have expired. Until every live client of the node had
// one presence update after the error, the sweep would publish their leaves,
// and their next update a join. The error is a failed presence call or sweep
// call, or the node's presence PUB/SUB connection to the shard lost and
// subscribed again (pubSubLoopHold): every node keeps that connection, so
// after an outage of the shard every node holds its sweep, from when Redis is
// back, also one without clients or waiting idle through it. With
// SubscribeOnReplica that connection is to a replica, which an outage of the
// primary does not end: only the node's failed calls hold its sweep then. A
// node which could reach Redis while another could not keeps sweeping, and
// the clients of a node cut off from Redis leave as if it crashed.
func (m *RedisPresenceManager) holdSweep(s *RedisShard, err error) {
	if err == nil || rueidis.IsRedisNil(err) {
		return
	}
	hold := m.sweepHold[s]
	if hold == nil {
		return
	}
	until := m.now().Add(m.sweepHoldDuration()).UnixNano()
	for {
		cur := hold.Load()
		if cur >= until || hold.CompareAndSwap(cur, until) {
			return
		}
	}
}

// sweepHoldDuration is how long holdSweep puts the sweep off: a presence
// update interval of the node's clients and a sweep interval.
func (m *RedisPresenceManager) sweepHoldDuration() time.Duration {
	updateInterval := 25 * time.Second
	if m.node != nil && m.node.config.ClientPresenceUpdateInterval > 0 {
		updateInterval = m.node.config.ClientPresenceUpdateInterval
	}
	return updateInterval + m.sweepInterval()
}

// sweepHeld reports whether the sweep of the shard is put off (holdSweep).
func (m *RedisPresenceManager) sweepHeld(s *RedisShard) bool {
	hold := m.sweepHold[s]
	return hold != nil && m.now().UnixNano() < hold.Load()
}

func (m *RedisPresenceManager) runSweep(s *RedisShard, indexKey string, interval time.Duration) {
	// Spread the first round, nodes start together.
	wait := time.Duration(randSource.Int63n(int64(interval)))
	for {
		timer := time.NewTimer(wait)
		select {
		case <-m.closeCh:
			timer.Stop()
			return
		case <-timer.C:
		}
		if !m.node.sharedReadTurn() {
			wait = interval
			continue
		}
		wait = m.sweepIndex(s, indexKey, interval)
	}
}

// sweepIdleWait is how long a sweep loop may wait when the earliest channel of
// its index is due at the unix second next (0: the index is empty). A channel
// indexed meanwhile is due no earlier than a presence TTL from now (the score
// of a new entry is its expiry), so an idle index is read once per presence
// TTL instead of once per interval, and no leave comes later for it. A node
// whose clock is behind ours indexes channels earlier by the difference.
func (m *RedisPresenceManager) sweepIdleWait(now, next int64, interval time.Duration) time.Duration {
	wait := m.config.PresenceTTL
	if m.config.sweepIdleWaitMax > 0 {
		wait = m.config.sweepIdleWaitMax
	}
	if next > 0 {
		wait = min(wait, time.Duration(next-now)*time.Second)
	}
	return max(wait, interval)
}

// sweepIndex sweeps the due channels of one index key; returns how long to
// wait before the next call.
func (m *RedisPresenceManager) sweepIndex(s *RedisShard, indexKey string, interval time.Duration) time.Duration {
	channelBatch := presenceSweepChannelBatch
	if m.config.sweepChannelBatch > 0 {
		channelBatch = m.config.sweepChannelBatch
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-m.closeCh:
			cancel()
		case <-ctx.Done():
		}
	}()
	for {
		// Checked every round: an error in the previous round holds the
		// sweep, and its failed channels stay due, so another round would
		// take them again at once.
		if m.sweepHeld(s) {
			return interval
		}
		now := m.now().Unix()
		// The earliest channel first: when it is not due yet, the loop
		// waits for it (sweepIdleWait), one read per wait.
		first, err := s.client.Do(ctx, s.client.B().Zrange().Key(indexKey).Min("0").Max("0").Withscores().Build()).AsZScores()
		if err != nil {
			if ctx.Err() == nil {
				m.holdSweep(s, err)
				m.node.logger.log(newErrorLogEntry(err, "error reading presence sweep index", map[string]any{"error": err.Error()}))
			}
			return interval
		}
		if len(first) == 0 {
			return m.sweepIdleWait(now, 0, interval)
		}
		if next := int64(first[0].Score); next > now {
			return m.sweepIdleWait(now, next, interval)
		}
		cmd := s.client.B().Zrangebyscore().Key(indexKey).Min("-inf").Max(strconv.FormatInt(now, 10)).Limit(0, int64(channelBatch)).Build()
		channels, err := s.client.Do(ctx, cmd).AsStrSlice()
		if err != nil {
			if ctx.Err() == nil {
				m.holdSweep(s, err)
				m.node.logger.log(newErrorLogEntry(err, "error reading presence sweep index", map[string]any{"error": err.Error()}))
			}
			return interval
		}
		if len(channels) == 0 {
			return interval
		}
		sem := make(chan struct{}, presenceSweepConcurrency)
		var wg sync.WaitGroup
		for _, ch := range channels {
			sem <- struct{}{}
			wg.Add(1)
			go func(ch string) {
				defer wg.Done()
				defer func() { <-sem }()
				if _, err := m.sweepChannel(ctx, s, ch, now); err != nil && ctx.Err() == nil {
					m.node.logger.log(newErrorLogEntry(err, "error sweeping presence", map[string]any{"channel": ch, "error": err.Error()}))
				}
			}(ch)
		}
		wg.Wait()
		if ctx.Err() != nil {
			return interval
		}
		// Another round until nothing is due: a call removes a batch of a
		// channel's entries, and the rest must not wait for the interval.
	}
}

// sweepChannel runs presence_sweep.lua for one channel; returns the number of
// leaves published.
func (m *RedisPresenceManager) sweepChannel(ctx context.Context, s *RedisShard, ch string, now int64) (int64, error) {
	keys := []string{
		string(m.presenceSetKey(s, ch)),
		string(m.presenceHashKey(s, ch)),
		string(m.userSetKey(s, ch)),
		string(m.userHashKey(s, ch)),
		string(m.markKey(s, ch)),
		m.sweepIndexKey(s, ch),
		string(m.orderKey(s, ch)),
	}
	entryBatch := presenceSweepEntryBatch
	if m.config.sweepEntryBatch > 0 {
		entryBatch = m.config.sweepEntryBatch
	}
	args := []string{
		strconv.FormatInt(now, 10), ch, m.useUserMappingArg(ch), m.useHashFieldTTLArg(),
		strconv.Itoa(entryBatch), m.eventChannelID(s, ch), m.publishCommandArg(s),
		strconv.Itoa(sweepOnlyExpireSeconds(m.sweepKeyExpireSeconds())),
		boolArg(m.ordered(ch)),
	}
	resp := m.sweepScript.Exec(ctx, s.client, keys, args)
	s.noteError(resp.Error())
	if ctx.Err() == nil {
		m.holdSweep(s, resp.Error())
	}
	if err := resp.Error(); err != nil {
		if rueidis.IsRedisNil(err) {
			return 0, nil
		}
		return 0, err
	}
	n, err := resp.AsInt64()
	if err == nil && n > 0 {
		m.node.metrics.addPresenceSweepLeaves(n)
	}
	return n, err
}
