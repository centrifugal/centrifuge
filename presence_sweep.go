package centrifuge

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/redis/rueidis"
)

// The presence expiry sweep of RedisPresenceManager.
//
// Every node removes expired presence entries and publishes the leaves of
// the entries added with join/leave (the mark), so the clients of a crashed
// node leave, up to TTL + sweep interval late. A sweep index (a zset of
// channels, scored no later than the channel's earliest expiry the sweep is
// responsible for) tells which channels are due; presence_sweep.lua does a
// channel in one call (find, delete, publish, rescore), so concurrent
// sweepers and a sweeper crashing are safe. Reads then only leave expired
// entries out: a read deleting an entry would be a removal without a leave,
// and the next presence update would publish a second join.
//
// The index must share the slot of the presence keys, which the scripts
// update it with: standalone Redis (one index per shard), Redis Cluster with
// sharded PUB/SUB (one per partition). In a Redis Cluster without partitions
// presence keys are tagged by channel and the index could not be updated
// atomically with them: there is no sweep, reads delete expired entries as
// before, and the clients of a crashed node get no leave.

const (
	// defaultPresenceSweepInterval is how often a node sweeps.
	defaultPresenceSweepInterval = time.Second
	// presenceSweepChannelBatch is the most due channels taken from an index
	// per round; the round repeats while it gets that many.
	presenceSweepChannelBatch = 1000
	// presenceSweepEntryBatch is the most entries one sweep call removes, and
	// separately the most expired users (user mapping); a channel with more
	// stays due and is taken again.
	presenceSweepEntryBatch = 1000
	// presenceSweepConcurrency is the number of sweep calls in flight per
	// index key.
	presenceSweepConcurrency = 16
)

// sweepEnabled reports whether the shard has the sweep (see above).
func (m *RedisPresenceManager) sweepEnabled(s *RedisShard) bool {
	return redisPresenceSweeps(s, m.config)
}

// redisPresenceSweeps tells whether a shard's presence is swept: it needs
// the co-located sweep index, which a Redis Cluster only has with sharded
// PUB/SUB partitions.
func redisPresenceSweeps(s *RedisShard, config RedisPresenceManagerConfig) bool {
	if config.sweepInterval < 0 {
		return false
	}
	return !s.isCluster || config.NumShardedPubSubPartitions > 0
}

// sweepKeyExpireSeconds is the expiry of a channel's presence keys with the
// sweep: they outlive the last entry by a grace, so the sweep sees it expire
// and publishes its leave before Redis drops the keys.
func (m *RedisPresenceManager) sweepKeyExpireSeconds() int {
	ttl := int(m.config.PresenceTTL.Seconds())
	return ttl + max(ttl, 10)
}

// sweepOnlyExpireSeconds is the expiry of what only the sweep removes: a
// channel's mark key, the sweep index, and marked entries' fields in hash field
// TTL mode. Without it they would stay in Redis for good once no node sweeps
// (all nodes gone, or the sweep off). The sweep renews it on each visit of a
// channel, which comes at least once per entry TTL while the channel has
// entries, so it is long: a sweep held off by Redis errors never lets it run
// out under live entries. It outlives the presence keys (sweepKeyExpire), whose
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
func (m *RedisPresenceManager) startSweep() {
	interval := m.config.sweepInterval
	if interval < 0 {
		return
	}
	if interval == 0 {
		interval = defaultPresenceSweepInterval
	}
	for _, s := range m.shards {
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
// and their next update a join. A node which could not reach Redis does not
// sweep the clients of other nodes either; a node which could keeps sweeping,
// and the clients of a node cut off from Redis leave as if it crashed.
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
	sweepInterval := m.config.sweepInterval
	if sweepInterval <= 0 {
		sweepInterval = defaultPresenceSweepInterval
	}
	return updateInterval + sweepInterval
}

// sweepHeld reports whether the sweep of the shard is put off (holdSweep).
func (m *RedisPresenceManager) sweepHeld(s *RedisShard) bool {
	hold := m.sweepHold[s]
	return hold != nil && m.now().UnixNano() < hold.Load()
}

func (m *RedisPresenceManager) runSweep(s *RedisShard, indexKey string, interval time.Duration) {
	// Spread the first round, nodes start together.
	select {
	case <-m.closeCh:
		return
	case <-time.After(time.Duration(randSource.Int63n(int64(interval)))):
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		m.sweepIndex(s, indexKey)
		select {
		case <-m.closeCh:
			return
		case <-ticker.C:
		}
	}
}

// sweepIndex sweeps the due channels of one index key.
func (m *RedisPresenceManager) sweepIndex(s *RedisShard, indexKey string) {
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
			return
		}
		now := m.now().Unix()
		cmd := s.client.B().Zrangebyscore().Key(indexKey).Min("-inf").Max(strconv.FormatInt(now, 10)).Limit(0, int64(channelBatch)).Build()
		channels, err := s.client.Do(ctx, cmd).AsStrSlice()
		if err != nil {
			if ctx.Err() == nil {
				m.holdSweep(s, err)
				m.node.logger.log(newErrorLogEntry(err, "error reading presence sweep index", map[string]any{"error": err.Error()}))
			}
			return
		}
		if len(channels) == 0 {
			return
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
		if len(channels) < channelBatch || ctx.Err() != nil {
			return
		}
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
