//go:build integration

package centrifuge

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// newRedisSweepManager is newRedisJoinLeaveManager with the sweep interval
// (an hour: the loop stays idle and the test sweeps itself) and a clock the test moves.
func newRedisSweepManager(t *testing.T, c redisJoinLeaveCase, prefix string, h PresenceEventHandler, sweepInterval time.Duration, clock *atomic.Int64) *RedisPresenceManager {
	node, err := New(Config{LogLevel: LogLevelNone})
	require.NoError(t, err)
	conf := testSingleRedisConf(6379)
	if c.cluster {
		conf = RedisShardConfig{ClusterAddresses: []string{"127.0.0.1:7001", "127.0.0.1:7002", "127.0.0.1:7003"}, IOTimeout: 10 * time.Second}
	}
	s, err := NewRedisShard(node, conf)
	require.NoError(t, err)
	pm, err := NewRedisPresenceManager(node, RedisPresenceManagerConfig{
		Prefix:                      prefix,
		Shards:                      []*RedisShard{s},
		PresenceTTL:                 10 * time.Second,
		EnableUserMapping:           func(string) bool { return c.mapping },
		UseHashFieldTTL:             c.fieldTTL,
		NumShardedPubSubPartitions:  c.partitions,
		UsePrecomputedPartitionTags: c.precomputed,
		sweepInterval:               sweepInterval,
		OrderedPresence:             c.ordered,
	})
	require.NoError(t, err)
	if clock != nil {
		pm.now = func() time.Time { return time.Unix(clock.Load(), 0) }
	}
	require.NoError(t, pm.RegisterEventHandler(h))
	addCleanup(t, func() {
		_ = pm.Close(context.Background())
		s.Close()
	})
	return pm
}

var redisSweepCases = []redisJoinLeaveCase{
	{name: "zset"},
	{name: "zset_mapping", mapping: true},
	{name: "field_ttl", fieldTTL: true},
	{name: "field_ttl_mapping", fieldTTL: true, mapping: true},
	{name: "cluster_sharded", cluster: true, partitions: 4},
	{name: "cluster_sharded_mapping", cluster: true, partitions: 4, mapping: true},
}

func sweepIndexScore(t *testing.T, pm *RedisPresenceManager, ch string) (float64, bool) {
	s := pm.getShard(ch)
	res := s.client.Do(context.Background(), s.client.B().Zscore().Key(pm.sweepIndexKey(s, ch)).Member(ch).Build())
	score, err := res.AsFloat64()
	if err != nil {
		return 0, false
	}
	return score, true
}

// The sweep removes expired entries and publishes the leaves of the ones
// added with join/leave, once; reads leave expired entries out without
// removing them; a touch before the sweep keeps an entry without a join.
func TestRedisPresenceSweep(t *testing.T) {
	t.Parallel()
	for _, c := range redisSweepCases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			prefix := getUniquePrefix()
			var clock atomic.Int64
			start := time.Now().Unix()
			clock.Store(start)
			pm1 := newRedisSweepManager(t, c, prefix, &recordingPresenceHandler{}, time.Hour, &clock)
			h2 := &recordingInfoHandler{}
			pm2 := newRedisSweepManager(t, c, prefix, h2, time.Hour, &clock)
			const ch = "room"
			require.NoError(t, pm2.Subscribe(ch))
			require.True(t, pm1.sweepEnabled(pm1.getShard(ch)))

			c1 := &ClientInfo{ClientID: "c1", UserID: "u1", ConnInfo: []byte("one")}
			c2 := &ClientInfo{ClientID: "c2", UserID: "u2"}
			c3 := &ClientInfo{ClientID: "c3", UserID: "u3"}
			_, err := pm1.AddPresence(ch, "c1", c1, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			_, err = pm1.AddPresence(ch, "c2", c2, AddPresenceOptions{}) // presence only
			require.NoError(t, err)
			_, err = pm1.AddPresence(ch, "c3", c3, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			require.Eventually(t, func() bool { return len(h2.get()) == 2 }, 5*time.Second, 10*time.Millisecond)

			// The channel is due when its entries expire.
			score, ok := sweepIndexScore(t, pm1, ch)
			require.True(t, ok)
			require.Equal(t, float64(start+10), score)

			// Past the TTL: c3 is touched (before the sweep: kept, no join).
			clock.Store(start + 11)
			res, err := pm1.AddPresence(ch, "c3", c3, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			require.False(t, res.Joined)

			// Reads leave out the expired entries (hash field TTL mode: c2's
			// field is still there until Redis expires it by its own clock).
			p, err := presenceAll(pm1, ch)
			require.NoError(t, err)
			require.Contains(t, p, "c3")
			require.NotContains(t, p, "c1")
			if !c.fieldTTL {
				require.Len(t, p, 1)
				stats, err := pm1.PresenceStats(ch)
				require.NoError(t, err)
				require.Equal(t, 1, stats.NumClients)
			}

			// Concurrent sweepers: one leave, for c1 only, with its info.
			var leaves atomic.Int64
			var wg sync.WaitGroup
			for i := 0; i < 4; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					n, err := pm1.sweepChannel(context.Background(), pm1.getShard(ch), ch, clock.Load())
					require.NoError(t, err)
					leaves.Add(n)
				}()
			}
			wg.Wait()
			require.EqualValues(t, 1, leaves.Load())
			require.Eventually(t, func() bool { return len(h2.get()) == 3 }, 5*time.Second, 10*time.Millisecond)
			require.Equal(t, c1, h2.get()[2])

			p, err = presenceAll(pm1, ch)
			require.NoError(t, err)
			require.Contains(t, p, "c3")
			require.NotContains(t, p, "c1")
			if !c.fieldTTL {
				// c2 is swept too (silently); with field TTL Redis expires it.
				require.Len(t, p, 1)
			}
			// Rescored to c3's expiry.
			score, ok = sweepIndexScore(t, pm1, ch)
			require.True(t, ok)
			require.Equal(t, float64(start+21), score)

			// An explicit removal publishes the leave; the sweep then finds
			// nothing and drops the channel from the index.
			rres, err := pm1.RemovePresence(ch, c3, RemovePresenceOptions{EmitLeave: true})
			require.NoError(t, err)
			require.True(t, rres.Left)
			n, err := pm1.sweepChannel(context.Background(), pm1.getShard(ch), ch, start+100)
			require.NoError(t, err)
			require.Zero(t, n)
			_, ok = sweepIndexScore(t, pm1, ch)
			require.False(t, ok)
			require.Eventually(t, func() bool { return len(h2.get()) == 4 }, 5*time.Second, 10*time.Millisecond)
			require.Len(t, h2.get(), 4)
		})
	}
}

// End to end with the sweep loop: a client whose node died (its presence is
// never removed or touched) gets a leave.
func TestRedisPresenceSweepLoop(t *testing.T) {
	t.Parallel()
	for _, c := range []redisJoinLeaveCase{{name: "zset"}, {name: "cluster_sharded", cluster: true, partitions: 4}} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			prefix := getUniquePrefix()
			var clock atomic.Int64
			clock.Store(time.Now().Unix())
			h := &recordingPresenceHandler{}
			pm := newRedisSweepManager(t, c, prefix, h, 20*time.Millisecond, &clock)
			require.NoError(t, pm.Subscribe("room"))
			_, err := pm.AddPresence("room", "c1", &ClientInfo{ClientID: "c1"}, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			requireEvents(t, h, "join:room:c1")
			clock.Add(11)
			requireEvents(t, h, "join:room:c1", "leave:room:c1")
		})
	}
}

// In a Redis Cluster without sharded PUB/SUB partitions there is no sweep:
// reads delete expired entries, as before, and no leave is published.
func TestRedisPresenceNoSweepClusterWithoutPartitions(t *testing.T) {
	t.Parallel()
	c := redisJoinLeaveCase{cluster: true}
	var clock atomic.Int64
	start := time.Now().Unix()
	clock.Store(start)
	h := &recordingPresenceHandler{}
	pm := newRedisSweepManager(t, c, getUniquePrefix(), h, 20*time.Millisecond, &clock)
	const ch = "room"
	require.False(t, pm.sweepEnabled(pm.getShard(ch)))
	require.NoError(t, pm.Subscribe(ch))
	_, err := pm.AddPresence(ch, "c1", &ClientInfo{ClientID: "c1"}, AddPresenceOptions{EmitJoin: true})
	require.NoError(t, err)
	requireEvents(t, h, "join:room:c1")
	clock.Store(start + 11)
	p, err := presenceAll(pm, ch)
	require.NoError(t, err)
	require.Empty(t, p)
	// The read deleted it: a touch adds it again with a join (no leave between,
	// the documented pairing exception of this topology).
	res, err := pm.AddPresence(ch, "c1", &ClientInfo{ClientID: "c1"}, AddPresenceOptions{EmitJoin: true})
	require.NoError(t, err)
	require.True(t, res.Joined)
	requireEvents(t, h, "join:room:c1", "join:room:c1")
}

// After an error on a shard (presence updates may have failed, Redis was
// unavailable) a node does not sweep it for a presence update interval and a
// sweep interval, so live clients are updated before their entries are swept.
func TestRedisPresenceSweepHeldAfterError(t *testing.T) {
	t.Parallel()
	c := redisJoinLeaveCase{name: "zset"}
	prefix := getUniquePrefix()
	var clock atomic.Int64
	start := time.Now().Unix()
	clock.Store(start)
	pm := newRedisSweepManager(t, c, prefix, &recordingPresenceHandler{}, time.Hour, &clock)
	h := &recordingInfoHandler{}
	observer := newRedisSweepManager(t, c, prefix, h, time.Hour, &clock)
	const ch = "room"
	require.NoError(t, observer.Subscribe(ch))
	s := pm.getShard(ch)

	_, err := pm.AddPresence(ch, "c1", &ClientInfo{ClientID: "c1", UserID: "u1"}, AddPresenceOptions{EmitJoin: true})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return len(h.get()) == 1 }, 5*time.Second, 10*time.Millisecond)

	// The entry expired while Redis was unavailable: the node saw an error.
	clock.Store(start + 11)
	pm.holdSweep(s, errors.New("redis unavailable"))
	require.True(t, pm.sweepHeld(s))
	pm.sweepIndex(s, pm.sweepIndexKey(s, ch))
	p, err := presenceAll(pm, ch)
	require.NoError(t, err)
	require.Empty(t, p, "expired entries are left out of reads meanwhile")
	_, ok := sweepIndexScore(t, pm, ch)
	require.True(t, ok, "the held sweep must not visit the channel")

	// A nil reply is not an error.
	pm.holdSweep(s, nil)

	// Past the hold the sweep removes the entry with its leave.
	hold := pm.sweepHoldDuration()
	require.Equal(t, 25*time.Second+time.Hour, hold, "an update interval and a sweep interval (an hour here)")
	clock.Store(start + 11 + int64(hold.Seconds()) + 1)
	require.False(t, pm.sweepHeld(s))
	pm.sweepIndex(s, pm.sweepIndexKey(s, ch))
	require.Eventually(t, func() bool { return len(h.get()) == 2 }, 5*time.Second, 10*time.Millisecond)
}

// What only the sweep removes (the mark key, the sweep index, marked fields in
// hash field TTL mode) has a long expiry, set when added and renewed by the
// sweep's visits, so it does not stay in Redis for good once no node sweeps.
func TestRedisPresenceSweepOnlyKeysExpire(t *testing.T) {
	t.Parallel()
	for _, c := range redisSweepCases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			start := time.Now().Unix()
			clock.Store(start)
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"
			s := pm.getShard(ch)
			ctx := context.Background()
			markKey, indexKey, hashKey := string(pm.markKey(s, ch)), pm.sweepIndexKey(s, ch), string(pm.presenceHashKey(s, ch))
			long := int64(sweepOnlyExpireSeconds(pm.sweepKeyExpireSeconds()))
			require.Greater(t, long, int64(pm.sweepKeyExpireSeconds()))

			ttl := func(key string) int64 {
				v, err := s.client.Do(ctx, s.client.B().Ttl().Key(key).Build()).AsInt64()
				require.NoError(t, err)
				return v
			}
			fieldTTL := func(field string) int64 {
				v, err := s.client.Do(ctx, s.client.B().Arbitrary("HTTL").Keys(hashKey).Args("FIELDS", "1", field).Build()).AsIntSlice()
				require.NoError(t, err)
				require.Len(t, v, 1)
				return v[0]
			}
			requireLong := func(v int64) {
				t.Helper()
				require.Greater(t, v, long-10)
				require.LessOrEqual(t, v, long)
			}
			shorten := func(key string) {
				require.NoError(t, s.client.Do(ctx, s.client.B().Expire().Key(key).Seconds(100).Build()).Error())
			}

			c1 := &ClientInfo{ClientID: "c1", UserID: "u1"}
			c2 := &ClientInfo{ClientID: "c2", UserID: "u2"}
			_, err := pm.AddPresence(ch, "c1", c1, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			requireLong(ttl(markKey))
			requireLong(ttl(indexKey))
			if c.fieldTTL {
				requireLong(fieldTTL("c1"))
				// A touch renews the field's long TTL (HSET clears it).
				require.NoError(t, s.client.Do(ctx, s.client.B().Arbitrary("HEXPIRE").Keys(hashKey).Args("100", "FIELDS", "1", "c1").Build()).Error())
				_, err = pm.AddPresence(ch, "c1", c1, AddPresenceOptions{EmitJoin: true})
				require.NoError(t, err)
				requireLong(fieldTTL("c1"))
			}

			// c2 stays past c1's expiry: the sweep visits the channel, leaves
			// it in the index and renews the expiries.
			clock.Store(start + 5)
			_, err = pm.AddPresence(ch, "c2", c2, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			shorten(markKey)
			shorten(indexKey)
			n, err := pm.sweepChannel(ctx, s, ch, start+11)
			require.NoError(t, err)
			require.EqualValues(t, 1, n)
			_, ok := sweepIndexScore(t, pm, ch)
			require.True(t, ok)
			requireLong(ttl(markKey))
			requireLong(ttl(indexKey))

			// The last entry swept: the mark key goes, and the index with it.
			n, err = pm.sweepChannel(ctx, s, ch, start+100)
			require.NoError(t, err)
			require.EqualValues(t, 1, n)
			require.EqualValues(t, -2, ttl(markKey))
			require.EqualValues(t, -2, ttl(indexKey))
		})
	}
}

// A sweep call removes at most the entry batch of expired users too (a big
// room whose node crashed expires all its users at once), and users left
// over keep the channel due until they are gone.
func TestRedisPresenceSweepUsersBatched(t *testing.T) {
	t.Parallel()
	for _, c := range redisSweepCases {
		if !c.mapping || c.fieldTTL {
			continue // users are swept in zset mode with user mapping only
		}
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			start := time.Now().Unix()
			clock.Store(start)
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			pm.config.sweepEntryBatch = 2
			const ch = "room"
			s := pm.getShard(ch)
			ctx := context.Background()
			userSetKey, userHashKey := string(pm.userSetKey(s, ch)), string(pm.userHashKey(s, ch))

			_, err := pm.AddPresence(ch, "c1", &ClientInfo{ClientID: "c1", UserID: "u1"}, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			// Expired users without entries left (more users than entries
			// expire in one round).
			for _, u := range []string{"x1", "x2", "x3"} {
				require.NoError(t, s.client.Do(ctx, s.client.B().Zadd().Key(userSetKey).ScoreMember().ScoreMember(float64(start), u).Build()).Error())
				require.NoError(t, s.client.Do(ctx, s.client.B().Hset().Key(userHashKey).FieldValue().FieldValue(u, "1").Build()).Error())
			}
			users := func() int64 {
				n, err := s.client.Do(ctx, s.client.B().Zcard().Key(userSetKey).Build()).AsInt64()
				require.NoError(t, err)
				hn, err := s.client.Do(ctx, s.client.B().Hlen().Key(userHashKey).Build()).AsInt64()
				require.NoError(t, err)
				require.Equal(t, n, hn)
				return n
			}
			require.EqualValues(t, 4, users())

			now := start + 11
			n, err := pm.sweepChannel(ctx, s, ch, now)
			require.NoError(t, err)
			require.EqualValues(t, 1, n) // c1's leave
			require.EqualValues(t, 2, users())
			// No entries left, users are: still due.
			score, ok := sweepIndexScore(t, pm, ch)
			require.True(t, ok)
			require.LessOrEqual(t, score, float64(now))

			_, err = pm.sweepChannel(ctx, s, ch, now)
			require.NoError(t, err)
			require.EqualValues(t, 0, users())
			_, ok = sweepIndexScore(t, pm, ch)
			require.False(t, ok)
		})
	}
}
