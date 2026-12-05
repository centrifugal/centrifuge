//go:build integration

package centrifuge

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/rueidis"
	"github.com/stretchr/testify/require"
)

func newTestRedisPresenceManager(tb testing.TB, n *Node, useCluster bool, userMapping, hashFieldTTL bool, port int) *RedisPresenceManager {
	if useCluster {
		return NewTestRedisPresenceManagerClusterWithPrefix(tb, n, getUniquePrefix(), userMapping, port)
	}
	return NewTestRedisPresenceManagerWithPrefix(tb, n, getUniquePrefix(), userMapping, hashFieldTTL, port)
}

func stopRedisPresenceManager(pm *RedisPresenceManager) {
	for _, s := range pm.shards {
		s.Close()
	}
}

func NewTestRedisPresenceManagerWithPrefix(tb testing.TB, n *Node, prefix string, userMapping, hashFieldTTL bool, port int) *RedisPresenceManager {
	redisConf := testSingleRedisConf(port)
	s, err := NewRedisShard(n, redisConf)
	require.NoError(tb, err)
	pm, err := NewRedisPresenceManager(n, RedisPresenceManagerConfig{
		Prefix: prefix,
		Shards: []*RedisShard{s},
		EnableUserMapping: func(_ string) bool {
			return userMapping
		},
		UseHashFieldTTL: hashFieldTTL,
	})
	if err != nil {
		tb.Fatal(err)
	}
	n.SetPresenceManager(pm)
	err = n.Run()
	if err != nil {
		tb.Fatal(err)
	}
	return pm
}

func NewTestRedisPresenceManagerClusterWithPrefix(tb testing.TB, n *Node, prefix string, userMapping bool, port int) *RedisPresenceManager {
	redisConf := RedisShardConfig{
		ClusterAddresses: []string{"localhost:" + strconv.Itoa(port), "localhost:" + strconv.Itoa(port+1), "localhost:" + strconv.Itoa(port+2)},
		IOTimeout:        10 * time.Second,
	}
	s, err := NewRedisShard(n, redisConf)
	require.NoError(tb, err)
	pm, err := NewRedisPresenceManager(n, RedisPresenceManagerConfig{
		Prefix: prefix,
		Shards: []*RedisShard{s},
		EnableUserMapping: func(_ string) bool {
			return userMapping
		},
	})
	if err != nil {
		tb.Fatal(err)
	}
	n.SetPresenceManager(pm)
	err = n.Run()
	if err != nil {
		tb.Fatal(err)
	}
	return pm
}

type redisPresenceTest struct {
	Name       string
	UseCluster bool
	Port       int
}

var redisPresenceTests = []redisPresenceTest{
	{"rd_single", false, 6379},
	//{"df_single", false, 36379},
	//{"vk_single", false, 16379},
	//{"rd_cluster", true, 7001},
	//{"vk_cluster", true, 17000},
}

func excludeClusterPresenceTests(tests []redisPresenceTest) []redisPresenceTest {
	var res []redisPresenceTest
	for _, t := range tests {
		if t.UseCluster {
			continue
		}
		res = append(res, t)
	}
	return res
}

func TestRedisPresenceManager(t *testing.T) {
	t.Parallel()
	for _, tt := range redisPresenceTests {
		t.Run(tt.Name, func(t *testing.T) {
			node := testNode(t)
			pm := newTestRedisPresenceManager(t, node, tt.UseCluster, false, false, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisPresenceManager(pm)

			// test adding presence
			require.NoError(t, testAddPresence(pm, "channel", "uid", &ClientInfo{}))

			p, err := presenceAll(pm, "channel")
			require.NoError(t, err)
			require.Equal(t, 1, len(p))

			s, err := pm.PresenceStats("channel")
			require.NoError(t, err)
			require.Equal(t, 1, s.NumUsers)
			require.Equal(t, 1, s.NumClients)

			err = testRemovePresence(pm, "channel", "uid", "")
			require.NoError(t, err)

			p, err = presenceAll(pm, "channel")
			require.NoError(t, err)
			require.Equal(t, 0, len(p))
		})
	}
}

func TestRedisPresenceManagerWithUserMapping(t *testing.T) {
	t.Parallel()
	for _, tt := range redisPresenceTests {
		t.Run(tt.Name, func(t *testing.T) {
			node := testNode(t)
			pm := newTestRedisPresenceManager(t, node, tt.UseCluster, true, false, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisPresenceManager(pm)

			// adding presence for the first time.
			require.NoError(t, testAddPresence(pm, "channel", "uid", &ClientInfo{
				ClientID: "uid",
				UserID:   "1",
			}))

			// same conn, same user.
			require.NoError(t, testAddPresence(pm, "channel", "uid", &ClientInfo{
				ClientID: "uid",
				UserID:   "1",
			}))

			stats, err := pm.PresenceStats("channel")
			require.NoError(t, err)
			require.Equal(t, 1, stats.NumClients)
			require.Equal(t, 1, stats.NumUsers)

			// same user, different conn
			require.NoError(t, testAddPresence(pm, "channel", "uid-2", &ClientInfo{
				ClientID: "uid-2",
				UserID:   "1",
			}))

			stats, err = pm.PresenceStats("channel")
			require.NoError(t, err)
			require.Equal(t, 2, stats.NumClients)
			require.Equal(t, 1, stats.NumUsers)

			// different user, different conn
			require.NoError(t, testAddPresence(pm, "channel", "uid-3", &ClientInfo{
				ClientID: "uid-3",
				UserID:   "2",
			}))

			stats, err = pm.PresenceStats("channel")
			require.NoError(t, err)
			require.Equal(t, 3, stats.NumClients)
			require.Equal(t, 2, stats.NumUsers)

			err = testRemovePresence(pm, "channel", "uid", "1")
			require.NoError(t, err)

			stats, err = pm.PresenceStats("channel")
			require.NoError(t, err)
			require.Equal(t, 2, stats.NumClients)
			require.Equal(t, 2, stats.NumUsers)

			err = testRemovePresence(pm, "channel", "uid-2", "1")
			require.NoError(t, err)

			stats, err = pm.PresenceStats("channel")
			require.NoError(t, err)
			require.Equal(t, 1, stats.NumClients)
			require.Equal(t, 1, stats.NumUsers)

			err = testRemovePresence(pm, "channel", "uid-3", "2")
			require.NoError(t, err)

			stats, err = pm.PresenceStats("channel")
			require.NoError(t, err)
			require.Equal(t, 0, stats.NumClients)
			require.Equal(t, 0, stats.NumUsers)
		})
	}
}

// supportsHashFieldTTL reports whether the server at port implements HEXPIRE,
// which RedisPresenceManagerConfig.UseHashFieldTTL relies on. It arrived in
// Redis 7.4, so older servers – and forks that never implemented it – answer
// with "unknown command". Probing the command mirrors how the sharded PUB/SUB
// tests detect their own feature.
func supportsHashFieldTTL(tb testing.TB, port int) bool {
	tb.Helper()
	client, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress:       []string{"127.0.0.1:" + strconv.Itoa(port)},
		DisableCache:      true,
		ForceSingleClient: true,
	})
	require.NoError(tb, err)
	defer client.Close()
	// A missing hash is fine here: implementations answer it either with an
	// array or with an error about the key, never with "unknown command".
	res := client.Do(context.Background(), client.B().Arbitrary(
		"HEXPIRE", getUniquePrefix()+".hexpire_probe", "100", "FIELDS", "1", "field").Build())
	if err := res.Error(); err != nil {
		return !strings.Contains(strings.ToLower(err.Error()), "unknown command")
	}
	return true
}

func TestRedisPresenceManagerWithHashFieldTTL(t *testing.T) {
	t.Parallel()
	for _, tt := range redisPresenceTests {
		for _, userMapping := range []bool{true, false} {
			t.Run(tt.Name+"_user_mapping_"+strconv.FormatBool(userMapping), func(t *testing.T) {
				if !supportsHashFieldTTL(t, tt.Port) {
					t.Skip("hash field TTL (HEXPIRE) not supported by this server, skipping test")
				}
				node := testNode(t)
				pm := newTestRedisPresenceManager(t, node, tt.UseCluster, userMapping, true, tt.Port)
				defer func() { _ = node.Shutdown(context.Background()) }()
				defer stopRedisPresenceManager(pm)

				// adding presence for the first time.
				require.NoError(t, testAddPresence(pm, "channel", "uid", &ClientInfo{
					ClientID: "uid",
					UserID:   "1",
				}))

				// same conn, same user.
				require.NoError(t, testAddPresence(pm, "channel", "uid", &ClientInfo{
					ClientID: "uid",
					UserID:   "1",
				}))

				stats, err := pm.PresenceStats("channel")
				require.NoError(t, err)
				require.Equal(t, 1, stats.NumClients)
				require.Equal(t, 1, stats.NumUsers)

				// same user, different conn
				require.NoError(t, testAddPresence(pm, "channel", "uid-2", &ClientInfo{
					ClientID: "uid-2",
					UserID:   "1",
				}))

				stats, err = pm.PresenceStats("channel")
				require.NoError(t, err)
				require.Equal(t, 2, stats.NumClients)
				require.Equal(t, 1, stats.NumUsers)

				// different user, different conn
				require.NoError(t, testAddPresence(pm, "channel", "uid-3", &ClientInfo{
					ClientID: "uid-3",
					UserID:   "2",
				}))

				stats, err = pm.PresenceStats("channel")
				require.NoError(t, err)
				require.Equal(t, 3, stats.NumClients)
				require.Equal(t, 2, stats.NumUsers)

				err = testRemovePresence(pm, "channel", "uid", "1")
				require.NoError(t, err)

				stats, err = pm.PresenceStats("channel")
				require.NoError(t, err)
				require.Equal(t, 2, stats.NumClients)
				require.Equal(t, 2, stats.NumUsers)

				err = testRemovePresence(pm, "channel", "uid-2", "1")
				require.NoError(t, err)

				stats, err = pm.PresenceStats("channel")
				require.NoError(t, err)
				require.Equal(t, 1, stats.NumClients)
				require.Equal(t, 1, stats.NumUsers)

				err = testRemovePresence(pm, "channel", "uid-3", "2")
				require.NoError(t, err)

				stats, err = pm.PresenceStats("channel")
				require.NoError(t, err)
				require.Equal(t, 0, stats.NumClients)
				require.Equal(t, 0, stats.NumUsers)
			})
		}
	}
}

func TestRedisPresenceManagerWithUserMappingExpire(t *testing.T) {
	t.Parallel()
	for _, tt := range redisPresenceTests {
		t.Run(tt.Name, func(t *testing.T) {
			t.Parallel()
			node := testNode(t)
			pm := newTestRedisPresenceManager(t, node, tt.UseCluster, true, false, tt.Port)
			pm.config.PresenceTTL = 2 * time.Second
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisPresenceManager(pm)

			// adding presence for the first time.
			require.NoError(t, testAddPresence(pm, "channel", "uid", &ClientInfo{
				ClientID: "uid",
				UserID:   "1",
			}))
			// same user, different conn
			require.NoError(t, testAddPresence(pm, "channel", "uid-2", &ClientInfo{
				ClientID: "uid-2",
				UserID:   "1",
			}))
			// different user, different conn
			require.NoError(t, testAddPresence(pm, "channel", "uid-3", &ClientInfo{
				ClientID: "uid-3",
				UserID:   "2",
			}))
			// anonymous user, different conn
			require.NoError(t, testAddPresence(pm, "channel", "uid-4", &ClientInfo{
				ClientID: "uid-4",
				UserID:   "",
			}))
			// anonymous user, different conn
			require.NoError(t, testAddPresence(pm, "channel", "uid-5", &ClientInfo{
				ClientID: "uid-5",
				UserID:   "",
			}))

			stats, err := pm.PresenceStats("channel")
			require.NoError(t, err)
			require.Equal(t, 5, stats.NumClients)
			require.Equal(t, 3, stats.NumUsers)

			timer := time.NewTimer(2 * time.Second)
		LOOP:
			for {
				select {
				case <-timer.C:
					break LOOP
				case <-time.After(500 * time.Millisecond):
					// keep one entry.
					require.NoError(t, testAddPresence(pm, "channel", "uid-2", &ClientInfo{
						ClientID: "uid-2",
						UserID:   "1",
					}))
				}
			}

			stats, err = pm.PresenceStats("channel")
			require.NoError(t, err)
			require.Equal(t, 1, stats.NumClients)
			require.Equal(t, 1, stats.NumUsers)

			time.Sleep(2 * time.Second)

			stats, err = pm.PresenceStats("channel")
			require.NoError(t, err)
			require.Equal(t, 0, stats.NumClients)
			require.Equal(t, 0, stats.NumUsers)
		})
	}
}

// TestRedisPresenceManagerWithHashFieldTTLExpire covers the reason
// UseHashFieldTTL exists: entries drop out on their own once their HEXPIRE
// fires, with no expiration ZSET for the read scripts to sweep. The ZSET path
// is covered by TestRedisPresenceManagerWithUserMappingExpire.
func TestRedisPresenceManagerWithHashFieldTTLExpire(t *testing.T) {
	t.Parallel()
	for _, tt := range redisPresenceTests {
		t.Run(tt.Name, func(t *testing.T) {
			t.Parallel()
			if !supportsHashFieldTTL(t, tt.Port) {
				t.Skip("hash field TTL (HEXPIRE) not supported by this server, skipping test")
			}
			node := testNode(t)
			pm := newTestRedisPresenceManager(t, node, tt.UseCluster, true, true, tt.Port)
			pm.config.PresenceTTL = 2 * time.Second
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisPresenceManager(pm)

			require.NoError(t, testAddPresence(pm, "channel", "uid", &ClientInfo{
				ClientID: "uid",
				UserID:   "1",
			}))
			// Different user, different conn - never refreshed below, so it is the
			// one that must disappear.
			require.NoError(t, testAddPresence(pm, "channel", "uid-2", &ClientInfo{
				ClientID: "uid-2",
				UserID:   "2",
			}))

			stats, err := pm.PresenceStats("channel")
			require.NoError(t, err)
			require.Equal(t, 2, stats.NumClients)
			require.Equal(t, 2, stats.NumUsers)

			// Keep "uid" alive across the TTL. Refreshing must extend both the
			// client field and the per-user field, otherwise the counts below
			// would drop to zero.
			for i := 0; i < 5; i++ {
				time.Sleep(500 * time.Millisecond)
				require.NoError(t, testAddPresence(pm, "channel", "uid", &ClientInfo{
					ClientID: "uid",
					UserID:   "1",
				}))
			}

			// uid-2 expired a second ago, uid was refreshed 500ms ago.
			time.Sleep(500 * time.Millisecond)
			stats, err = pm.PresenceStats("channel")
			require.NoError(t, err)
			require.Equal(t, 1, stats.NumClients)
			require.Equal(t, 1, stats.NumUsers)

			presence, err := presenceAll(pm, "channel")
			require.NoError(t, err)
			require.Len(t, presence, 1)
			require.Contains(t, presence, "uid")

			// Stop refreshing - uid must expire on its own too.
			time.Sleep(3 * time.Second)
			stats, err = pm.PresenceStats("channel")
			require.NoError(t, err)
			require.Equal(t, 0, stats.NumClients)
			require.Equal(t, 0, stats.NumUsers)

			presence, err = presenceAll(pm, "channel")
			require.NoError(t, err)
			require.Len(t, presence, 0)
		})
	}
}

func BenchmarkRedisAddPresence_1Ch(b *testing.B) {
	for _, tt := range redisPresenceTests {
		b.Run(tt.Name, func(b *testing.B) {
			node := benchNode(b)
			pm := newTestRedisPresenceManager(b, node, tt.UseCluster, false, false, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisPresenceManager(pm)
			b.SetParallelism(getBenchParallelism())
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					err := testAddPresence(pm, "channel", "uid", &ClientInfo{})
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

func BenchmarkRedisAddPresence_ManyCh(b *testing.B) {
	for _, tt := range redisPresenceTests {
		b.Run(tt.Name, func(b *testing.B) {
			node := benchNode(b)
			pm := newTestRedisPresenceManager(b, node, tt.UseCluster, false, false, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisPresenceManager(pm)
			b.SetParallelism(getBenchParallelism())
			j := int32(0)
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					jj := atomic.AddInt32(&j, 1)
					channel := "channel" + strconv.Itoa(int(jj)%benchmarkNumDifferentChannels)
					err := testAddPresence(pm, channel, "uid", &ClientInfo{})
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

func BenchmarkRedisPresence_1Ch(b *testing.B) {
	for _, tt := range redisPresenceTests {
		b.Run(tt.Name, func(b *testing.B) {
			node := benchNode(b)
			pm := newTestRedisPresenceManager(b, node, tt.UseCluster, false, false, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisPresenceManager(pm)
			b.SetParallelism(getBenchParallelism())
			_ = testAddPresence(pm, "channel", "uid", &ClientInfo{})
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					_, err := presenceAll(pm, "channel")
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

func BenchmarkRedisPresence_ManyCh(b *testing.B) {
	for _, tt := range redisPresenceTests {
		b.Run(tt.Name, func(b *testing.B) {
			node := benchNode(b)
			pm := newTestRedisPresenceManager(b, node, tt.UseCluster, false, false, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisPresenceManager(pm)
			b.SetParallelism(getBenchParallelism())
			for i := 0; i < 1000; i++ {
				_ = testAddPresence(pm, "channel", uuid.NewString(), &ClientInfo{
					ClientID: uuid.NewString(),
					UserID:   uuid.NewString(),
				})
			}
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					channel := "channel"
					_, err := presenceAll(pm, channel)
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

func BenchmarkRedisPresenceStatsWithMapping(b *testing.B) {
	for _, tt := range excludeClusterPresenceTests(redisPresenceTests) {
		b.Run(tt.Name, func(b *testing.B) {
			node := benchNode(b)
			pm := newTestRedisPresenceManager(b, node, false, true, false, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisPresenceManager(pm)
			b.SetParallelism(getBenchParallelism())

			sem := make(chan struct{}, 100)
			numClients := 100_000

			var wg sync.WaitGroup
			wg.Add(numClients)
			for i := 0; i < numClients; i++ {
				sem <- struct{}{}
				i := i
				go func() {
					defer wg.Done()
					defer func() {
						<-sem
					}()
					clientID := "uid" + strconv.Itoa(i)
					userID := "user" + strconv.Itoa(i)
					_ = testAddPresence(pm, "channel", "uid"+strconv.Itoa(i), &ClientInfo{
						ClientID: clientID,
						UserID:   userID,
					})
				}()
			}
			wg.Wait()

			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					s, err := pm.PresenceStats("channel")
					if err != nil {
						b.Fatal(err)
					}
					require.Equal(b, s.NumClients, numClients)
					require.Equal(b, s.NumUsers, numClients)
				}
			})
		})
	}
}

// TestNewRedisPresenceManagerErrors covers the constructor's input-validation branches.
// These tests don't actually connect to Redis since the failures occur before any
// connection attempt, but they live with the rest of the integration-tagged tests for
// this type to keep all RedisPresenceManager tests together.
func TestNewRedisPresenceManagerErrors(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	// Empty shards.
	_, err := NewRedisPresenceManager(node, RedisPresenceManagerConfig{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "no Redis shards")

	// ReadFromReplica requires UseHashFieldTTL in a Cluster without partitions
	// (no sweep there: reads remove expired entries).
	_, err = NewRedisPresenceManager(node, RedisPresenceManagerConfig{
		Shards:          []*RedisShard{{isCluster: true}},
		ReadFromReplica: true,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "UseHashFieldTTL")

	// With the sweep reads are read-only: no UseHashFieldTTL needed, only the
	// replica client.
	for _, conf := range []RedisPresenceManagerConfig{
		{Shards: []*RedisShard{{}}, ReadFromReplica: true},
		{Shards: []*RedisShard{{isCluster: true}}, ReadFromReplica: true, NumShardedPubSubPartitions: 4},
	} {
		_, err = NewRedisPresenceManager(node, conf)
		require.Error(t, err)
		require.Contains(t, err.Error(), "replica client")
	}

	// OrderedPresence needs the sweep in zset mode.
	ordered := func(string) bool { return true }
	for _, c := range []struct {
		conf RedisPresenceManagerConfig
		err  string
	}{
		{RedisPresenceManagerConfig{Shards: []*RedisShard{{}}, OrderedPresence: ordered, UseHashFieldTTL: true}, "UseHashFieldTTL"},
		{RedisPresenceManagerConfig{Shards: []*RedisShard{{}, {isCluster: true}}, OrderedPresence: ordered}, "NumShardedPubSubPartitions"},
		{RedisPresenceManagerConfig{Shards: []*RedisShard{{}}, OrderedPresence: ordered, sweepInterval: -1}, "sweep"},
	} {
		_, err = NewRedisPresenceManager(node, c.conf)
		require.Error(t, err)
		require.Contains(t, err.Error(), c.err)
		require.Contains(t, err.Error(), "OrderedPresence")
	}

	// ReadFromReplica with UseHashFieldTTL but no replica client initialized.
	_, err = NewRedisPresenceManager(node, RedisPresenceManagerConfig{
		Shards:          []*RedisShard{{}},
		ReadFromReplica: true,
		UseHashFieldTTL: true,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "replica client")
}
