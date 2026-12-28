//go:build integration

package centrifuge

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/centrifugal/centrifuge/internal/controlpb"
	"github.com/google/uuid"
	"github.com/redis/rueidis"
	"github.com/stretchr/testify/require"
)

// newTestRedisPresenceManager runs the node, which starts the sweep: set the
// config with opts, never on pm.config after this.
func newTestRedisPresenceManager(tb testing.TB, n *Node, useCluster bool, userMapping, hashFieldTTL bool, port int, opts ...func(*RedisPresenceManagerConfig)) *RedisPresenceManager {
	if useCluster {
		return NewTestRedisPresenceManagerClusterWithPrefix(tb, n, getUniquePrefix(), userMapping, port, opts...)
	}
	return NewTestRedisPresenceManagerWithPrefix(tb, n, getUniquePrefix(), userMapping, hashFieldTTL, port, opts...)
}

func presenceTTL(ttl time.Duration) func(*RedisPresenceManagerConfig) {
	return func(c *RedisPresenceManagerConfig) { c.PresenceTTL = ttl }
}

func stopRedisPresenceManager(pm *RedisPresenceManager) {
	for _, s := range pm.shards {
		s.Close()
	}
}

func NewTestRedisPresenceManagerWithPrefix(tb testing.TB, n *Node, prefix string, userMapping, hashFieldTTL bool, port int, opts ...func(*RedisPresenceManagerConfig)) *RedisPresenceManager {
	redisConf := testSingleRedisConf(port)
	s, err := NewRedisShard(n, redisConf)
	require.NoError(tb, err)
	conf := RedisPresenceManagerConfig{
		Prefix: prefix,
		Shards: []*RedisShard{s},
		EnableUserMapping: func(_ string) bool {
			return userMapping
		},
		UseHashFieldTTL: hashFieldTTL,
	}
	for _, opt := range opts {
		opt(&conf)
	}
	pm, err := NewRedisPresenceManager(n, conf)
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

func NewTestRedisPresenceManagerClusterWithPrefix(tb testing.TB, n *Node, prefix string, userMapping bool, port int, opts ...func(*RedisPresenceManagerConfig)) *RedisPresenceManager {
	redisConf := RedisShardConfig{
		ClusterAddresses: []string{"localhost:" + strconv.Itoa(port), "localhost:" + strconv.Itoa(port+1), "localhost:" + strconv.Itoa(port+2)},
		IOTimeout:        10 * time.Second,
	}
	s, err := NewRedisShard(n, redisConf)
	require.NoError(tb, err)
	conf := RedisPresenceManagerConfig{
		Prefix: prefix,
		Shards: []*RedisShard{s},
		EnableUserMapping: func(_ string) bool {
			return userMapping
		},
	}
	for _, opt := range opts {
		opt(&conf)
	}
	pm, err := NewRedisPresenceManager(n, conf)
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
			require.NoError(t, testAddPresence(pm, "channel", &ClientInfo{ClientID: "uid"}))

			p, err := presenceAll(pm, "channel")
			require.NoError(t, err)
			require.Equal(t, 1, len(p))

			s, err := pm.PresenceStats(context.Background(), "channel")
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
			require.NoError(t, testAddPresence(pm, "channel", &ClientInfo{
				ClientID: "uid",
				UserID:   "1",
			}))

			// same conn, same user.
			require.NoError(t, testAddPresence(pm, "channel", &ClientInfo{
				ClientID: "uid",
				UserID:   "1",
			}))

			stats, err := pm.PresenceStats(context.Background(), "channel")
			require.NoError(t, err)
			require.Equal(t, 1, stats.NumClients)
			require.Equal(t, 1, stats.NumUsers)

			// same user, different conn
			require.NoError(t, testAddPresence(pm, "channel", &ClientInfo{
				ClientID: "uid-2",
				UserID:   "1",
			}))

			stats, err = pm.PresenceStats(context.Background(), "channel")
			require.NoError(t, err)
			require.Equal(t, 2, stats.NumClients)
			require.Equal(t, 1, stats.NumUsers)

			// different user, different conn
			require.NoError(t, testAddPresence(pm, "channel", &ClientInfo{
				ClientID: "uid-3",
				UserID:   "2",
			}))

			stats, err = pm.PresenceStats(context.Background(), "channel")
			require.NoError(t, err)
			require.Equal(t, 3, stats.NumClients)
			require.Equal(t, 2, stats.NumUsers)

			err = testRemovePresence(pm, "channel", "uid", "1")
			require.NoError(t, err)

			stats, err = pm.PresenceStats(context.Background(), "channel")
			require.NoError(t, err)
			require.Equal(t, 2, stats.NumClients)
			require.Equal(t, 2, stats.NumUsers)

			err = testRemovePresence(pm, "channel", "uid-2", "1")
			require.NoError(t, err)

			stats, err = pm.PresenceStats(context.Background(), "channel")
			require.NoError(t, err)
			require.Equal(t, 1, stats.NumClients)
			require.Equal(t, 1, stats.NumUsers)

			err = testRemovePresence(pm, "channel", "uid-3", "2")
			require.NoError(t, err)

			stats, err = pm.PresenceStats(context.Background(), "channel")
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
				require.NoError(t, testAddPresence(pm, "channel", &ClientInfo{
					ClientID: "uid",
					UserID:   "1",
				}))

				// same conn, same user.
				require.NoError(t, testAddPresence(pm, "channel", &ClientInfo{
					ClientID: "uid",
					UserID:   "1",
				}))

				stats, err := pm.PresenceStats(context.Background(), "channel")
				require.NoError(t, err)
				require.Equal(t, 1, stats.NumClients)
				require.Equal(t, 1, stats.NumUsers)

				// same user, different conn
				require.NoError(t, testAddPresence(pm, "channel", &ClientInfo{
					ClientID: "uid-2",
					UserID:   "1",
				}))

				stats, err = pm.PresenceStats(context.Background(), "channel")
				require.NoError(t, err)
				require.Equal(t, 2, stats.NumClients)
				require.Equal(t, 1, stats.NumUsers)

				// different user, different conn
				require.NoError(t, testAddPresence(pm, "channel", &ClientInfo{
					ClientID: "uid-3",
					UserID:   "2",
				}))

				stats, err = pm.PresenceStats(context.Background(), "channel")
				require.NoError(t, err)
				require.Equal(t, 3, stats.NumClients)
				require.Equal(t, 2, stats.NumUsers)

				err = testRemovePresence(pm, "channel", "uid", "1")
				require.NoError(t, err)

				stats, err = pm.PresenceStats(context.Background(), "channel")
				require.NoError(t, err)
				require.Equal(t, 2, stats.NumClients)
				require.Equal(t, 2, stats.NumUsers)

				err = testRemovePresence(pm, "channel", "uid-2", "1")
				require.NoError(t, err)

				stats, err = pm.PresenceStats(context.Background(), "channel")
				require.NoError(t, err)
				require.Equal(t, 1, stats.NumClients)
				require.Equal(t, 1, stats.NumUsers)

				err = testRemovePresence(pm, "channel", "uid-3", "2")
				require.NoError(t, err)

				stats, err = pm.PresenceStats(context.Background(), "channel")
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
			pm := newTestRedisPresenceManager(t, node, tt.UseCluster, true, false, tt.Port, presenceTTL(2*time.Second))
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisPresenceManager(pm)

			// adding presence for the first time.
			require.NoError(t, testAddPresence(pm, "channel", &ClientInfo{
				ClientID: "uid",
				UserID:   "1",
			}))
			// same user, different conn
			require.NoError(t, testAddPresence(pm, "channel", &ClientInfo{
				ClientID: "uid-2",
				UserID:   "1",
			}))
			// different user, different conn
			require.NoError(t, testAddPresence(pm, "channel", &ClientInfo{
				ClientID: "uid-3",
				UserID:   "2",
			}))
			// anonymous user, different conn
			require.NoError(t, testAddPresence(pm, "channel", &ClientInfo{
				ClientID: "uid-4",
				UserID:   "",
			}))
			// anonymous user, different conn
			require.NoError(t, testAddPresence(pm, "channel", &ClientInfo{
				ClientID: "uid-5",
				UserID:   "",
			}))

			stats, err := pm.PresenceStats(context.Background(), "channel")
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
					require.NoError(t, testAddPresence(pm, "channel", &ClientInfo{
						ClientID: "uid-2",
						UserID:   "1",
					}))
				}
			}

			stats, err = pm.PresenceStats(context.Background(), "channel")
			require.NoError(t, err)
			require.Equal(t, 1, stats.NumClients)
			require.Equal(t, 1, stats.NumUsers)

			time.Sleep(2 * time.Second)

			stats, err = pm.PresenceStats(context.Background(), "channel")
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
			pm := newTestRedisPresenceManager(t, node, tt.UseCluster, true, true, tt.Port, presenceTTL(2*time.Second))
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisPresenceManager(pm)

			require.NoError(t, testAddPresence(pm, "channel", &ClientInfo{
				ClientID: "uid",
				UserID:   "1",
			}))
			// Different user, different conn - never refreshed below, so it is the
			// one that must disappear.
			require.NoError(t, testAddPresence(pm, "channel", &ClientInfo{
				ClientID: "uid-2",
				UserID:   "2",
			}))

			stats, err := pm.PresenceStats(context.Background(), "channel")
			require.NoError(t, err)
			require.Equal(t, 2, stats.NumClients)
			require.Equal(t, 2, stats.NumUsers)

			// Keep "uid" alive across the TTL. Refreshing must extend both the
			// client field and the per-user field, otherwise the counts below
			// would drop to zero.
			for i := 0; i < 5; i++ {
				time.Sleep(500 * time.Millisecond)
				require.NoError(t, testAddPresence(pm, "channel", &ClientInfo{
					ClientID: "uid",
					UserID:   "1",
				}))
			}

			// uid-2 expired a second ago, uid was refreshed 500ms ago.
			time.Sleep(500 * time.Millisecond)
			stats, err = pm.PresenceStats(context.Background(), "channel")
			require.NoError(t, err)
			require.Equal(t, 1, stats.NumClients)
			require.Equal(t, 1, stats.NumUsers)

			presence, err := presenceAll(pm, "channel")
			require.NoError(t, err)
			require.Len(t, presence, 1)
			require.Contains(t, presence, "uid")

			// Stop refreshing - uid must expire on its own too.
			time.Sleep(3 * time.Second)
			stats, err = pm.PresenceStats(context.Background(), "channel")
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
					err := testAddPresence(pm, "channel", &ClientInfo{ClientID: "uid"})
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
					err := testAddPresence(pm, channel, &ClientInfo{ClientID: "uid"})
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
			_ = testAddPresence(pm, "channel", &ClientInfo{ClientID: "uid"})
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
				_ = testAddPresence(pm, "channel", &ClientInfo{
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
					_ = testAddPresence(pm, "channel", &ClientInfo{
						ClientID: clientID,
						UserID:   userID,
					})
				}()
			}
			wg.Wait()

			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					s, err := pm.PresenceStats(context.Background(), "channel")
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
		{Shards: []*RedisShard{{}}, ReadFromReplica: true, LeaveOnExpire: true},
		{Shards: []*RedisShard{{isCluster: true}}, ReadFromReplica: true, LeaveOnExpire: true, NumShardedPubSubPartitions: 4},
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
		{RedisPresenceManagerConfig{Shards: []*RedisShard{{}}, OrderedPresence: ordered, LeaveOnExpire: true, UseHashFieldTTL: true}, "OrderedPresence can't be used with UseHashFieldTTL"},
		{RedisPresenceManagerConfig{Shards: []*RedisShard{{}}, OrderedPresence: ordered}, "OrderedPresence requires LeaveOnExpire"},
		{RedisPresenceManagerConfig{Shards: []*RedisShard{{}, {isCluster: true}}, LeaveOnExpire: true}, "LeaveOnExpire requires NumShardedPubSubPartitions"},
	} {
		_, err = NewRedisPresenceManager(node, c.conf)
		require.Error(t, err)
		require.Contains(t, err.Error(), c.err)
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

type redisJoinLeaveCase struct {
	name        string
	cluster     bool
	mapping     bool
	fieldTTL    bool
	partitions  int
	precomputed bool
	// ordered is RedisPresenceManagerConfig.OrderedPresence (newRedisSweepManager).
	ordered func(string) bool
	// noExpireLeave: without LeaveOnExpire, the default of applications.
	noExpireLeave bool
}

// leaveOnExpire is RedisPresenceManagerConfig.LeaveOnExpire of the case: on
// where it is available, unless the case is without it.
func (c redisJoinLeaveCase) leaveOnExpire() bool {
	return !c.noExpireLeave && (!c.cluster || c.partitions > 0)
}

var redisJoinLeaveCases = []redisJoinLeaveCase{
	{name: "zset"},
	{name: "zset_mapping", mapping: true},
	{name: "field_ttl", fieldTTL: true},
	{name: "field_ttl_mapping", fieldTTL: true, mapping: true},
	{name: "cluster", cluster: true},
	{name: "cluster_mapping", cluster: true, mapping: true},
	{name: "cluster_sharded", cluster: true, partitions: 4},
	{name: "cluster_sharded_mapping_field_ttl", cluster: true, partitions: 4, mapping: true, fieldTTL: true},
	{name: "cluster_sharded_precomputed", cluster: true, partitions: 16, precomputed: true},
	{name: "no_expire_leave", noExpireLeave: true},
	{name: "no_expire_leave_mapping", noExpireLeave: true, mapping: true},
	{name: "no_expire_leave_field_ttl_mapping", noExpireLeave: true, fieldTTL: true, mapping: true},
	{name: "no_expire_leave_cluster_sharded", noExpireLeave: true, cluster: true, partitions: 4},
}

// newRedisJoinLeaveManager creates a RedisPresenceManager on its own node
// with handler h receiving its join/leave (the node does not run).
func newRedisJoinLeaveManager(t *testing.T, c redisJoinLeaveCase, prefix string, h PresenceEventHandler) *RedisPresenceManager {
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
		EnableUserMapping:           func(string) bool { return c.mapping },
		UseHashFieldTTL:             c.fieldTTL,
		NumShardedPubSubPartitions:  c.partitions,
		UsePrecomputedPartitionTags: c.precomputed,
		OrderedPresence:             c.ordered,
		LeaveOnExpire:               c.leaveOnExpire(),
	})
	require.NoError(t, err)
	require.NoError(t, pm.RegisterEventHandler(h))
	addCleanup(t, func() {
		_ = pm.Close(context.Background())
		s.Close()
	})
	return pm
}

func requireEvents(t *testing.T, h *recordingPresenceHandler, want ...string) {
	t.Helper()
	require.Eventually(t, func() bool {
		return len(h.get()) >= len(want)
	}, 5*time.Second, 10*time.Millisecond, "got %v, want %v", h.get(), want)
	require.Equal(t, want, h.get())
}

// Join/leave are published with the presence change that decides them, and
// reach a manager on another node subscribed to the channel.
func TestRedisPresenceManagerJoinLeave(t *testing.T) {
	t.Parallel()
	for _, c := range redisJoinLeaveCases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			prefix := getUniquePrefix()
			pm1 := newRedisJoinLeaveManager(t, c, prefix, &recordingPresenceHandler{})
			h2 := &recordingPresenceHandler{}
			pm2 := newRedisJoinLeaveManager(t, c, prefix, h2)
			const ch = "room"
			require.NoError(t, pm2.Subscribe(ch))

			info := &ClientInfo{ClientID: "c1", UserID: "u1", ConnInfo: []byte("ci"), ChanInfo: []byte("chi")}
			res, err := pm1.AddPresence(context.Background(), ch, info, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			require.True(t, res.Joined)
			requireEvents(t, h2, "join:room:c1")

			// A touch of a present client publishes nothing.
			res, err = pm1.AddPresence(context.Background(), ch, info, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			require.False(t, res.Joined)
			// Presence without join/leave publishes nothing either.
			res, err = pm1.AddPresence(context.Background(), ch, &ClientInfo{ClientID: "c2", UserID: "u2"}, AddPresenceOptions{})
			require.NoError(t, err)
			require.False(t, res.Joined)

			p, err := presenceAll(pm1, ch)
			require.NoError(t, err)
			require.Len(t, p, 2)
			stats, err := pm1.PresenceStats(context.Background(), ch)
			require.NoError(t, err)
			require.Equal(t, PresenceStats{NumClients: 2, NumUsers: 2}, stats)

			rres, err := pm1.RemovePresence(context.Background(), ch, info, RemovePresenceOptions{EmitLeave: true})
			require.NoError(t, err)
			require.True(t, rres.Left)
			// Already removed: no leave.
			rres, err = pm1.RemovePresence(context.Background(), ch, info, RemovePresenceOptions{EmitLeave: true})
			require.NoError(t, err)
			require.False(t, rres.Left)

			// Join/leave without presence: unconditional, nothing stored.
			jo := &ClientInfo{ClientID: "j1", UserID: "uj"}
			res, err = pm1.AddPresence(context.Background(), ch, jo, AddPresenceOptions{EmitJoin: true, SkipStore: true})
			require.NoError(t, err)
			require.True(t, res.Joined)
			rres, err = pm1.RemovePresence(context.Background(), ch, jo, RemovePresenceOptions{EmitLeave: true, SkipStore: true})
			require.NoError(t, err)
			require.True(t, rres.Left)
			requireEvents(t, h2, "join:room:c1", "leave:room:c1", "join:room:j1", "leave:room:j1")
			p, err = presenceAll(pm1, ch)
			require.NoError(t, err)
			require.Len(t, p, 1)
			stats, err = pm1.PresenceStats(context.Background(), ch)
			require.NoError(t, err)
			require.Equal(t, PresenceStats{NumClients: 1, NumUsers: 1}, stats)

			// The leave carries the info passed in.
			h3 := &recordingInfoHandler{}
			pm3 := newRedisJoinLeaveManager(t, c, prefix, h3)
			require.NoError(t, pm3.Subscribe(ch))
			_, err = pm1.AddPresence(context.Background(), ch, &ClientInfo{ClientID: "c3", UserID: "u3", ConnInfo: []byte("x")}, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			_, err = pm1.RemovePresence(context.Background(), ch, &ClientInfo{ClientID: "c3", UserID: "u3", ConnInfo: []byte("x")}, RemovePresenceOptions{EmitLeave: true})
			require.NoError(t, err)
			// In a cluster, messages published before pm3 subscribed may still
			// reach it over the cluster bus: only c3's are checked.
			c3 := func() []*ClientInfo {
				var out []*ClientInfo
				for _, info := range h3.get() {
					if info.ClientID == "c3" {
						out = append(out, info)
					}
				}
				return out
			}
			require.Eventually(t, func() bool { return len(c3()) == 2 }, 5*time.Second, 10*time.Millisecond)
			for _, got := range c3() {
				require.Equal(t, &ClientInfo{ClientID: "c3", UserID: "u3", ConnInfo: []byte("x")}, got)
			}

			// pm2 gets c3's too, maybe later than pm3: in a cluster without
			// sharded PUB/SUB they may come through another node over the bus.
			requireEvents(t, h2, "join:room:c1", "leave:room:c1", "join:room:j1", "leave:room:j1", "join:room:c3", "leave:room:c3")

			// After Unsubscribe nothing arrives.
			require.NoError(t, pm2.Unsubscribe(ch))
			_, err = pm1.AddPresence(context.Background(), ch, &ClientInfo{ClientID: "c4"}, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			require.Eventually(t, func() bool {
				for _, info := range h3.get() {
					if info.ClientID == "c4" {
						return true
					}
				}
				return false
			}, 5*time.Second, 10*time.Millisecond)
			require.Len(t, h2.get(), 6)
		})
	}
}

type recordingInfoHandler struct {
	recordingPresenceHandler
	infos []*ClientInfo
}

func (h *recordingInfoHandler) HandleJoin(ch string, info *ClientInfo) error {
	h.mu.Lock()
	h.infos = append(h.infos, info)
	h.mu.Unlock()
	return nil
}

func (h *recordingInfoHandler) HandleLeave(ch string, info *ClientInfo) error {
	return h.HandleJoin(ch, info)
}

func (h *recordingInfoHandler) get() []*ClientInfo {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]*ClientInfo(nil), h.infos...)
}

// A PUB/SUB connection lost is replaced, and the channels subscribed are
// subscribed on the new one.
func TestRedisPresenceManagerResubscribe(t *testing.T) {
	t.Parallel()
	for _, c := range []redisJoinLeaveCase{{name: "single"}, {name: "cluster_sharded", cluster: true, partitions: 4}} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			prefix := getUniquePrefix()
			pm1 := newRedisJoinLeaveManager(t, c, prefix, &recordingPresenceHandler{})
			h2 := &recordingPresenceHandler{}
			pm2 := newRedisJoinLeaveManager(t, c, prefix, h2)
			const ch = "a"
			require.NoError(t, pm2.Subscribe(ch))

			ps := pm2.pubSubShards[0]
			partition := 0
			if c.partitions > 0 {
				partition = pm2.partition(ch)
			}
			ps.subClientsMu.Lock()
			conn := ps.subClients[partition][0]
			ps.subClientsMu.Unlock()
			conn.Close()

			// The loop restarts with a new connection and resubscribes the channel.
			require.Eventually(t, func() bool {
				ps.subClientsMu.Lock()
				defer ps.subClientsMu.Unlock()
				cur := ps.subClients[partition][0]
				return cur != nil && cur != conn
			}, 5*time.Second, 10*time.Millisecond)
			_, err := pm1.AddPresence(context.Background(), ch, &ClientInfo{ClientID: "c1"}, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			requireEvents(t, h2, "join:a:c1")
		})
	}
}

// With sharded PUB/SUB the presence keys and the join/leave channel of a
// channel share the partition's slot, and a channel name starting with "}"
// is fine (keys are not tagged by channel).
func TestRedisPresenceManagerShardedNaming(t *testing.T) {
	t.Parallel()
	c := redisJoinLeaveCase{cluster: true, partitions: 16, precomputed: true}
	pm := newRedisJoinLeaveManager(t, c, getUniquePrefix(), &recordingPresenceHandler{})
	s := pm.shards[0]
	for _, ch := range []string{"room", "}x", "a{b}c"} {
		slot := redisSlot(pm.eventChannelID(s, ch))
		for _, key := range []channelID{pm.presenceHashKey(s, ch), pm.presenceSetKey(s, ch), pm.userHashKey(s, ch), pm.userSetKey(s, ch)} {
			require.Equal(t, slot, redisSlot(string(key)), ch)
		}
		require.Equal(t, ch, pm.extractChannel(s, pm.eventChannelID(s, ch)))
		require.NoError(t, pm.Subscribe(ch))
		_, err := pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: "c1"}, AddPresenceOptions{EmitJoin: true})
		require.NoError(t, err)
		_, err = pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: "c2"}, AddPresenceOptions{EmitJoin: true, SkipStore: true})
		require.NoError(t, err)
	}
	_, err := NewRedisPresenceManager(pm.node, RedisPresenceManagerConfig{Shards: []*RedisShard{newStandaloneTestShard(t)}, NumShardedPubSubPartitions: 4})
	require.Error(t, err, "sharded PUB/SUB needs a cluster")
}

func newStandaloneTestShard(t *testing.T) *RedisShard {
	node, err := New(Config{LogLevel: LogLevelNone})
	require.NoError(t, err)
	s, err := NewRedisShard(node, testSingleRedisConf(6379))
	require.NoError(t, err)
	addCleanup(t, s.Close)
	return s
}

// End to end: a client on one node gets the join and leave of a client on
// another node, published by the presence manager (the brokers carry none).
func TestRedisJoinLeaveBetweenNodes(t *testing.T) {
	t.Parallel()
	prefix := getUniquePrefix()
	newNode := func() *Node {
		node, err := New(Config{LogLevel: LogLevelNone})
		require.NoError(t, err)
		s, err := NewRedisShard(node, testSingleRedisConf(6379))
		require.NoError(t, err)
		b, err := NewRedisBroker(node, RedisBrokerConfig{Prefix: prefix, Shards: []*RedisShard{s}})
		require.NoError(t, err)
		node.SetBroker(b)
		pm, err := NewRedisPresenceManager(node, RedisPresenceManagerConfig{Prefix: prefix, Shards: []*RedisShard{s}})
		require.NoError(t, err)
		node.SetPresenceManager(pm)
		require.NoError(t, node.Run())
		addCleanup(t, func() {
			_ = node.Shutdown(context.Background())
			s.Close()
		})
		return node
	}
	node1, node2 := newNode(), newNode()

	transport := newTestTransport(func() {})
	sink := make(chan []byte, 100)
	transport.setSink(sink)
	receiver := newTestConnectedClientWithTransport(t, context.Background(), node1, transport, "r")
	require.NoError(t, receiver.Subscribe("room", WithPushJoinLeave(true)))

	sender := newTestConnectedClientV2(t, node2, "s")
	require.NoError(t, sender.Subscribe("room", WithEmitJoinLeave(true), WithEmitPresence(true)))

	waitPush := func(kind string) {
		require.Eventually(t, func() bool {
			for {
				select {
				case data := <-sink:
					if bytesHasPush(data, kind, sender.uid) {
						return true
					}
				default:
					return false
				}
			}
		}, 5*time.Second, 10*time.Millisecond, kind)
	}
	waitPush("join")
	p, err := node1.Presence("room", PresenceOptions{})
	require.NoError(t, err)
	require.Len(t, presenceByClient(p), 1)

	sender.Unsubscribe("room")
	waitPush("leave")
}

func bytesHasPush(data []byte, kind, clientID string) bool {
	s := string(data)
	return strings.Contains(s, `"`+kind+`":`) && strings.Contains(s, clientID)
}

// redisOrderedCases are the cases where ordered presence is offered (zset mode
// with the sweep).
func redisOrderedCases(ordered func(string) bool) []redisJoinLeaveCase {
	var cases []redisJoinLeaveCase
	for _, c := range redisSweepCases {
		if c.fieldTTL {
			continue
		}
		c.ordered = ordered
		cases = append(cases, c)
	}
	return cases
}

func allOrdered(string) bool { return true }

// presenceOrderedPages reads all pages of an ordered read.
func presenceOrderedPages(t *testing.T, pm PresenceManager, ch string, limit int, reverse bool) ([]PresenceItem, []int) {
	t.Helper()
	var all []PresenceItem
	var sizes []int
	cursor := ""
	for {
		res, err := pm.Presence(context.Background(), ch, PresenceOptions{Ordered: true, Reverse: reverse, Limit: limit, Cursor: cursor})
		require.NoError(t, err)
		for _, e := range res.Items {
			require.Positive(t, e.JoinedAt, "an ordered read carries join times")
		}
		all = append(all, res.Items...)
		sizes = append(sizes, len(res.Items))
		if res.Cursor == "" {
			return all, sizes
		}
		cursor = res.Cursor
		require.Less(t, len(sizes), 10000)
	}
}

// requireOrdered checks entries are in (join time, client ID) order, newest
// first with reverse, without duplicates.
func requireOrdered(t *testing.T, entries []PresenceItem, reverse bool) {
	t.Helper()
	seen := map[string]struct{}{}
	for i, e := range entries {
		_, dup := seen[e.Info.ClientID]
		require.False(t, dup, "duplicate %s", e.Info.ClientID)
		seen[e.Info.ClientID] = struct{}{}
		if i == 0 {
			continue
		}
		p := entries[i-1]
		less := p.JoinedAt < e.JoinedAt || p.JoinedAt == e.JoinedAt && p.Info.ClientID < e.Info.ClientID
		if reverse {
			less = p.JoinedAt > e.JoinedAt || p.JoinedAt == e.JoinedAt && p.Info.ClientID > e.Info.ClientID
		}
		require.True(t, less, "%v before %v", p, e)
	}
}

// Ordered pages: exact sizes, no duplicates, full coverage, in join time order
// both ways; the join times are the ones the adds returned.
func TestRedisPresenceOrderedPages(t *testing.T) {
	t.Parallel()
	for _, c := range redisOrderedCases(allOrdered) {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			clock.Store(time.Now().Unix())
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"
			const num = 300
			joined := map[string]int64{}
			for i := 0; i < num; i++ {
				id := "c" + strconv.Itoa(i)
				res, err := pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: id, UserID: "u" + strconv.Itoa(i%7), ConnInfo: []byte(id)}, AddPresenceOptions{EmitJoin: i%2 == 0})
				require.NoError(t, err)
				require.Positive(t, res.JoinedAt)
				joined[id] = res.JoinedAt
				if i%50 == 0 {
					time.Sleep(2 * time.Millisecond) // several join times
				}
			}

			asc, sizes := presenceOrderedPages(t, pm, ch, 7, false)
			require.Len(t, asc, num)
			requireOrdered(t, asc, false)
			for i, size := range sizes {
				if i < len(sizes)-1 {
					require.Equal(t, 7, size)
				}
			}
			require.Equal(t, num/7+1, len(sizes))
			for _, e := range asc {
				require.Equal(t, joined[e.Info.ClientID], e.JoinedAt)
				require.Equal(t, []byte(e.Info.ClientID), e.Info.ConnInfo)
			}
			require.Less(t, asc[0].JoinedAt, asc[num-1].JoinedAt)

			desc, _ := presenceOrderedPages(t, pm, ch, 7, true)
			requireOrdered(t, desc, true)
			ascIDs := presenceEntryIDs(asc)
			descIDs := presenceEntryIDs(desc)
			reversed := slices.Clone(descIDs)
			slices.Reverse(reversed)
			require.Equal(t, ascIDs, reversed)

			// Limit <= 0: all of it in one result.
			res, err := pm.Presence(context.Background(), ch, PresenceOptions{Ordered: true})
			require.NoError(t, err)
			require.Equal(t, ascIDs, presenceEntryIDs(res.Items))
			require.Empty(t, res.Cursor)
			res, err = pm.Presence(context.Background(), ch, PresenceOptions{Ordered: true, Reverse: true, Limit: -1})
			require.NoError(t, err)
			require.Equal(t, descIDs, presenceEntryIDs(res.Items), "reverse")
			// One page with everything: no cursor.
			res, err = pm.Presence(context.Background(), ch, PresenceOptions{Ordered: true, Limit: num})
			require.NoError(t, err)
			require.Len(t, res.Items, num)
			require.Empty(t, res.Cursor)

			res, err = pm.Presence(context.Background(), "empty", PresenceOptions{Ordered: true, Limit: 10})
			require.NoError(t, err)
			require.Empty(t, res.Items)
			require.Empty(t, res.Cursor)
		})
	}
}

// Pages stay exact while members join and leave between them: a member
// present during the whole pagination is returned exactly once, members which
// left are not returned after leaving, new members come at the end.
func TestRedisPresenceOrderedPagesStable(t *testing.T) {
	t.Parallel()
	for _, c := range redisOrderedCases(allOrdered) {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			clock.Store(time.Now().Unix())
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			var ch string
			add := func(id string) {
				_, err := pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: id, UserID: "u"}, AddPresenceOptions{})
				require.NoError(t, err)
			}
			remove := func(id string) {
				_, err := pm.RemovePresence(context.Background(), ch, &ClientInfo{ClientID: id, UserID: "u"}, RemovePresenceOptions{})
				require.NoError(t, err)
			}
			for _, reverse := range []bool{false, true} {
				ch = "room" + strconv.FormatBool(reverse)
				for i := 0; i < 100; i++ {
					add("c" + strconv.Itoa(i))
				}
				full, err := pm.Presence(context.Background(), ch, PresenceOptions{Ordered: true, Reverse: reverse})
				require.NoError(t, err)
				order := presenceEntryIDs(full.Items)
				removed := map[string]bool{}
				var got []PresenceItem
				cursor := ""
				for page := 0; ; page++ {
					res, err := pm.Presence(context.Background(), ch, PresenceOptions{Ordered: true, Reverse: reverse, Limit: 10, Cursor: cursor})
					require.NoError(t, err)
					got = append(got, res.Items...)
					for _, e := range res.Items {
						require.False(t, removed[e.Info.ClientID], "removed %s returned", e.Info.ClientID)
					}
					if res.Cursor == "" {
						break
					}
					cursor = res.Cursor
					// Between pages: one already read leaves, one not yet read
					// leaves, a new one joins; and the member at the position
					// leaves (the cursor is a position, not a member).
					if page < 5 {
						last := res.Items[len(res.Items)-1].Info.ClientID
						remove(last)
						remove(res.Items[0].Info.ClientID)
						ahead := order[len(got)+len(removed)+3]
						remove(ahead)
						removed[ahead] = true
						add("new" + strconv.Itoa(page))
					}
				}
				requireOrdered(t, got, reverse)
				var expected []string
				for _, id := range order {
					if !removed[id] {
						expected = append(expected, id)
					}
				}
				var gotOld []string
				var gotNew int
				for _, id := range presenceEntryIDs(got) {
					if id[0] == 'n' {
						gotNew++
						continue
					}
					gotOld = append(gotOld, id)
				}
				require.Equal(t, expected, gotOld)
				if !reverse {
					require.Equal(t, 5, gotNew, "new members join at the end")
				} else {
					require.Zero(t, gotNew, "newest first: new members are before the position")
				}
			}
		})
	}
}

func redisOrderScore(t *testing.T, pm *RedisPresenceManager, ch string, id string) (int64, bool) {
	t.Helper()
	s := pm.getShard(ch)
	v, err := s.client.Do(context.Background(), s.client.B().Zscore().Key(string(pm.orderKey(s, ch))).Member(id).Build()).AsFloat64()
	if err != nil {
		return 0, false
	}
	return int64(v), true
}

// The join time is kept by refreshes; a removed, or swept, and added again
// client gets a new one; remove and the sweep take members out of the order.
func TestRedisPresenceOrderedJoinTime(t *testing.T) {
	t.Parallel()
	for _, c := range redisOrderedCases(allOrdered) {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			start := time.Now().Unix()
			clock.Store(start)
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"
			c1 := &ClientInfo{ClientID: "c1", UserID: "u1"}
			c2 := &ClientInfo{ClientID: "c2", UserID: "u2"}
			r1, err := pm.AddPresence(context.Background(), ch, c1, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			require.True(t, r1.Joined)
			require.Positive(t, r1.JoinedAt)
			require.InDelta(t, time.Now().UnixMilli(), r1.JoinedAt, 5000)
			r2, err := pm.AddPresence(context.Background(), ch, c2, AddPresenceOptions{})
			require.NoError(t, err)

			time.Sleep(3 * time.Millisecond)
			r, err := pm.AddPresence(context.Background(), ch, c1, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			require.False(t, r.Joined)
			require.Equal(t, r1.JoinedAt, r.JoinedAt, "a refresh keeps the join time")
			score, ok := redisOrderScore(t, pm, ch, "c1")
			require.True(t, ok)
			require.Equal(t, r1.JoinedAt, score)

			// Removed and added again: a new join time.
			_, err = pm.RemovePresence(context.Background(), ch, c1, RemovePresenceOptions{EmitLeave: true})
			require.NoError(t, err)
			_, ok = redisOrderScore(t, pm, ch, "c1")
			require.False(t, ok, "remove takes the member out")
			r, err = pm.AddPresence(context.Background(), ch, c1, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			require.Greater(t, r.JoinedAt, r1.JoinedAt)
			r1 = r

			// c2 expires and is swept: out of the order; added again, a new time.
			clock.Store(start + 5)
			_, err = pm.AddPresence(context.Background(), ch, c1, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			_, err = pm.sweepChannel(context.Background(), pm.getShard(ch), ch, start+11)
			require.NoError(t, err)
			_, ok = redisOrderScore(t, pm, ch, "c2")
			require.False(t, ok, "the sweep takes swept members out")
			score, ok = redisOrderScore(t, pm, ch, "c1")
			require.True(t, ok)
			require.Equal(t, r1.JoinedAt, score)
			r, err = pm.AddPresence(context.Background(), ch, c2, AddPresenceOptions{})
			require.NoError(t, err)
			require.Greater(t, r.JoinedAt, r2.JoinedAt)

			// A score left behind (keys expired as a whole): the add creating
			// the entry overwrites it.
			s := pm.getShard(ch)
			require.NoError(t, s.client.Do(context.Background(), s.client.B().Zadd().Key(string(pm.orderKey(s, ch))).ScoreMember().ScoreMember(1, "c3").Build()).Error())
			r, err = pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: "c3", UserID: "u3"}, AddPresenceOptions{})
			require.NoError(t, err)
			require.Greater(t, r.JoinedAt, r2.JoinedAt)
			score, ok = redisOrderScore(t, pm, ch, "c3")
			require.True(t, ok)
			require.Equal(t, r.JoinedAt, score)
		})
	}
}

// Ordered reads leave out expired entries not swept yet and order members
// without an entry; a page which skipped many is short and comes with a
// cursor.
func TestRedisPresenceOrderedSkips(t *testing.T) {
	t.Parallel()
	for _, c := range redisOrderedCases(allOrdered) {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			start := time.Now().Unix()
			clock.Store(start)
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"
			s := pm.getShard(ch)
			for i := 0; i < 50; i++ {
				id := "old" + strconv.Itoa(i)
				_, err := pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: id, UserID: "u"}, AddPresenceOptions{})
				require.NoError(t, err)
			}
			clock.Store(start + 5)
			for i := 0; i < 10; i++ {
				id := "c" + strconv.Itoa(i)
				_, err := pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: id, UserID: "u"}, AddPresenceOptions{})
				require.NoError(t, err)
			}
			// A stray: in the order, without an entry.
			require.NoError(t, s.client.Do(context.Background(), s.client.B().Zadd().Key(string(pm.orderKey(s, ch))).ScoreMember().ScoreMember(1, "stray").Build()).Error())
			clock.Store(start + 11) // the old ones expired, not swept.

			all, sizes := presenceOrderedPages(t, pm, ch, 5, false)
			require.Len(t, all, 10)
			requireOrdered(t, all, false)
			for _, e := range all {
				require.Equal(t, byte('c'), e.Info.ClientID[0])
			}
			require.Greater(t, len(sizes), 2)
			require.Zero(t, sizes[0], "the first page examined 20 skipped members")

			res, err := pm.Presence(context.Background(), ch, PresenceOptions{Ordered: true})
			require.NoError(t, err)
			require.Len(t, res.Items, 10)
		})
	}
}

// Ordering turned on for a channel with members: they get a join time at
// their next refresh, ordered reads leave them out until then. An ordered
// read of a channel without ordering is a bad request.
func TestRedisPresenceOrderedTurnedOn(t *testing.T) {
	t.Parallel()
	var on atomic.Bool
	for _, c := range redisOrderedCases(func(string) bool { return on.Load() })[:1] {
		var clock atomic.Int64
		clock.Store(time.Now().Unix())
		pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
		const ch = "room"
		c1 := &ClientInfo{ClientID: "c1", UserID: "u1"}
		c2 := &ClientInfo{ClientID: "c2", UserID: "u2"}
		for _, info := range []*ClientInfo{c1, c2} {
			r, err := pm.AddPresence(context.Background(), ch, info, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			require.Zero(t, r.JoinedAt)
		}
		_, err := pm.Presence(context.Background(), ch, PresenceOptions{Ordered: true})
		require.ErrorIs(t, err, ErrorBadRequest)
		_, ok := redisOrderScore(t, pm, ch, "c1")
		require.False(t, ok)

		on.Store(true)
		res, err := pm.Presence(context.Background(), ch, PresenceOptions{Ordered: true})
		require.NoError(t, err)
		require.Empty(t, res.Items)
		r, err := pm.AddPresence(context.Background(), ch, c2, AddPresenceOptions{EmitJoin: true})
		require.NoError(t, err)
		require.False(t, r.Joined)
		require.Positive(t, r.JoinedAt, "backfilled")
		res, err = pm.Presence(context.Background(), ch, PresenceOptions{Ordered: true, Limit: 10})
		require.NoError(t, err)
		require.Equal(t, []string{"c2"}, presenceEntryIDs(res.Items))
		require.Equal(t, r.JoinedAt, res.Items[0].JoinedAt)
		r2, err := pm.AddPresence(context.Background(), ch, c2, AddPresenceOptions{EmitJoin: true})
		require.NoError(t, err)
		require.Equal(t, r.JoinedAt, r2.JoinedAt)
	}
}

// Removals and the sweep take members out of the order also while ordering
// is off: turned on again, a client which left and came back meanwhile gets
// a new join time, and no member without an entry is left in the order.
func TestRedisPresenceOrderedTurnedOff(t *testing.T) {
	t.Parallel()
	var on atomic.Bool
	on.Store(true)
	for _, c := range redisOrderedCases(func(string) bool { return on.Load() }) {
		t.Run(c.name, func(t *testing.T) {
			var clock atomic.Int64
			start := time.Now().Unix()
			clock.Store(start)
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"
			c1 := &ClientInfo{ClientID: "c1", UserID: "u1"}
			c2 := &ClientInfo{ClientID: "c2", UserID: "u2"}
			c3 := &ClientInfo{ClientID: "c3", UserID: "u3"}
			var joined [3]int64
			for i, info := range []*ClientInfo{c1, c2, c3} {
				r, err := pm.AddPresence(context.Background(), ch, info, AddPresenceOptions{})
				require.NoError(t, err)
				require.Positive(t, r.JoinedAt)
				joined[i] = r.JoinedAt
			}
			time.Sleep(3 * time.Millisecond)

			on.Store(false)
			// c1 leaves and comes back, c2 expires and is swept, c3 stays.
			_, err := pm.RemovePresence(context.Background(), ch, c1, RemovePresenceOptions{})
			require.NoError(t, err)
			_, ok := redisOrderScore(t, pm, ch, "c1")
			require.False(t, ok, "remove takes the member out")
			_, err = pm.AddPresence(context.Background(), ch, c1, AddPresenceOptions{})
			require.NoError(t, err)
			clock.Store(start + 5)
			for _, info := range []*ClientInfo{c1, c3} {
				_, err = pm.AddPresence(context.Background(), ch, info, AddPresenceOptions{})
				require.NoError(t, err)
			}
			_, err = pm.sweepChannel(context.Background(), pm.getShard(ch), ch, start+11)
			require.NoError(t, err)
			_, ok = redisOrderScore(t, pm, ch, "c2")
			require.False(t, ok, "the sweep takes swept members out")

			on.Store(true)
			r, err := pm.AddPresence(context.Background(), ch, c1, AddPresenceOptions{})
			require.NoError(t, err)
			require.Greater(t, r.JoinedAt, joined[2], "a new join time")
			r, err = pm.AddPresence(context.Background(), ch, c3, AddPresenceOptions{})
			require.NoError(t, err)
			require.Equal(t, joined[2], r.JoinedAt, "kept while ordering was off")
			res, err := pm.Presence(context.Background(), ch, PresenceOptions{Ordered: true})
			require.NoError(t, err)
			require.Equal(t, []string{"c3", "c1"}, presenceEntryIDs(res.Items))
			s := pm.getShard(ch)
			n, err := s.client.Do(context.Background(), s.client.B().Zcard().Key(string(pm.orderKey(s, ch))).Build()).AsInt64()
			require.NoError(t, err)
			require.EqualValues(t, 2, n, "no member left without an entry")
		})
	}
}

// Bad cursors are bad requests: malformed, or of the other kind of read.
func TestRedisPresenceOrderedBadCursor(t *testing.T) {
	t.Parallel()
	var clock atomic.Int64
	clock.Store(time.Now().Unix())
	pm := newRedisSweepManager(t, redisOrderedCases(allOrdered)[0], getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
	const ch = "room"
	for i := 0; i < 3; i++ {
		id := "c" + strconv.Itoa(i)
		_, err := pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: id, UserID: "u"}, AddPresenceOptions{})
		require.NoError(t, err)
	}
	res, err := pm.Presence(context.Background(), ch, PresenceOptions{Ordered: true, Limit: 1})
	require.NoError(t, err)
	require.NotEmpty(t, res.Cursor)
	_, err = pm.Presence(context.Background(), ch, PresenceOptions{Limit: 1, Cursor: res.Cursor})
	require.ErrorIs(t, err, ErrorBadRequest, "an ordered cursor in an unordered read")
	for _, cursor := range []string{"0", "12", "x", "o:", "o:1", "o:1:", "o:x:c1", "o:-1:c1"} {
		_, err = pm.Presence(context.Background(), ch, PresenceOptions{Ordered: true, Limit: 1, Cursor: cursor})
		require.ErrorIs(t, err, ErrorBadRequest, cursor)
	}
}

// The ordered read is read-only (ReadFromReplica).
func TestRedisPresenceOrderedReadOnly(t *testing.T) {
	t.Parallel()
	for _, c := range redisOrderedCases(allOrdered) {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			clock.Store(time.Now().Unix())
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"
			for i := 0; i < 5; i++ {
				id := "c" + strconv.Itoa(i)
				_, err := pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: id, UserID: "u"}, AddPresenceOptions{})
				require.NoError(t, err)
			}
			s := pm.getShard(ch)
			keys, args := pm.presenceOrderedScriptKeysArgs(s, ch, PresenceOptions{Ordered: true, Limit: 2}, presencePosition{})
			require.NoError(t, evalRO(t, s, presenceOrderedScriptSource, keys, args))
			keys, args = pm.presenceOrderedScriptKeysArgs(s, ch, PresenceOptions{Ordered: true, Reverse: true, Limit: 2}, presencePosition{joinedAt: time.Now().UnixMilli(), clientID: "c3"})
			require.NoError(t, evalRO(t, s, presenceOrderedScriptSource, keys, args))
		})
	}
}

// The order key has the long expiry of what only the sweep removes: set when
// a member is added, not renewed by refreshes, renewed by sweep visits, and
// deleted with the channel's last entry.
func TestRedisPresenceOrderKeyExpire(t *testing.T) {
	t.Parallel()
	for _, c := range redisOrderedCases(allOrdered) {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			start := time.Now().Unix()
			clock.Store(start)
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"
			s := pm.getShard(ch)
			ctx := context.Background()
			orderKey := string(pm.orderKey(s, ch))
			long := int64(sweepOnlyExpireSeconds(pm.sweepKeyExpireSeconds()))
			ttl := func() int64 {
				v, err := s.client.Do(ctx, s.client.B().Ttl().Key(orderKey).Build()).AsInt64()
				require.NoError(t, err)
				return v
			}
			requireLong := func() {
				t.Helper()
				v := ttl()
				require.Greater(t, v, long-10)
				require.LessOrEqual(t, v, long)
			}
			shorten := func() {
				require.NoError(t, s.client.Do(ctx, s.client.B().Expire().Key(orderKey).Seconds(100).Build()).Error())
			}
			c1 := &ClientInfo{ClientID: "c1", UserID: "u1"}
			c2 := &ClientInfo{ClientID: "c2", UserID: "u2"}
			_, err := pm.AddPresence(context.Background(), ch, c1, AddPresenceOptions{})
			require.NoError(t, err)
			requireLong()
			shorten()
			_, err = pm.AddPresence(context.Background(), ch, c1, AddPresenceOptions{})
			require.NoError(t, err)
			require.LessOrEqual(t, ttl(), int64(100), "a refresh does not renew it")

			clock.Store(start + 5)
			_, err = pm.AddPresence(context.Background(), ch, c2, AddPresenceOptions{})
			require.NoError(t, err)
			requireLong()
			shorten()
			_, err = pm.sweepChannel(ctx, s, ch, start+11) // c1 swept, c2 left
			require.NoError(t, err)
			requireLong()

			// A stray (left by keys which expired as a whole) goes with the
			// last entry.
			require.NoError(t, s.client.Do(ctx, s.client.B().Zadd().Key(orderKey).ScoreMember().ScoreMember(1, "stray").Build()).Error())
			_, err = pm.sweepChannel(ctx, s, ch, start+100) // the last entry swept
			require.NoError(t, err)
			require.EqualValues(t, -2, ttl())
		})
	}
}

// Many members with the same join time (one millisecond, or one batched add)
// across chunk boundaries: pages and full reads stay exact in both
// directions, full reads past the script's chunk of 1000.
func TestRedisPresenceOrderedTies(t *testing.T) {
	t.Parallel()
	for _, c := range redisOrderedCases(allOrdered)[:3:3] {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			clock.Store(time.Now().Unix())
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"
			const num = 2500
			s := pm.getShard(ch)
			for i := 0; i < num; i++ {
				id := "c" + strconv.Itoa(i)
				_, err := pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: id, UserID: "u"}, AddPresenceOptions{})
				require.NoError(t, err)
			}
			// Join times: 3 values, ~830 members each, so ties span chunks
			// (1000 for full reads) and pages.
			cmd := s.client.B().Zadd().Key(string(pm.orderKey(s, ch))).Xx().ScoreMember()
			for i := 0; i < num; i++ {
				cmd = cmd.ScoreMember(float64(1000+i%3), "c"+strconv.Itoa(i))
			}
			require.NoError(t, s.client.Do(context.Background(), cmd.Build()).Error())

			var want []string
			for _, score := range []int{1000, 1001, 1002} {
				var ids []string
				for i := score - 1000; i < num; i += 3 {
					ids = append(ids, "c"+strconv.Itoa(i))
				}
				slices.Sort(ids)
				want = append(want, ids...)
			}
			wantDesc := slices.Clone(want)
			slices.Reverse(wantDesc)

			for _, limit := range []int{0, 7, 1000} {
				for _, reverse := range []bool{false, true} {
					var got []PresenceItem
					if limit == 0 {
						res, err := pm.Presence(context.Background(), ch, PresenceOptions{Ordered: true, Reverse: reverse})
						require.NoError(t, err)
						got = res.Items
					} else {
						got, _ = presenceOrderedPages(t, pm, ch, limit, reverse)
					}
					expected := want
					if reverse {
						expected = wantDesc
					}
					require.Equal(t, expected, presenceEntryIDs(got), "limit %d reverse %v", limit, reverse)
				}
			}
		})
	}
}

func redisPresencePages(t *testing.T, pm *RedisPresenceManager, ch string, limit int) (map[string]*ClientInfo, int) {
	all := map[string]*ClientInfo{}
	pages := 0
	cursor := ""
	for {
		res, err := pm.Presence(context.Background(), ch, PresenceOptions{Cursor: cursor, Limit: limit})
		require.NoError(t, err)
		pages++
		for id, info := range presenceByClient(res) {
			all[id] = info
		}
		if res.Cursor == "" {
			return all, pages
		}
		cursor = res.Cursor
		require.Less(t, pages, 10000)
	}
}

// Pages cover all entries (HSCAN of a hash past listpack size gives several
// pages), leave expired entries out without removing them, and agree with a
// full read.
func TestRedisPresencePages(t *testing.T) {
	t.Parallel()
	for _, c := range redisJoinLeaveCases {
		if c.noExpireLeave && c.fieldTTL {
			continue // Redis expires the fields by its own clock, not the test's.
		}
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			start := time.Now().Unix()
			clock.Store(start)
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"

			// Expired later: added with join/leave, so in hash field TTL mode
			// their expiry is the mark's score (the test clock), not a field TTL.
			const numOld = 20
			for i := 0; i < numOld; i++ {
				id := "old" + strconv.Itoa(i)
				_, err := pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: id, UserID: "u"}, AddPresenceOptions{EmitJoin: true})
				require.NoError(t, err)
			}
			clock.Add(5)
			const numFresh = 1000 // past hash-max-listpack-entries (128 by default, 512 here), so HSCAN pages
			for i := 0; i < numFresh; i++ {
				id := "c" + strconv.Itoa(i)
				_, err := pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: id, UserID: "u" + strconv.Itoa(i%7), ConnInfo: []byte(id)}, AddPresenceOptions{EmitJoin: i%2 == 0})
				require.NoError(t, err)
			}

			all, pages := redisPresencePages(t, pm, ch, 50)
			require.Len(t, all, numOld+numFresh)
			require.Greater(t, pages, 1)
			require.Equal(t, []byte("c7"), all["c7"].ConnInfo)

			clock.Add(6) // the old entries expire, the fresh ones not yet.
			all, _ = redisPresencePages(t, pm, ch, 50)
			require.Len(t, all, numFresh)
			for id := range all {
				require.NotContains(t, id, "old")
			}
			// Without the sweep a full read deletes expired entries; pages
			// only leave them out, so they agree either way.
			full, err := presenceAll(pm, ch)
			require.NoError(t, err)
			require.Len(t, full, numFresh)

			// A limit larger than the channel: one page.
			all, pages = redisPresencePages(t, pm, ch, 10000)
			require.Len(t, all, numFresh)
			require.Equal(t, 1, pages)

			_, err = pm.Presence(context.Background(), ch, PresenceOptions{Cursor: "not-a-cursor", Limit: 10})
			require.ErrorIs(t, err, ErrorBadRequest)

			res, err := pm.Presence(context.Background(), "empty", PresenceOptions{Limit: 10})
			require.NoError(t, err)
			require.Empty(t, presenceByClient(res))
			require.Empty(t, res.Cursor)
		})
	}
}

func evalRO(t *testing.T, s *RedisShard, src string, keys, args []string) error {
	t.Helper()
	cmd := s.client.B().EvalRo().Script(src).Numkeys(int64(len(keys))).Key(keys...).Arg(args...).Build()
	return s.client.Do(context.Background(), cmd).Error()
}

// With the sweep every read script is read-only, so ReadFromReplica works
// without hash field TTL: EVAL_RO refuses a script which writes, as a replica
// does. Without the sweep a full read removes expired entries.
func TestRedisPresenceReadsReadOnly(t *testing.T) {
	t.Parallel()
	cases := append([]redisJoinLeaveCase{}, redisSweepCases...)
	cases = append(cases, redisJoinLeaveCase{name: "cluster_no_sweep", cluster: true})
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			clock.Store(time.Now().Unix())
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"
			for i := 0; i < 5; i++ {
				id := "c" + strconv.Itoa(i)
				_, err := pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: id, UserID: "u" + strconv.Itoa(i)}, AddPresenceOptions{EmitJoin: true})
				require.NoError(t, err)
			}
			clock.Add(11) // all expired, none swept.
			s := pm.getShard(ch)

			keys, args, err := pm.presenceScriptKeysArgs(s, ch)
			require.NoError(t, err)
			fullErr := evalRO(t, s, presenceScriptSource, keys, args)
			if !pm.sweepEnabled(s) {
				require.ErrorContains(t, fullErr, "Write commands are not allowed from read-only scripts", "a full read without the sweep removes expired entries")
				return
			}
			require.NoError(t, fullErr)
			keys, args, err = pm.presenceStatsScriptKeysArgs(s, ch)
			require.NoError(t, err)
			require.NoError(t, evalRO(t, s, presenceStatsScriptSource, keys, args))
			keys, args = pm.presencePageScriptKeysArgs(s, ch, PresenceOptions{Limit: 2})
			require.NoError(t, evalRO(t, s, presencePageScriptSource, keys, args))
		})
	}
}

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
		LeaveOnExpire:               c.leaveOnExpire(),
		sweepInterval:               sweepInterval,
		OrderedPresence:             c.ordered,
		sweepIdleWaitMax:            fastSweepIdleWait(sweepInterval),
	})
	require.NoError(t, err)
	if clock != nil {
		pm.now = func() time.Time { return time.Unix(clock.Load(), 0) }
	}
	require.NoError(t, pm.RegisterEventHandler(h))
	pm.sweepHold[s].Store(0) // the hold of a start, see TestRedisPresenceSweepHeldAtStart.
	addCleanup(t, func() {
		_ = pm.Close(context.Background())
		s.Close()
	})
	return pm
}

// fastSweepIdleWait caps the idle wait of a test running the sweep loop: the
// test moves the clock, not time, so the loop must not wait a presence TTL.
func fastSweepIdleWait(sweepInterval time.Duration) time.Duration {
	if sweepInterval < time.Second {
		return sweepInterval
	}
	return 0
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
			_, err := pm1.AddPresence(context.Background(), ch, c1, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			_, err = pm1.AddPresence(context.Background(), ch, c2, AddPresenceOptions{}) // presence only
			require.NoError(t, err)
			_, err = pm1.AddPresence(context.Background(), ch, c3, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			require.Eventually(t, func() bool { return len(h2.get()) == 2 }, 5*time.Second, 10*time.Millisecond)

			// The channel is due when its entries expire.
			score, ok := sweepIndexScore(t, pm1, ch)
			require.True(t, ok)
			require.Equal(t, float64(start+10), score)

			// Past the TTL: c3 is touched (before the sweep: kept, no join).
			clock.Store(start + 11)
			res, err := pm1.AddPresence(context.Background(), ch, c3, AddPresenceOptions{EmitJoin: true})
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
				stats, err := pm1.PresenceStats(context.Background(), ch)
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
			rres, err := pm1.RemovePresence(context.Background(), ch, c3, RemovePresenceOptions{EmitLeave: true})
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
			_, err := pm.AddPresence(context.Background(), "room", &ClientInfo{ClientID: "c1"}, AddPresenceOptions{EmitJoin: true})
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
	_, err := pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: "c1"}, AddPresenceOptions{EmitJoin: true})
	require.NoError(t, err)
	requireEvents(t, h, "join:room:c1")
	clock.Store(start + 11)
	p, err := presenceAll(pm, ch)
	require.NoError(t, err)
	require.Empty(t, p)
	// The read deleted it: a touch adds it again with a join (no leave between,
	// the documented pairing exception of this topology).
	res, err := pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: "c1"}, AddPresenceOptions{EmitJoin: true})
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

	_, err := pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: "c1", UserID: "u1"}, AddPresenceOptions{EmitJoin: true})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return len(h.get()) == 1 }, 5*time.Second, 10*time.Millisecond)

	// The entry expired while Redis was unavailable: the node saw an error.
	clock.Store(start + 11)
	pm.holdSweep(s, errors.New("redis unavailable"))
	require.True(t, pm.sweepHeld(s))
	pm.sweepIndex(s, pm.sweepIndexKey(s, ch), time.Second)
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
	pm.sweepIndex(s, pm.sweepIndexKey(s, ch), time.Second)
	require.Eventually(t, func() bool { return len(h.get()) == 2 }, 5*time.Second, 10*time.Millisecond)
}

// A node starting just after a Redis outage it didn't see does not sweep the
// live clients of other nodes, whose expired entries are not updated yet.
func TestRedisPresenceSweepHeldAtStart(t *testing.T) {
	t.Parallel()
	node, err := New(Config{LogLevel: LogLevelNone})
	require.NoError(t, err)
	s := newStandaloneTestShard(t)
	pm, err := NewRedisPresenceManager(node, RedisPresenceManagerConfig{Prefix: getUniquePrefix(), Shards: []*RedisShard{s}, LeaveOnExpire: true, sweepInterval: time.Hour})
	require.NoError(t, err)
	addCleanup(t, func() { _ = pm.Close(context.Background()) })
	var clock atomic.Int64
	start := time.Now().Unix()
	clock.Store(start)
	pm.now = func() time.Time { return time.Unix(clock.Load(), 0) }
	require.False(t, pm.sweepHeld(s))
	require.NoError(t, pm.RegisterEventHandler(&recordingPresenceHandler{}))
	require.True(t, pm.sweepHeld(s), "a starting node must hold the sweep")
	clock.Store(start + int64(pm.sweepHoldDuration().Seconds()) + 1)
	require.False(t, pm.sweepHeld(s), "only for the hold duration")
}

// Nodes of both storage modes run while UseHashFieldTTL is rolled out: the
// sweep of one mode must not take a channel out of the other's index.
func TestRedisPresenceSweepIndexPerMode(t *testing.T) {
	t.Parallel()
	for _, fieldTTL := range []bool{false, true} {
		t.Run(fmt.Sprintf("field_ttl_%v", fieldTTL), func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			start := time.Now().Unix()
			clock.Store(start)
			prefix := getUniquePrefix()
			h := &recordingPresenceHandler{}
			pm := newRedisSweepManager(t, redisJoinLeaveCase{fieldTTL: fieldTTL}, prefix, h, time.Hour, &clock)
			other := newRedisSweepManager(t, redisJoinLeaveCase{fieldTTL: !fieldTTL}, prefix, &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"
			require.NoError(t, pm.Subscribe(ch))
			sweep := func(m *RedisPresenceManager) {
				s := m.getShard(ch)
				m.sweepIndex(s, m.sweepIndexKey(s, ch), time.Second)
			}
			add := func() {
				_, err := pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: "c1", UserID: "u1"}, AddPresenceOptions{EmitJoin: true})
				require.NoError(t, err)
			}
			add()
			clock.Store(start + 5)
			add()
			clock.Store(start + 10) // due in the index, not expired.
			sweep(other)
			_, ok := sweepIndexScore(t, pm, ch)
			require.True(t, ok)
			clock.Store(start + 20) // its node crashed.
			sweep(pm)
			requireEvents(t, h, "join:room:c1", "leave:room:c1")
		})
	}
}

// An add without EmitJoin over an entry added with it updates its expiry.
func TestRedisPresenceUnmarkedAddOverMarked(t *testing.T) {
	t.Parallel()
	for _, c := range redisSweepCases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			start := time.Now().Unix()
			clock.Store(start)
			h := &recordingPresenceHandler{}
			pm := newRedisSweepManager(t, c, getUniquePrefix(), h, time.Hour, &clock)
			const ch = "room"
			require.NoError(t, pm.Subscribe(ch))
			s := pm.getShard(ch)
			add := func(emitJoin bool) {
				_, err := pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: "c1", UserID: "u1"}, AddPresenceOptions{EmitJoin: emitJoin})
				require.NoError(t, err)
			}
			add(true)
			clock.Store(start + 8)
			add(false)
			clock.Store(start + 11)
			n, err := pm.sweepChannel(context.Background(), s, ch, clock.Load())
			require.NoError(t, err)
			require.Zero(t, n, "a live client must not leave")
			p, err := presenceAll(pm, ch)
			require.NoError(t, err)
			require.Len(t, p, 1)
			// Still marked: it leaves once it expires.
			clock.Store(start + 19)
			n, err = pm.sweepChannel(context.Background(), s, ch, clock.Load())
			require.NoError(t, err)
			require.EqualValues(t, 1, n)
			requireEvents(t, h, "join:room:c1", "leave:room:c1")
		})
	}
}

// A user gone while the entry is still there (the entry's update came late)
// is counted again by the update, and once.
func TestRedisPresenceUserCountedAgain(t *testing.T) {
	t.Parallel()
	for _, c := range redisSweepCases {
		if !c.mapping {
			continue
		}
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			clock.Store(time.Now().Unix())
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"
			ctx := context.Background()
			s := pm.getShard(ch)
			info := &ClientInfo{ClientID: "c1", UserID: "u1"}
			add := func() {
				_, err := pm.AddPresence(ctx, ch, info, AddPresenceOptions{EmitJoin: true})
				require.NoError(t, err)
			}
			requireUsers := func(clients, users int) {
				stats, err := pm.PresenceStats(ctx, ch)
				require.NoError(t, err)
				require.Equal(t, PresenceStats{NumClients: clients, NumUsers: users}, stats)
			}
			add()
			requireUsers(1, 1)
			// As the user's expiry (hash field TTL) or the sweep does.
			require.NoError(t, s.client.Do(ctx, s.client.B().Hdel().Key(string(pm.userHashKey(s, ch))).Field("u1").Build()).Error())
			require.NoError(t, s.client.Do(ctx, s.client.B().Zrem().Key(string(pm.userSetKey(s, ch))).Member("u1").Build()).Error())
			requireUsers(1, 0)
			add()
			add()
			requireUsers(1, 1)
			if c.fieldTTL {
				ttl, err := s.client.Do(ctx, s.client.B().Httl().Key(string(pm.userHashKey(s, ch))).Fields().Numfields(1).Field("u1").Build()).AsIntSlice()
				require.NoError(t, err)
				require.Positive(t, ttl[0], "the user must expire")
			}
			_, err := pm.RemovePresence(ctx, ch, info, RemovePresenceOptions{EmitLeave: true})
			require.NoError(t, err)
			requireUsers(0, 0)
		})
	}
}

// Unordered pages are read from the primary with ReadFromReplica too: their
// cursor is only valid in the server which returned it.
func TestRedisPresencePagesFromPrimary(t *testing.T) {
	t.Parallel()
	pm := newRedisSweepManager(t, redisJoinLeaveCase{}, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, nil)
	s := pm.getShard("room")
	_, err := pm.AddPresence(context.Background(), "room", &ClientInfo{ClientID: "c1"}, AddPresenceOptions{})
	require.NoError(t, err)
	replica, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{"127.0.0.1:6379"}, DisableCache: true})
	require.NoError(t, err)
	replica.Close() // reads sent to it fail.
	s.replicaClient = replica
	pm.config.ReadFromReplica = true
	_, err = pm.Presence(context.Background(), "room", PresenceOptions{})
	require.Error(t, err, "a full read goes to the replica")
	res, err := pm.Presence(context.Background(), "room", PresenceOptions{Limit: 10})
	require.NoError(t, err)
	require.Len(t, res.Items, 1)
}

// A limit past what a Lua number holds exactly reads all.
func TestRedisPresenceOrderedHugeLimit(t *testing.T) {
	t.Parallel()
	pm := newRedisSweepManager(t, redisJoinLeaveCase{ordered: allOrdered}, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, nil)
	_, err := pm.AddPresence(context.Background(), "room", &ClientInfo{ClientID: "c1"}, AddPresenceOptions{})
	require.NoError(t, err)
	res, err := pm.Presence(context.Background(), "room", PresenceOptions{Ordered: true, Limit: math.MaxInt})
	require.NoError(t, err)
	require.Len(t, res.Items, 1)
	require.Empty(t, res.Cursor)
}

// A node's presence PUB/SUB connection to a shard lost holds its sweep of the
// shard: every node keeps that connection, so a node without clients, or
// waiting idle through a Redis outage, holds its sweep after the outage too,
// and does not sweep the live clients of other nodes whose updates failed.
// Not parallel: it kills every PUB/SUB connection of the test Redis.
func TestRedisPresencePubSubLossHoldsSweep(t *testing.T) {
	c := redisJoinLeaveCase{name: "zset"}
	var clock atomic.Int64
	start := time.Now().Unix()
	clock.Store(start)
	pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
	s := pm.getShard("room")
	require.False(t, pm.sweepHeld(s), "no error yet")

	// The same connection error a Redis restart or failover produces.
	require.NoError(t, probeTestRedisDo(t, "127.0.0.1:6379", "CLIENT", "KILL", "TYPE", "pubsub").Error())
	// The loop restarts after a 250ms backoff: the clock moves past the
	// end's hold as soon as it is seen, before that, and the restart's
	// subscribe must hold the sweep again, counted from Redis being back.
	later := start + 2*int64(pm.sweepHoldDuration().Seconds())
	require.Eventually(t, func() bool {
		if !pm.sweepHeld(s) {
			return false
		}
		clock.Store(later)
		return true
	}, 10*time.Second, time.Millisecond, "a lost presence PUB/SUB connection must hold the sweep")
	require.False(t, pm.sweepHeld(s))
	require.Eventually(t, func() bool { return pm.sweepHeld(s) }, 10*time.Second, 10*time.Millisecond,
		"a presence PUB/SUB loop subscribing again after an end must hold the sweep")

	// Shutdown (the presence manager closed, then its shard, which ends the
	// loops) holds nothing.
	pm2 := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, nil)
	s2 := pm2.getShard("room")
	require.NoError(t, pm2.Close(context.Background()))
	s2.Close()
	require.Never(t, func() bool { return pm2.sweepHeld(s2) }, 500*time.Millisecond, 10*time.Millisecond,
		"loops ended by shutdown must not hold the sweep")
}

// A start result of an ended run of the loop (its goroutine reporting after
// the connection was lost) does not take the restart's hold. Not parallel:
// another test killing PUB/SUB connections would end this manager's loops.
func TestRedisPresencePubSubLoopHoldIgnoresEndedRun(t *testing.T) {
	pm := newRedisSweepManager(t, redisJoinLeaveCase{name: "zset"}, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, nil)
	s := pm.getShard("room")
	hold := pm.sweepHold[s]
	h := pm.newPubSubLoopHold(s)
	first := h.run()
	h.started(first, nil)
	require.False(t, pm.sweepHeld(s), "a first start holds nothing")
	h.ended()
	require.True(t, pm.sweepHeld(s), "an ended loop holds the sweep")
	hold.Store(0)
	h.started(first, nil)
	require.False(t, pm.sweepHeld(s), "a late start result of the ended run holds nothing")
	h.started(h.run(), errors.New("connect failed"))
	require.False(t, pm.sweepHeld(s), "a failed restart holds nothing more")
	h.started(h.run(), nil)
	require.True(t, pm.sweepHeld(s), "the restart subscribing holds the sweep")
	hold.Store(0)
	h.started(h.run(), nil)
	require.False(t, pm.sweepHeld(s), "one hold per end")
}

// A sweep round whose calls fail holds the sweep, and the next round of the
// same index sees it: the failed channels stay due, and taking them again at
// once would hammer a Redis which refuses the calls.
func TestRedisPresenceSweepStopsAfterFailedRound(t *testing.T) {
	t.Parallel()
	c := redisJoinLeaveCase{name: "zset"}
	var clock atomic.Int64
	start := time.Now().Unix()
	clock.Store(start)
	pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
	pm.config.sweepChannelBatch = 1
	for _, ch := range []string{"a", "b"} {
		_, err := pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: "c1", UserID: "u1"}, AddPresenceOptions{EmitJoin: true})
		require.NoError(t, err)
	}
	clock.Store(start + 11)
	pm.sweepScript = rueidis.NewLuaScript(`return redis.error_reply("ERR sweep refused")`)

	s := pm.getShard("a")
	done := make(chan struct{})
	go func() {
		pm.sweepIndex(s, pm.sweepIndexKey(s, "a"), time.Second)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the sweep kept taking the failed channels")
	}
	require.True(t, pm.sweepHeld(s))
}

// A failed remove holds the sweep, as a failed add does.
func TestRedisPresenceRemoveErrorHoldsSweep(t *testing.T) {
	t.Parallel()
	pm := newRedisSweepManager(t, redisJoinLeaveCase{name: "zset"}, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, nil)
	s := pm.getShard("a")
	require.False(t, pm.sweepHeld(s))
	pm.remPresenceScript = rueidis.NewLuaScript(`return redis.error_reply("ERR remove refused")`)
	_, err := pm.RemovePresence(context.Background(), "a", &ClientInfo{ClientID: "c1", UserID: "u1"}, RemovePresenceOptions{EmitLeave: true})
	require.Error(t, err)
	require.True(t, pm.sweepHeld(s))
}

// A sweep loop waits for the earliest channel of its index, at most a presence
// TTL: a channel indexed meanwhile is due no earlier.
func TestRedisPresenceSweepWaitsForEarliestChannel(t *testing.T) {
	t.Parallel()
	var clock atomic.Int64
	start := time.Now().Unix()
	clock.Store(start)
	h := &recordingInfoHandler{}
	pm := newRedisSweepManager(t, redisJoinLeaveCase{name: "zset"}, getUniquePrefix(), h, time.Hour, &clock)
	require.NoError(t, pm.Subscribe("room"))
	s := pm.getShard("room")
	key := pm.sweepIndexKey(s, "room")

	require.Equal(t, 10*time.Second, pm.sweepIndex(s, key, time.Second), "an empty index: a presence TTL")
	_, err := pm.AddPresence(context.Background(), "room", &ClientInfo{ClientID: "c1", UserID: "u1"}, AddPresenceOptions{EmitJoin: true})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return len(h.get()) == 1 }, 5*time.Second, 10*time.Millisecond)

	clock.Store(start + 3)
	require.Equal(t, 7*time.Second, pm.sweepIndex(s, key, time.Second), "until the entry expires")
	clock.Store(start + 9)
	require.Equal(t, 2*time.Second, pm.sweepIndex(s, key, 2*time.Second), "not less than the interval")
	clock.Store(start + 10)
	require.Equal(t, 10*time.Second, pm.sweepIndex(s, key, time.Second), "a swept round leaves nothing due")
	require.Eventually(t, func() bool { return len(h.get()) == 2 }, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, 10*time.Second, pm.sweepIndex(s, key, time.Second))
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
			_, err := pm.AddPresence(context.Background(), ch, c1, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			requireLong(ttl(markKey))
			requireLong(ttl(indexKey))
			if c.fieldTTL {
				requireLong(fieldTTL("c1"))
				// A touch renews the field's long TTL (HSET clears it).
				require.NoError(t, s.client.Do(ctx, s.client.B().Arbitrary("HEXPIRE").Keys(hashKey).Args("100", "FIELDS", "1", "c1").Build()).Error())
				_, err = pm.AddPresence(context.Background(), ch, c1, AddPresenceOptions{EmitJoin: true})
				require.NoError(t, err)
				requireLong(fieldTTL("c1"))
			}

			// c2 stays past c1's expiry: the sweep visits the channel, leaves
			// it in the index and renews the expiries.
			clock.Store(start + 5)
			_, err = pm.AddPresence(context.Background(), ch, c2, AddPresenceOptions{EmitJoin: true})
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

			_, err := pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: "c1", UserID: "u1"}, AddPresenceOptions{EmitJoin: true})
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

// The Redis presence manager and broker make their calls with the context
// they get: calls with a canceled context fail and change nothing.
func TestRedisCallsUseContext(t *testing.T) {
	node := testNode(t)
	pm := newTestRedisPresenceManager(t, node, false, false, false, 6379)
	defer stopRedisPresenceManager(pm)
	b := newTestRedisBroker(t, testNode(t), true, false, 6379)
	defer stopRedisBroker(b)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ch := "ctx_" + uuid.NewString()
	info := &ClientInfo{ClientID: "c1", UserID: "u1"}

	_, err := pm.AddPresence(ctx, ch, info, AddPresenceOptions{EmitJoin: true})
	require.ErrorIs(t, err, context.Canceled)
	_, err = pm.AddPresence(ctx, ch, info, AddPresenceOptions{EmitJoin: true, SkipStore: true})
	require.ErrorIs(t, err, context.Canceled)
	_, err = pm.Presence(ctx, ch, PresenceOptions{})
	require.ErrorIs(t, err, context.Canceled)
	_, err = pm.Presence(ctx, ch, PresenceOptions{Limit: 10})
	require.ErrorIs(t, err, context.Canceled)
	_, err = pm.PresenceStats(ctx, ch)
	require.ErrorIs(t, err, context.Canceled)
	_, err = pm.RemovePresence(ctx, ch, info, RemovePresenceOptions{EmitLeave: true})
	require.ErrorIs(t, err, context.Canceled)
	res, err := pm.Presence(context.Background(), ch, PresenceOptions{})
	require.NoError(t, err)
	require.Empty(t, res.Items)

	history := PublishOptions{HistorySize: 10, HistoryTTL: time.Minute}
	_, err = b.Publish(ctx, ch, []byte("{}"), history)
	require.ErrorIs(t, err, context.Canceled)
	_, err = b.Publish(ctx, ch, []byte("{}"), PublishOptions{})
	require.ErrorIs(t, err, context.Canceled)
	_, _, err = b.History(ctx, ch, HistoryOptions{Filter: HistoryFilter{Limit: -1}})
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, b.RemoveHistory(ctx, ch), context.Canceled)
	pubs, _, err := b.History(context.Background(), ch, HistoryOptions{Filter: HistoryFilter{Limit: -1}})
	require.NoError(t, err)
	require.Empty(t, pubs)
}

// callCounter counts the calls of one command made through a client: exact,
// also when others use the same Redis.
type callCounter struct {
	rueidis.Client
	command string
	calls   *atomic.Int64
}

func (c callCounter) Do(ctx context.Context, cmd rueidis.Completed) rueidis.RedisResult {
	if cmd.Commands()[0] == c.command {
		c.calls.Add(1)
	}
	return c.Client.Do(ctx, cmd)
}

func (c callCounter) DoMulti(ctx context.Context, cmds ...rueidis.Completed) []rueidis.RedisResult {
	for _, cmd := range cmds {
		if cmd.Commands()[0] == c.command {
			c.calls.Add(1)
		}
	}
	return c.Client.DoMulti(ctx, cmds...)
}

// knowNodes makes the node know num nodes, itself included.
func knowNodes(n *Node, num int) {
	n.nodes.add(&controlpb.Node{Uid: n.ID()})
	for i := 1; i < num; i++ {
		n.nodes.add(&controlpb.Node{Uid: "other-" + strconv.Itoa(i)})
	}
}

// newSharedSweepManagers are managers of num nodes, each knowing known nodes,
// the sweep not started.
func newSharedSweepManagers(t *testing.T, num, known, partitions int, interval, ttl time.Duration) ([]*RedisPresenceManager, *atomic.Int64) {
	t.Helper()
	calls := &atomic.Int64{}
	prefix := "shared_sweep_" + uuid.NewString()
	pms := make([]*RedisPresenceManager, num)
	for i := range pms {
		node, err := New(Config{LogLevel: LogLevelNone})
		require.NoError(t, err)
		knowNodes(node, known)
		s, err := NewRedisShard(node, RedisShardConfig{ClusterAddresses: []string{"127.0.0.1:7001", "127.0.0.1:7002", "127.0.0.1:7003"}, IOTimeout: 10 * time.Second})
		require.NoError(t, err)
		s.client = callCounter{s.client, "ZRANGE", calls}
		pm, err := NewRedisPresenceManager(node, RedisPresenceManagerConfig{
			Prefix: prefix, Shards: []*RedisShard{s}, PresenceTTL: ttl, NumShardedPubSubPartitions: partitions, LeaveOnExpire: true, sweepInterval: interval,
		})
		require.NoError(t, err)
		addCleanup(t, func() {
			_ = pm.Close(context.Background())
			s.Close()
		})
		pms[i] = pm
	}
	return pms, calls
}

func startSweepNotHeld(pms []*RedisPresenceManager) {
	for _, pm := range pms {
		pm.startSweep()
		pm.sweepHold[pm.shards[0]].Store(0)
	}
}

// The reads of the sweep index do not grow with nodes: 8 nodes together read a
// partition about sharedReadsPerInterval times an interval, not 8 times.
func TestRedisPresenceSweepReadsDoNotGrowWithNodes(t *testing.T) {
	const partitions, intervals, nodes = 64, 4, 8
	pms, reads := newSharedSweepManagers(t, nodes, nodes, partitions, time.Second, time.Minute)
	pm, s := pms[0], pms[0].shards[0]
	// Live channels: in every partition some are due in each interval.
	ctx, now := context.Background(), time.Now().Unix()
	for i := range partitions * 60 {
		ch := "ch" + strconv.Itoa(i)
		_, err := pm.AddPresence(ctx, ch, &ClientInfo{ClientID: "c1"}, AddPresenceOptions{EmitJoin: true})
		require.NoError(t, err)
		due := s.client.B().Zadd().Key(pm.sweepIndexKey(s, ch)).ScoreMember().ScoreMember(float64(now+int64(i/partitions)%20), ch).Build()
		require.NoError(t, s.client.Do(ctx, due).Error())
	}
	reads.Store(0)
	startSweepNotHeld(pms)
	<-time.After(intervals * time.Second)
	perInterval := float64(reads.Load()) / intervals
	t.Logf("%.0f reads per interval of %d partitions, %d nodes", perInterval, partitions, nodes)
	require.Greater(t, perInterval, 0.5*partitions, "partitions not read")
	// And one read more after each sweep, until nothing is due.
	require.Less(t, perInterval, 2.0*sharedReadsPerInterval*partitions)
}

// Expired entries are swept while most of the nodes known do not sweep (just
// gone, or without such manager), before their keys expire.
func TestRedisPresenceSweepOtherNodesDoNotSweep(t *testing.T) {
	pms, _ := newSharedSweepManagers(t, 2, 10, 16, 100*time.Millisecond, time.Second)
	pm, s := pms[0], pms[0].shards[0]
	ctx := context.Background()
	var keys []string
	for i := range 100 {
		ch := "ch" + strconv.Itoa(i)
		_, err := pm.AddPresence(ctx, ch, &ClientInfo{ClientID: "c1"}, AddPresenceOptions{EmitJoin: true})
		require.NoError(t, err)
		keys = append(keys, string(pm.presenceHashKey(s, ch)))
	}
	startSweepNotHeld(pms)
	require.Eventually(t, func() bool {
		keys = slices.DeleteFunc(keys, func(key string) bool {
			n, err := s.client.Do(ctx, s.client.B().Exists().Key(key).Build()).AsInt64()
			return err == nil && n == 0
		})
		return len(keys) == 0
	}, time.Duration(pm.sweepKeyExpireSeconds()-3)*time.Second, 50*time.Millisecond)
}

// The sweep's default interval follows a short TTL, and the keys outlive the
// last entry by many intervals.
func TestRedisPresenceSweepIntervalAndKeyExpire(t *testing.T) {
	for _, tt := range []struct {
		ttl, interval time.Duration
		wantInterval  time.Duration
		wantKeyExpire int
	}{
		{60 * time.Second, 0, 10 * time.Second, 160},
		{10 * time.Minute, 0, 10 * time.Second, 1200},
		{30 * time.Second, 0, 5 * time.Second, 80},
		{3 * time.Second, 0, time.Second, 13},
		{60 * time.Second, time.Second, time.Second, 120},
	} {
		pm := &RedisPresenceManager{config: RedisPresenceManagerConfig{PresenceTTL: tt.ttl, sweepInterval: tt.interval}}
		require.Equal(t, tt.wantInterval, pm.sweepInterval(), "%v", tt)
		require.Equal(t, tt.wantKeyExpire, pm.sweepKeyExpireSeconds(), "%v", tt)
	}
}

// A channel whose clients are all refreshed is never due for the sweep; it
// stays due by the entry of a client which is not refreshed, whose leave comes.
func TestRedisPresenceRefreshMovesSweepIndex(t *testing.T) {
	t.Parallel()
	for _, c := range redisSweepCases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			start := time.Now().Unix()
			clock.Store(start)
			h := &recordingPresenceHandler{}
			pm := newRedisSweepManager(t, c, getUniquePrefix(), h, time.Hour, &clock) // PresenceTTL is 10s.
			const ch = "room"
			ctx := context.Background()
			add := func(id string, at int64, emit bool) {
				t.Helper()
				clock.Store(start + at)
				_, err := pm.AddPresence(ctx, ch, &ClientInfo{ClientID: id, UserID: "user_" + id}, AddPresenceOptions{EmitJoin: emit})
				require.NoError(t, err)
			}
			due := func() int64 {
				t.Helper()
				score, ok := sweepIndexScore(t, pm, ch)
				require.True(t, ok)
				return int64(score) - start
			}
			require.NoError(t, pm.Subscribe(ch))
			add("a", 0, true)
			add("b", 2, true)
			require.EqualValues(t, 10, due())
			// Refreshed in time: never due, and never later than the earliest expiry.
			expiry := map[string]int64{"a": 10, "b": 12}
			for at := int64(4); at < 60; at += 4 {
				for _, id := range []string{"a", "b"} {
					add(id, at, true)
					expiry[id] = at + 10
					require.LessOrEqual(t, due(), min(expiry["a"], expiry["b"]))
				}
				require.Greater(t, due(), at)
			}
			// b is gone (its node crashed), a is refreshed: due when b expires.
			for at := int64(60); at < 72; at += 4 {
				add("a", at, true)
				require.LessOrEqual(t, due(), expiry["b"])
			}
			clock.Store(start + 72)
			n, err := pm.sweepChannel(ctx, pm.getShard(ch), ch, clock.Load())
			require.NoError(t, err)
			require.EqualValues(t, 1, n)
			requireEvents(t, h, "join:room:a", "join:room:b", "leave:room:b")
			require.Greater(t, due(), int64(72))
		})
	}
}

// What only the sweep removes stays while refreshes keep the sweep away.
func TestRedisPresenceRefreshRenewsSweepKeys(t *testing.T) {
	t.Parallel()
	cases := append(slices.Clone(redisSweepCases), redisJoinLeaveCase{name: "ordered", ordered: allOrdered})
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			clock.Store(time.Now().Unix())
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"
			ctx, s := context.Background(), pm.getShard(ch)
			info := &ClientInfo{ClientID: "a", UserID: "u"}
			_, err := pm.AddPresence(ctx, ch, info, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			keys := []string{pm.sweepIndexKey(s, ch), string(pm.markKey(s, ch))}
			if c.ordered != nil {
				keys = append(keys, string(pm.orderKey(s, ch)))
			}
			for _, key := range keys {
				require.NoError(t, s.client.Do(ctx, s.client.B().Expire().Key(key).Seconds(100).Build()).Error())
			}
			clock.Add(int64(sweepOnlyExpireSeconds(pm.sweepKeyExpireSeconds()))/2 + 1) // Renewed once per half of the expiry.
			_, err = pm.AddPresence(ctx, ch, info, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			for _, key := range keys {
				ttl, err := s.client.Do(ctx, s.client.B().Ttl().Key(key).Build()).AsInt64()
				require.NoError(t, err)
				require.Greater(t, ttl, int64(100), key)
			}
		})
	}
}

// The last client leaving takes the channel off the sweep index: no sweep of
// it a TTL later.
func TestRedisPresenceRemoveLastDropsSweepIndex(t *testing.T) {
	t.Parallel()
	for _, c := range redisSweepCases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, nil)
			const ch = "room"
			ctx := context.Background()
			a, b := &ClientInfo{ClientID: "a", UserID: "u"}, &ClientInfo{ClientID: "b", UserID: "u"}
			for _, info := range []*ClientInfo{a, b} {
				_, err := pm.AddPresence(ctx, ch, info, AddPresenceOptions{EmitJoin: true})
				require.NoError(t, err)
			}
			for _, tt := range []struct {
				info    *ClientInfo
				indexed bool
			}{{a, true}, {b, false}} {
				_, err := pm.RemovePresence(ctx, ch, tt.info, RemovePresenceOptions{EmitLeave: true})
				require.NoError(t, err)
				_, ok := sweepIndexScore(t, pm, ch)
				require.Equal(t, tt.indexed, ok)
			}
			// Indexed again with the next client.
			_, err := pm.AddPresence(ctx, ch, a, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			_, ok := sweepIndexScore(t, pm, ch)
			require.True(t, ok)
		})
	}
}

// While the entry of a client which is gone keeps the channel due, refreshes
// of the others write nothing to the index.
func TestRedisPresenceRefreshWithoutGainKeepsSweepIndex(t *testing.T) {
	t.Parallel()
	for _, c := range redisSweepCases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			start := time.Now().Unix()
			clock.Store(start)
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock) // PresenceTTL is 10s.
			const ch = "room"
			ctx, s := context.Background(), pm.getShard(ch)
			for _, id := range []string{"gone", "a"} {
				_, err := pm.AddPresence(ctx, ch, &ClientInfo{ClientID: id, UserID: id}, AddPresenceOptions{EmitJoin: true})
				require.NoError(t, err)
			}
			index := pm.sweepIndexKey(s, ch)
			require.NoError(t, s.client.Do(ctx, s.client.B().Expire().Key(index).Seconds(100).Build()).Error())
			clock.Add(8)
			_, err := pm.AddPresence(ctx, ch, &ClientInfo{ClientID: "a", UserID: "a"}, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			score, ok := sweepIndexScore(t, pm, ch)
			require.True(t, ok)
			require.Equal(t, float64(start+10), score)
			ttl, err := s.client.Do(ctx, s.client.B().Ttl().Key(index).Build()).AsInt64()
			require.NoError(t, err)
			require.LessOrEqual(t, ttl, int64(100)) // A write renews it.
		})
	}
}

// A channel with more expired entries than a sweep call removes (the node of
// many of its clients crashed) is swept to the end in one round of the loop, not
// a batch per interval.
func TestRedisPresenceSweepIndexTakesWholeChannel(t *testing.T) {
	t.Parallel()
	for _, c := range redisSweepCases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			clock.Store(time.Now().Unix())
			h := &recordingPresenceHandler{}
			pm := newRedisSweepManager(t, c, getUniquePrefix(), h, time.Hour, &clock)
			pm.config.sweepEntryBatch = 3
			const ch, n = "room", 10
			ctx, s := context.Background(), pm.getShard(ch)
			require.NoError(t, pm.Subscribe(ch))
			for i := range n {
				id := strconv.Itoa(i)
				_, err := pm.AddPresence(ctx, ch, &ClientInfo{ClientID: id, UserID: id}, AddPresenceOptions{EmitJoin: true})
				require.NoError(t, err)
			}
			clock.Add(11)
			pm.sweepIndex(s, pm.sweepIndexKey(s, ch), time.Second)
			_, ok := sweepIndexScore(t, pm, ch)
			require.False(t, ok)
			require.Eventually(t, func() bool { return len(h.get()) == 2*n }, 5*time.Second, 10*time.Millisecond)
		})
	}
}

// Without LeaveOnExpire a refresh publishes no join, also when a read deleted
// the client's expired entry (its updates failed for longer than the TTL):
// nothing published a leave. With it the sweep did, or will.
func TestRedisPresenceRefreshJoin(t *testing.T) {
	t.Parallel()
	for _, c := range redisJoinLeaveCases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			h := &recordingPresenceHandler{}
			pm := newRedisJoinLeaveManager(t, c, getUniquePrefix(), h)
			const ch = "room"
			ctx, s := context.Background(), pm.getShard(ch)
			info := &ClientInfo{ClientID: "a", UserID: "u"}
			require.NoError(t, pm.Subscribe(ch))
			res, err := pm.AddPresence(ctx, ch, info, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			require.True(t, res.Joined)
			for _, key := range []channelID{pm.presenceHashKey(s, ch), pm.presenceSetKey(s, ch)} {
				require.NoError(t, s.client.Do(ctx, s.client.B().Del().Key(string(key)).Build()).Error())
			}
			res, err = pm.AddPresence(ctx, ch, info, AddPresenceOptions{EmitJoin: true, Refresh: true})
			require.NoError(t, err)
			require.Equal(t, c.leaveOnExpire(), res.Joined)
			// The entry is back, and its removal publishes the leave.
			p, err := presenceAll(pm, ch)
			require.NoError(t, err)
			require.Contains(t, p, "a")
			left, err := pm.RemovePresence(ctx, ch, info, RemovePresenceOptions{EmitLeave: true})
			require.NoError(t, err)
			require.True(t, left.Left)
			want := []string{"join:room:a", "leave:room:a"}
			if c.leaveOnExpire() {
				want = []string{"join:room:a", "join:room:a", "leave:room:a"}
			}
			requireEvents(t, h, want...)
		})
	}
}

// Without LeaveOnExpire presence leaves nothing in Redis but the presence keys,
// which expire with their last entry.
func TestRedisPresenceNoExpireLeaveKeys(t *testing.T) {
	t.Parallel()
	c := redisJoinLeaveCase{noExpireLeave: true, mapping: true}
	prefix := getUniquePrefix()
	pm := newRedisJoinLeaveManager(t, c, prefix, &recordingPresenceHandler{})
	ctx, s := context.Background(), pm.shards[0]
	for range 2 {
		_, err := pm.AddPresence(ctx, "room", &ClientInfo{ClientID: "a", UserID: "u"}, AddPresenceOptions{EmitJoin: true})
		require.NoError(t, err)
	}
	keys, err := s.client.Do(ctx, s.client.B().Keys().Pattern(prefix+"*").Build()).AsStrSlice()
	require.NoError(t, err)
	require.Len(t, keys, 4)
	for _, key := range keys {
		ttl, err := s.client.Do(ctx, s.client.B().Ttl().Key(key).Build()).AsInt64()
		require.NoError(t, err)
		require.LessOrEqual(t, ttl, int64(pm.config.PresenceTTL.Seconds()), key)
		require.Positive(t, ttl, key)
	}
}
