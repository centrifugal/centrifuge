//go:build integration

package centrifuge

import (
	"context"
	"fmt"
	"math/rand"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/centrifugal/centrifuge/internal/redispartition"
	"github.com/centrifugal/protocol"
	"github.com/google/uuid"
	"github.com/redis/rueidis"
	"github.com/stretchr/testify/require"
)

func getUniquePrefix() string {
	return "centrifuge-test-" + randString(3) + "-" + strconv.FormatInt(time.Now().UnixNano(), 10)
}

func newTestRedisBroker(tb testing.TB, n *Node, useStreams bool, useCluster bool, port int) *RedisBroker {
	if useCluster {
		return NewTestRedisBrokerCluster(tb, n, getUniquePrefix(), useStreams, port)
	}
	return NewTestRedisBroker(tb, n, getUniquePrefix(), useStreams, port)
}

func testNode(tb testing.TB) *Node {
	node, err := New(Config{
		LogLevel:   LogLevelDebug,
		LogHandler: func(entry LogEntry) {},
	})
	require.NoError(tb, err)
	return node
}

func benchNode(tb testing.TB) *Node {
	node, err := New(Config{
		LogLevel:   LogLevelError,
		LogHandler: func(entry LogEntry) {},
	})
	require.NoError(tb, err)
	return node
}

func testSingleRedisConf(port int) RedisShardConfig {
	if port == 0 {
		port = 6379
	}
	return RedisShardConfig{
		Address:        "127.0.0.1:" + strconv.Itoa(port),
		IOTimeout:      10 * time.Second,
		ConnectTimeout: 10 * time.Second,
		AuthCredentialsFn: func(_ RedisAuthCredentialsContext) (RedisAuthCredentials, error) {
			return RedisAuthCredentials{}, nil
		},
	}
}

func NewTestRedisBroker(tb testing.TB, n *Node, prefix string, useStreams bool, port int) *RedisBroker {
	tb.Helper()
	redisConf := testSingleRedisConf(port)
	s, err := NewRedisShard(n, redisConf)
	require.NoError(tb, err)
	require.Equal(tb, s.Mode(), RedisShardModeStandalone)
	e, err := NewRedisBroker(n, RedisBrokerConfig{
		Prefix:   prefix,
		UseLists: !useStreams,
		Shards:   []*RedisShard{s},
	})
	require.NoError(tb, err)
	n.SetBroker(e)
	err = n.Run()
	require.NoError(tb, err)
	return e
}

func NewTestRedisBrokerCluster(tb testing.TB, n *Node, prefix string, useStreams bool, port int) *RedisBroker {
	tb.Helper()

	numClusterNodes := 3
	numClusterNodesStr := os.Getenv("CENTRIFUGE_REDIS_CLUSTER_BENCHMARKS_NUM_NODES")
	if numClusterNodesStr != "" {
		num, err := strconv.Atoi(numClusterNodesStr)
		require.NoError(tb, err)
		numClusterNodes = num
	}

	var clusterAddresses []string

	for i := 0; i < numClusterNodes; i++ {
		clusterAddresses = append(clusterAddresses, net.JoinHostPort("127.0.0.1", strconv.Itoa(port+i)))
	}

	redisConf := RedisShardConfig{
		ClusterAddresses: clusterAddresses,
		IOTimeout:        10 * time.Second,
	}
	s, err := NewRedisShard(n, redisConf)
	require.NoError(tb, err)
	require.Equal(tb, s.Mode(), RedisShardModeCluster)
	brokerConfig := RedisBrokerConfig{
		Prefix:   prefix,
		UseLists: !useStreams,
		Shards:   []*RedisShard{s},
	}

	numClusterShardsStr := os.Getenv("CENTRIFUGE_REDIS_CLUSTER_BENCHMARKS_NUM_SHARDS")
	if numClusterShardsStr != "" {
		num, err := strconv.Atoi(numClusterShardsStr)
		require.NoError(tb, err)
		brokerConfig.NumShardedPubSubPartitions = num
	}

	e, err := NewRedisBroker(n, brokerConfig)
	if err != nil {
		tb.Fatal(err)
	}
	n.SetBroker(e)
	err = n.Run()
	require.NoError(tb, err)
	return e
}

// skipIfNoShardedPubSub probes the shard for SPUBLISH support and skips the
// current test if the Redis cluster doesn't support sharded PUB/SUB
// (Redis < 7). Caller should hold a *RedisShard whose client is connected.
func skipIfNoShardedPubSub(tb testing.TB, s *RedisShard, prefix string) {
	tb.Helper()
	res := s.client.Do(context.Background(), s.client.B().Spublish().Channel(prefix+"._").Message("").Build())
	if err := res.Error(); err != nil && strings.Contains(err.Error(), "unknown command") {
		tb.Skipf("sharded PUB/SUB not supported by this Redis version: %v", err)
	}
}

func NewTestRedisBrokerSentinel(tb testing.TB) *RedisBroker {
	tb.Helper()
	n, _ := New(Config{})
	redisConf := RedisShardConfig{
		SentinelAddresses:  []string{"127.0.0.1:26379"},
		SentinelMasterName: "mymaster",
		IOTimeout:          10 * time.Second,
		ConnectTimeout:     10 * time.Second,
	}
	s, err := NewRedisShard(n, redisConf)
	require.NoError(tb, err)
	require.Equal(tb, s.Mode(), RedisShardModeSentinel)
	e, err := NewRedisBroker(n, RedisBrokerConfig{
		Shards: []*RedisShard{s},
	})
	if err != nil {
		tb.Fatal(err)
	}
	n.SetBroker(e)
	err = n.Run()
	require.NoError(tb, err)
	return e
}

func stopRedisBroker(b *RedisBroker) {
	_ = b.Close(context.Background())
	for _, s := range b.shards {
		s.shard.Close()
	}
}

func TestRedisBroker_NoShards(t *testing.T) {
	t.Parallel()
	n, _ := New(Config{})
	_, err := NewRedisBroker(n, RedisBrokerConfig{})
	require.Error(t, err)
}

func TestRedisBrokerSentinel(t *testing.T) {
	t.Parallel()
	b := NewTestRedisBrokerSentinel(t)
	defer stopRedisBroker(b)
	_, _, err := b.History(context.Background(), "test", HistoryOptions{
		Filter: HistoryFilter{
			Limit: -1,
		},
	})
	require.NoError(t, err)
}

type historyRedisTest struct {
	Name       string
	UseStreams bool
	UseCluster bool
	Port       int
}

var historyRedisTests = []historyRedisTest{
	{"rd_single_list", false, false, 6379},
	{"vk_single_list", false, false, 16379},
	{"rd_single_strm", true, false, 6379},
	{"vk_single_strm", true, false, 16379},
	{"df_single_list", false, false, 36379},
	{"df_single_strm", true, false, 36379},
	{"rd_cluster_list", false, true, 7001},
	{"rd_cluster_strm", true, true, 7001},
	{"vk_cluster_strm", true, true, 17000},
}

type noHistoryRedisTest struct {
	Name       string
	UseCluster bool
	Port       int
}

var noHistoryRedisTests = []noHistoryRedisTest{
	{"rd_single", false, 6379},
	//{"df_single", false, 36379},
	//{"vk_single", false, 16379},
	//{"rd_cluster", false, 0},
}

var historyBenchRedisTests = func() (tests []historyRedisTest) {
	for _, t := range historyRedisTests {
		if os.Getenv("CENTRIFUGE_REDIS_CLUSTER_BENCHMARKS") == "" && t.UseCluster {
			continue
		}
		tests = append(tests, t)
	}
	return
}()

var noHistoryBenchRedisTests = func() (tests []noHistoryRedisTest) {
	for _, t := range noHistoryRedisTests {
		if os.Getenv("CENTRIFUGE_REDIS_CLUSTER_BENCHMARKS") == "" && t.UseCluster {
			continue
		}
		tests = append(tests, t)
	}
	return
}()

func excludeNoHistoryClusterTests(tests []noHistoryRedisTest) []noHistoryRedisTest {
	var res []noHistoryRedisTest
	for _, t := range tests {
		if t.UseCluster {
			continue
		}
		res = append(res, t)
	}
	return res
}

func TestRedisBroker(t *testing.T) {
	t.Parallel()
	for _, tt := range historyRedisTests {
		t.Run(tt.Name, func(t *testing.T) {
			node := testNode(t)

			b := newTestRedisBroker(t, node, tt.UseStreams, tt.UseCluster, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisBroker(b)

			_, err := b.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{})
			require.NoError(t, err)
			_, err = b.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{})
			require.NoError(t, err)
			require.NoError(t, b.Subscribe("channel"))
			require.NoError(t, b.Unsubscribe("channel"))

			rawData := []byte("{}")

			// test adding history
			_, err = b.Publish(context.Background(), "channel", rawData, PublishOptions{HistorySize: 4, HistoryTTL: time.Second})
			require.NoError(t, err)
			pubs, _, err := b.History(context.Background(), "channel", HistoryOptions{
				Filter: HistoryFilter{
					Limit: -1,
				},
			})
			require.NoError(t, err)
			require.Equal(t, 1, len(pubs))
			require.Equal(t, pubs[0].Data, []byte("{}"))

			// test history limit
			_, err = b.Publish(context.Background(), "channel", rawData, PublishOptions{HistorySize: 4, HistoryTTL: time.Second})
			require.NoError(t, err)
			_, err = b.Publish(context.Background(), "channel", rawData, PublishOptions{HistorySize: 4, HistoryTTL: time.Second})
			require.NoError(t, err)
			_, err = b.Publish(context.Background(), "channel", rawData, PublishOptions{HistorySize: 4, HistoryTTL: time.Second})
			require.NoError(t, err)
			pubs, _, err = b.History(context.Background(), "channel", HistoryOptions{
				Filter: HistoryFilter{
					Limit: 2,
				},
			})
			require.NoError(t, err)
			require.Equal(t, 2, len(pubs))

			// test history limit greater than history size
			_, err = b.Publish(context.Background(), "channel", rawData, PublishOptions{HistorySize: 1, HistoryTTL: time.Second})
			require.NoError(t, err)
			_, err = b.Publish(context.Background(), "channel", rawData, PublishOptions{HistorySize: 1, HistoryTTL: time.Second})
			require.NoError(t, err)
			_, err = b.Publish(context.Background(), "channel", rawData, PublishOptions{HistorySize: 1, HistoryTTL: time.Second})
			require.NoError(t, err)

			// ask all history.
			pubs, _, err = b.History(context.Background(), "channel", HistoryOptions{
				Filter: HistoryFilter{
					Limit: -1,
				},
			})
			require.NoError(t, err)
			require.Equal(t, 1, len(pubs))

			// ask more history than history_size.
			pubs, _, err = b.History(context.Background(), "channel", HistoryOptions{
				Filter: HistoryFilter{
					Limit: 2,
				},
			})
			require.NoError(t, err)
			require.Equal(t, 1, len(pubs))

			// test publishing control message.
			err = b.PublishControl([]byte(""), "", "")
			require.NoError(t, nil, err)

			// test publishing control message.
			err = b.PublishControl([]byte(""), "test", "")
			require.NoError(t, nil, err)

			// TODO: test resubscribe upon broker temporary unavailability.
			logResubscribed(b.node, 3, time.Second, map[string]any{"test": "case"})
		})
	}
}

func TestRedisBrokerPublishNoPubSub(t *testing.T) {
	t.Parallel()
	node := testNode(t)
	defer func() { _ = node.Shutdown(context.Background()) }()

	redisConf := testSingleRedisConf(6379)
	s, err := NewRedisShard(node, redisConf)
	require.NoError(t, err)
	b, err := NewRedisBroker(node, RedisBrokerConfig{
		Prefix:     uuid.NewString(),
		Shards:     []*RedisShard{s},
		SkipPubSub: true,
	})
	require.NoError(t, err)
	closeReplaced(node.broker)
	node.SetBroker(b)
	err = node.Run()
	require.NoError(t, err)
	res, err := b.Publish(context.Background(), "channel", []byte(`{}`), PublishOptions{
		HistorySize: 4,
		HistoryTTL:  time.Second,
	})
	require.NoError(t, err)
	require.True(t, res.StreamPosition.Offset > 0)

	// An idempotent publication without history has nothing to publish to,
	// which must not be reported as a failure - neither the first time nor
	// when the result is found remembered.
	for i := 0; i < 2; i++ {
		res, err = b.Publish(context.Background(), "channel", []byte(`{}`), PublishOptions{IdempotencyKey: "key"})
		require.NoError(t, err, "attempt %d", i)
		require.Equal(t, i == 1, res.Suppressed, "attempt %d", i)
	}
}

func TestRedisBrokerPublishIdempotent(t *testing.T) {
	t.Parallel()
	for _, tt := range historyRedisTests {
		t.Run(tt.Name, func(t *testing.T) {
			node := testNode(t)

			b := newTestRedisBroker(t, node, tt.UseStreams, tt.UseCluster, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisBroker(b)

			res, err := b.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{
				IdempotencyKey: "publish_no_history",
			})
			require.NoError(t, err)
			require.Equal(t, PublishResult{}, res)

			res, err = b.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{
				IdempotencyKey: "publish_no_history",
			})
			require.NoError(t, err)
			require.Equal(t, PublishResult{Suppressed: true, SuppressReason: SuppressReasonIdempotency}, res,
				"a repeated publication without history is not reported as suppressed")

			// The key is remembered for a publication with history too.
			res, err = b.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{
				HistorySize:    4,
				HistoryTTL:     time.Second,
				IdempotencyKey: "publish_no_history",
			})
			require.NoError(t, err)
			require.Equal(t, PublishResult{Suppressed: true, SuppressReason: SuppressReasonIdempotency}, res)

			rawData := []byte("{}")

			// test adding history
			res1, err := b.Publish(context.Background(), "channel", rawData, PublishOptions{
				HistorySize:    4,
				HistoryTTL:     time.Second,
				IdempotencyKey: "publish_with_history",
			})
			require.NoError(t, err)
			pubs, _, err := b.History(context.Background(), "channel", HistoryOptions{
				Filter: HistoryFilter{
					Limit: -1,
				},
			})
			require.NoError(t, err)
			require.Equal(t, 1, len(pubs))

			// test publish with  history and same idempotency key.
			res2, err := b.Publish(context.Background(), "channel", rawData, PublishOptions{
				HistorySize:    4,
				HistoryTTL:     time.Second,
				IdempotencyKey: "publish_with_history",
			})
			require.NoError(t, err)
			pubs, _, err = b.History(context.Background(), "channel", HistoryOptions{
				Filter: HistoryFilter{
					Limit: -1,
				},
			})
			require.NoError(t, err)
			require.Equal(t, 1, len(pubs))

			require.Equal(t, res1.StreamPosition, res2.StreamPosition)
			require.True(t, res2.Suppressed)
			require.Equal(t, SuppressReasonIdempotency, res2.SuppressReason)

			// Repeated without history, it still returns the remembered position.
			res3, err := b.Publish(context.Background(), "channel", rawData, PublishOptions{
				IdempotencyKey: "publish_with_history",
			})
			require.NoError(t, err)
			require.NotZero(t, res3.StreamPosition)
			require.Equal(t, res2, res3)
		})
	}
}

func TestRedisBrokerPublishSkipOldVersion(t *testing.T) {
	t.Parallel()
	for _, tt := range historyRedisTests {
		t.Run(tt.Name, func(t *testing.T) {
			if !tt.UseStreams {
				// Does not work with lists.
				t.Skip("Skip test for Redis lists - not implemented")
			}

			node := testNode(t)

			b := newTestRedisBroker(t, node, tt.UseStreams, tt.UseCluster, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisBroker(b)

			channel := uuid.New().String()

			_, err := b.Publish(context.Background(), channel, testPublicationData(), PublishOptions{
				HistorySize: 2,
				HistoryTTL:  5 * time.Second,
				Version:     1,
			})
			require.NoError(t, err)
			_, err = b.Publish(context.Background(), channel, testPublicationData(), PublishOptions{
				HistorySize: 2,
				HistoryTTL:  5 * time.Second,
				Version:     1,
			})
			require.NoError(t, err)
			pubs, _, err := b.History(context.Background(), channel, HistoryOptions{
				Filter: HistoryFilter{
					Limit: -1,
				},
			})
			require.NoError(t, err)
			require.Equal(t, 1, len(pubs))

			channel2 := uuid.NewString()
			// Test publish with history and with version and version epoch.
			_, err = b.Publish(context.Background(), channel2, testPublicationData(), PublishOptions{
				HistorySize:  2,
				HistoryTTL:   5 * time.Second,
				Version:      1,
				VersionEpoch: "xyz",
			})
			require.NoError(t, err)
			// Publish with same version and epoch.
			_, err = b.Publish(context.Background(), channel2, testPublicationData(), PublishOptions{
				HistorySize:  2,
				HistoryTTL:   5 * time.Second,
				Version:      1,
				VersionEpoch: "xyz",
			})
			require.NoError(t, err)
			pubs, _, err = b.History(context.Background(), channel2, HistoryOptions{
				Filter: HistoryFilter{
					Limit: -1,
				},
			})
			require.NoError(t, err)
			require.Equal(t, 1, len(pubs))
			// Publish with same version and different epoch.
			_, err = b.Publish(context.Background(), channel2, testPublicationData(), PublishOptions{
				HistorySize:  2,
				HistoryTTL:   time.Second,
				Version:      1,
				VersionEpoch: "aaa",
			})
			require.NoError(t, err)
			pubs, _, err = b.History(context.Background(), channel2, HistoryOptions{
				Filter: HistoryFilter{
					Limit: -1,
				},
			})
			require.NoError(t, err)
			require.Equal(t, 2, len(pubs))
		})
	}
}

func TestRedisCurrentPosition(t *testing.T) {
	t.Parallel()
	for _, tt := range historyRedisTests {
		t.Run(tt.Name, func(t *testing.T) {
			node := testNode(t)
			b := newTestRedisBroker(t, node, tt.UseStreams, tt.UseCluster, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisBroker(b)

			channel := "test-current-position"

			_, streamTop, err := b.History(context.Background(), channel, HistoryOptions{
				Filter: HistoryFilter{
					Limit: 0,
				},
			})
			require.NoError(t, err)
			require.Equal(t, uint64(0), streamTop.Offset)

			rawData := []byte("{}")
			_, err = b.Publish(context.Background(), channel, rawData, PublishOptions{HistorySize: 10, HistoryTTL: 2 * time.Second})
			require.NoError(t, err)

			_, streamTop, err = b.History(context.Background(), channel, HistoryOptions{
				Filter: HistoryFilter{
					Limit: 0,
				},
			})
			require.NoError(t, err)
			require.Equal(t, uint64(1), streamTop.Offset)
		})
	}
}

func TestRedisBrokerRecover(t *testing.T) {
	t.Parallel()
	for _, tt := range historyRedisTests {
		t.Run(tt.Name, func(t *testing.T) {
			node := testNode(t)
			b := newTestRedisBroker(t, node, tt.UseStreams, tt.UseCluster, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisBroker(b)

			rawData := []byte("{}")

			for i := 0; i < 5; i++ {
				_, err := b.Publish(context.Background(), "channel", rawData, PublishOptions{HistorySize: 10, HistoryTTL: 2 * time.Second})
				require.NoError(t, err)
			}

			_, streamTop, err := b.History(context.Background(), "channel", HistoryOptions{
				Filter: HistoryFilter{
					Limit: 0,
					Since: nil,
				},
			})
			require.NoError(t, err)

			pubs, _, err := b.History(context.Background(), "channel", HistoryOptions{
				Filter: HistoryFilter{
					Limit: -1,
					Since: &StreamPosition{Offset: 2, Epoch: streamTop.Epoch},
				},
			})
			require.NoError(t, err)
			require.Equal(t, 3, len(pubs))
			require.Equal(t, uint64(3), pubs[0].Offset)
			require.Equal(t, uint64(4), pubs[1].Offset)
			require.Equal(t, uint64(5), pubs[2].Offset)

			for i := 0; i < 10; i++ {
				_, err := b.Publish(context.Background(), "channel", rawData, PublishOptions{HistorySize: 10, HistoryTTL: 2 * time.Second})
				require.NoError(t, err)
			}

			pubs, _, err = b.History(context.Background(), "channel", HistoryOptions{
				Filter: HistoryFilter{
					Limit: -1,
					Since: &StreamPosition{Offset: 0, Epoch: streamTop.Epoch},
				},
			})
			require.NoError(t, err)
			require.Equal(t, 10, len(pubs))

			pubs, _, err = b.History(context.Background(), "channel", HistoryOptions{
				Filter: HistoryFilter{
					Limit: -1,
					Since: &StreamPosition{Offset: 100, Epoch: streamTop.Epoch},
				},
			})
			require.NoError(t, err)
			require.Equal(t, 0, len(pubs))

			require.NoError(t, b.RemoveHistory(context.Background(), "channel"))
			pubs, _, err = b.History(context.Background(), "channel", HistoryOptions{
				Filter: HistoryFilter{
					Limit: -1,
					Since: &StreamPosition{Offset: 2, Epoch: streamTop.Epoch},
				},
			})
			require.NoError(t, err)
			require.Equal(t, 0, len(pubs))
		})
	}
}

func pubSubChannels(t *testing.T, e *RedisBroker) ([]string, error) {
	t.Helper()
	client := e.shards[0].shard.client
	return client.Do(context.Background(), client.B().PubsubChannels().Pattern(e.messagePrefix+"*").Build()).AsStrSlice()
}

func TestRedisBrokerSubscribeUnsubscribe(t *testing.T) {
	t.Parallel()
	for _, tt := range noHistoryRedisTests {
		t.Run(tt.Name, func(t *testing.T) {
			// Custom prefix to not collide with other tests.
			node := testNode(t)
			b := NewTestRedisBroker(t, node, getUniquePrefix(), false, 0)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisBroker(b)

			if b.shards[0].shard.isCluster {
				t.Skip("Channels command is not supported when Redis Cluster is used")
			}

			require.NoError(t, b.Subscribe("1-test"))
			require.NoError(t, b.Subscribe("1-test"))
			channels, err := pubSubChannels(t, b)
			require.NoError(t, err)
			if len(channels) != 1 {
				// Redis PUBSUB CHANNELS command looks like eventual consistent, so sometimes
				// it returns wrong results, sleeping for a while helps in such situations.
				// See https://gist.github.com/FZambia/80a5241e06b4662f7fe89cfaf24072c3
				time.Sleep(2000 * time.Millisecond)
				channels, err := pubSubChannels(t, b)
				require.NoError(t, err)
				require.Equal(t, 1, len(channels), fmt.Sprintf("%#v", channels))
			}

			require.NoError(t, b.Unsubscribe("1-test"))
			channels, err = pubSubChannels(t, b)
			require.NoError(t, err)
			if len(channels) != 0 {
				time.Sleep(2000 * time.Millisecond)
				channels, _ := pubSubChannels(t, b)
				require.Equal(t, 0, len(channels), fmt.Sprintf("%#v", channels))
			}

			var wg sync.WaitGroup

			// The same channel in parallel.
			for i := 0; i < 100; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					require.NoError(t, b.Subscribe("2-test"))
					require.NoError(t, b.Unsubscribe("2-test"))
				}()
			}
			wg.Wait()
			channels, err = pubSubChannels(t, b)
			require.NoError(t, err)

			if len(channels) != 0 {
				time.Sleep(2000 * time.Millisecond)
				channels, _ := pubSubChannels(t, b)
				require.Equal(t, 0, len(channels), fmt.Sprintf("%#v", channels))
			}

			// Different channels in parallel.
			for i := 0; i < 100; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					require.NoError(t, b.Subscribe("3-test-"+strconv.Itoa(i)))
					require.NoError(t, b.Unsubscribe("3-test-"+strconv.Itoa(i)))
				}(i)
			}
			wg.Wait()
			channels, err = pubSubChannels(t, b)
			require.Equal(t, nil, err)
			if len(channels) != 0 {
				time.Sleep(2000 * time.Millisecond)
				channels, err := pubSubChannels(t, b)
				require.NoError(t, err)
				require.Equal(t, 0, len(channels), fmt.Sprintf("%#v", channels))
			}

			// The same channel sequential.
			for i := 0; i < 1000; i++ {
				require.NoError(t, b.Subscribe("4-test"))
				require.NoError(t, b.Unsubscribe("4-test"))
			}
			channels, err = pubSubChannels(t, b)
			require.NoError(t, err)
			if len(channels) != 0 {
				time.Sleep(2000 * time.Millisecond)
				channels, _ := pubSubChannels(t, b)
				require.Equal(t, 0, len(channels), fmt.Sprintf("%#v", channels))
			}

			// Different channels sequential.
			for j := 0; j < 10; j++ {
				for i := 0; i < 100; i++ {
					require.NoError(t, b.Subscribe("5-test-"+strconv.Itoa(i)))
					require.NoError(t, b.Unsubscribe("5-test-"+strconv.Itoa(i)))
				}
				channels, err = pubSubChannels(t, b)
				require.NoError(t, err)
				if len(channels) != 0 {
					time.Sleep(2000 * time.Millisecond)
					channels, err := pubSubChannels(t, b)
					require.NoError(t, err)
					require.Equal(t, 0, len(channels), fmt.Sprintf("%#v", channels))
				}
			}

			// Different channels subscribe only in parallel.
			for i := 0; i < 100; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					require.NoError(t, b.Subscribe("6-test-"+strconv.Itoa(i)))
				}(i)
			}
			wg.Wait()
			channels, err = pubSubChannels(t, b)
			require.NoError(t, err)
			if len(channels) != 100 {
				time.Sleep(2000 * time.Millisecond)
				channels, err := pubSubChannels(t, b)
				require.NoError(t, err)
				require.Equal(t, 100, len(channels), fmt.Sprintf("%#v", channels))
			}

			// Different channels unsubscribe only in parallel.
			for i := 0; i < 100; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					require.NoError(t, b.Unsubscribe("6-test-"+strconv.Itoa(i)))
				}(i)
			}
			wg.Wait()
			channels, err = pubSubChannels(t, b)
			require.NoError(t, err)
			if len(channels) != 0 {
				time.Sleep(2000 * time.Millisecond)
				channels, _ := pubSubChannels(t, b)
				require.Equal(t, 0, len(channels), fmt.Sprintf("%#v", channels))
			}

			for i := 0; i < 100; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					require.NoError(t, b.Unsubscribe("7-test-"+strconv.Itoa(i)))
					require.NoError(t, b.Unsubscribe("8-test-"+strconv.Itoa(i)))
					require.NoError(t, b.Subscribe("8-test-"+strconv.Itoa(i)))
					require.NoError(t, b.Unsubscribe("9-test-"+strconv.Itoa(i)))
					require.NoError(t, b.Subscribe("7-test-"+strconv.Itoa(i)))
					require.NoError(t, b.Unsubscribe("8-test-"+strconv.Itoa(i)))
					require.NoError(t, b.Subscribe("9-test-"+strconv.Itoa(i)))
					require.NoError(t, b.Unsubscribe("9-test-"+strconv.Itoa(i)))
					require.NoError(t, b.Unsubscribe("7-test-"+strconv.Itoa(i)))
				}(i)
			}
			wg.Wait()
			channels, err = pubSubChannels(t, b)
			require.NoError(t, err)
			if len(channels) != 0 {
				time.Sleep(2000 * time.Millisecond)
				channels, err := pubSubChannels(t, b)
				require.NoError(t, err)
				require.Equal(t, 0, len(channels), fmt.Sprintf("%#v", channels))
			}
		})
	}
}

var letterRunes = []rune("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ")

func randString(n int) string {
	random := rand.New(rand.NewSource(time.Now().UnixNano()))
	b := make([]rune, n)
	for i := range b {
		b[i] = letterRunes[random.Intn(len(letterRunes))]
	}
	return string(b)
}

// TestRedisConsistentIndex exists to test consistent hashing algorithm we use.
// As we use random in this test we carefully do requires here.
// At least it can protect us from stupid mistakes to certain degree.
// We just expect +-equal distribution and keeping most of chans on
// the same shard after resharding.
func TestRedisConsistentIndex(t *testing.T) {
	t.Parallel()
	numChans := 10000
	numShards := 10
	chans := make([]string, numChans)
	for i := 0; i < numChans; i++ {
		chans[i] = randString(rand.Intn(10) + 1)
	}
	chanToShard := make(map[string]int)
	chanToReshard := make(map[string]int)
	shardToChan := make(map[int][]string)

	for _, ch := range chans {
		shard := consistentIndex(ch, numShards)
		reshard := consistentIndex(ch, numShards+1)
		chanToShard[ch] = shard
		chanToReshard[ch] = reshard

		if _, ok := shardToChan[shard]; !ok {
			shardToChan[shard] = []string{}
		}
		shardChans := shardToChan[shard]
		shardChans = append(shardChans, ch)
		shardToChan[shard] = shardChans
	}

	for shard, shardChans := range shardToChan {
		shardFraction := float64(len(shardChans)) * 100 / float64(len(chans))
		fmt.Printf("Shard %d: %f%%\n", shard, shardFraction)
	}

	sameShards := 0

	// And test resharding.
	for ch, shard := range chanToShard {
		reshard := chanToReshard[ch]
		if shard == reshard {
			sameShards++
		}
	}
	sameFraction := float64(sameShards) * 100 / float64(len(chans))
	fmt.Printf("Same shards after resharding: %f%%\n", sameFraction)
	require.True(t, sameFraction > 0.7)
}

func TestRedisBrokerHandlePubSubMessage(t *testing.T) {
	t.Parallel()
	for _, tt := range excludeNoHistoryClusterTests(noHistoryRedisTests) {
		t.Run(tt.Name, func(t *testing.T) {
			node := testNode(t)
			b := NewTestRedisBroker(t, node, getUniquePrefix(), tt.UseCluster, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisBroker(b)
			isCluster := b.shards[0].shard.isCluster
			err := b.handleRedisClientMessage(isCluster, &testBrokerEventHandler{HandlePublicationFunc: func(ch string, pub *Publication, sp StreamPosition, delta bool, prevPub *Publication) error {
				require.Equal(t, "test", ch)
				require.Equal(t, uint64(16901), sp.Offset)
				require.Equal(t, "xyz", sp.Epoch)
				return nil
			}}, b.messageChannelID(b.shards[0].shard, "test"), []byte("__p1:16901:xyz__dsdsd"))
			require.Error(t, err)

			err = b.handleRedisClientMessage(isCluster, &testBrokerEventHandler{HandlePublicationFunc: func(ch string, pub *Publication, sp StreamPosition, delta bool, prevPub *Publication) error {
				return nil
			}}, b.messageChannelID(b.shards[0].shard, "test"), []byte("__p1:16901"))
			require.Error(t, err)

			pub := &protocol.Publication{
				Data: []byte("{}"),
			}
			data, err := pub.MarshalCF()
			require.NoError(t, err)
			var publicationHandlerCalled bool
			err = b.handleRedisClientMessage(isCluster, &testBrokerEventHandler{HandlePublicationFunc: func(ch string, pub *Publication, sp StreamPosition, delta bool, prevPub *Publication) error {
				publicationHandlerCalled = true
				require.Equal(t, "test", ch)
				require.Equal(t, uint64(16901), sp.Offset)
				require.Equal(t, "xyz", sp.Epoch)
				return nil
			}}, b.messageChannelID(b.shards[0].shard, "test"), []byte("__p1:16901:xyz__"+string(data)))
			require.NoError(t, err)
			require.True(t, publicationHandlerCalled)

			info := &protocol.ClientInfo{
				User: "12",
			}
			data, err = info.MarshalCF()
			require.NoError(t, err)
			// Join/leave of the old format (before the presence manager published
			// them) are recognized and ignored.
			joinTypePrefix, leaveTypePrefix := []byte("__j__"), []byte("__l__")
			var calls int
			h := &testBrokerEventHandler{HandlePublicationFunc: func(string, *Publication, StreamPosition, bool, *Publication) error {
				calls++
				return nil
			}}
			require.NoError(t, b.handleRedisClientMessage(isCluster, h, b.messageChannelID(b.shards[0].shard, "test"), append(joinTypePrefix, data...)))
			require.NoError(t, b.handleRedisClientMessage(isCluster, h, b.messageChannelID(b.shards[0].shard, "test"), append(leaveTypePrefix, data...)))
			require.Zero(t, calls)
		})
	}
}

func BenchmarkRedisExtractPushData(b *testing.B) {
	data := []byte(`__p1:16901:xyz__\x12\nchat:index\x1aU\"\x0e{\"input\":\"__\"}*C\n\x0242\x12$37cb00a9-bcfa-4284-a1ae-607c7da3a8f4\x1a\x15{\"name\": \"Alexander\"}\"\x00`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, sp, _, _, ok := extractPushData(data)
		if !ok {
			b.Fatal("wrong data")
		}
		if sp.Offset != 16901 {
			b.Fatal("wrong offset")
		}
		if sp.Epoch != "xyz" {
			b.Fatal("wrong epoch")
		}
	}
}

func TestRedisExtractPushData(t *testing.T) {
	t.Parallel()
	data := []byte(`__p1:16901:xyz.123__\x12\nchat:index\x1aU\"\x0e{\"input\":\"__\"}*C\n\x0242\x12$37cb00a9-bcfa-4284-a1ae-607c7da3a8f4\x1a\x15{\"name\": \"Alexander\"}\"\x00`)
	pushData, pushType, sp, _, _, ok := extractPushData(data)
	require.True(t, ok)
	require.Equal(t, pubPushType, pushType)
	require.Equal(t, uint64(16901), sp.Offset)
	require.Equal(t, "xyz.123", sp.Epoch)
	require.Equal(t, []byte(`\x12\nchat:index\x1aU\"\x0e{\"input\":\"__\"}*C\n\x0242\x12$37cb00a9-bcfa-4284-a1ae-607c7da3a8f4\x1a\x15{\"name\": \"Alexander\"}\"\x00`), pushData)

	data = []byte(`\x12\nchat:index\x1aU\"\x0e{\"input\":\"__\"}*C\n\x0242\x12$37cb00a9-bcfa-4284-a1ae-607c7da3a8f4\x1a\x15{\"name\": \"Alexander\"}\"\x00`)
	pushData, pushType, sp, _, _, ok = extractPushData(data)
	require.True(t, ok)
	require.Equal(t, pubPushType, pushType)
	require.Equal(t, uint64(0), sp.Offset)
	require.Equal(t, []byte(`\x12\nchat:index\x1aU\"\x0e{\"input\":\"__\"}*C\n\x0242\x12$37cb00a9-bcfa-4284-a1ae-607c7da3a8f4\x1a\x15{\"name\": \"Alexander\"}\"\x00`), pushData)

	data = []byte(`__j__\x12\nchat:index\x1aU\"\x0e{\"input\":\"__\"}*C\n\x0242\x12$37cb00a9-bcfa-4284-a1ae-607c7da3a8f4\x1a\x15{\"name\": \"Alexander\"}\"\x00`)
	pushData, pushType, sp, _, _, ok = extractPushData(data)
	require.True(t, ok)
	require.Equal(t, joinPushType, pushType)
	require.Equal(t, uint64(0), sp.Offset)
	require.Equal(t, []byte(`\x12\nchat:index\x1aU\"\x0e{\"input\":\"__\"}*C\n\x0242\x12$37cb00a9-bcfa-4284-a1ae-607c7da3a8f4\x1a\x15{\"name\": \"Alexander\"}\"\x00`), pushData)

	data = []byte(`__l__\x12\nchat:index\x1aU\"\x0e{\"input\":\"__\"}*C\n\x0242\x12$37cb00a9-bcfa-4284-a1ae-607c7da3a8f4\x1a\x15{\"name\": \"Alexander\"}\"\x00`)
	pushData, pushType, sp, _, _, ok = extractPushData(data)
	require.True(t, ok)
	require.Equal(t, leavePushType, pushType)
	require.Equal(t, uint64(0), sp.Offset)
	require.Equal(t, []byte(`\x12\nchat:index\x1aU\"\x0e{\"input\":\"__\"}*C\n\x0242\x12$37cb00a9-bcfa-4284-a1ae-607c7da3a8f4\x1a\x15{\"name\": \"Alexander\"}\"\x00`), pushData)

	data = []byte(`____\x12\nchat:index\x1aU\"\x0e{\"input\":\"__\"}*C\n\x0242\x12$37cb00a9-bcfa-4284-a1ae-607c7da3a8f4\x1a\x15{\"name\": \"Alexander\"}\"\x00`)
	_, _, _, _, _, ok = extractPushData(data)
	require.False(t, ok)

	data = []byte(`__a__\x12\nchat:index\x1aU\"\x0e{\"input\":\"__\"}*C\n\x0242\x12$37cb00a9-bcfa-4284-a1ae-607c7da3a8f4\x1a\x15{\"name\": \"Alexander\"}\"\x00`)
	_, _, _, _, _, ok = extractPushData(data)
	require.False(t, ok)
}

func TestNode_OnSurvey_TwoNodes(t *testing.T) {
	t.Parallel()
	for _, tt := range excludeNoHistoryClusterTests(noHistoryRedisTests) {
		t.Run(tt.Name, func(t *testing.T) {
			redisConf := testSingleRedisConf(tt.Port)

			node1, _ := New(Config{})

			s, err := NewRedisShard(node1, redisConf)
			require.NoError(t, err)

			prefix := getUniquePrefix()

			b1, _ := NewRedisBroker(node1, RedisBrokerConfig{
				Prefix: prefix,
				Shards: []*RedisShard{s},
			})
			node1.SetBroker(b1)
			_ = node1.Run()
			defer func() { _ = node1.Shutdown(context.Background()) }()
			defer stopRedisBroker(b1)

			node1.OnSurvey(func(event SurveyEvent, callback SurveyCallback) {
				require.Nil(t, event.Data)
				require.Equal(t, "test_op", event.Op)
				callback(SurveyReply{
					Data: []byte("1"),
					Code: 1,
				})
			})

			node2, _ := New(Config{})

			s2, err := NewRedisShard(node2, redisConf)
			require.NoError(t, err)
			b2, _ := NewRedisBroker(node2, RedisBrokerConfig{
				Prefix: prefix,
				Shards: []*RedisShard{s2},
			})
			node2.SetBroker(b2)
			_ = node2.Run()
			defer func() { _ = node2.Shutdown(context.Background()) }()
			defer stopRedisBroker(b2)

			node2.OnSurvey(func(event SurveyEvent, callback SurveyCallback) {
				require.Nil(t, event.Data)
				require.Equal(t, "test_op", event.Op)
				callback(SurveyReply{
					Data: []byte("2"),
					Code: 2,
				})
			})

			waitAllNodes(t, node1, 2)

			results, err := node1.Survey(context.Background(), "test_op", nil, "")
			require.NoError(t, err)
			require.Len(t, results, 2)
			res, ok := results[node1.ID()]
			require.True(t, ok)
			require.Equal(t, uint32(1), res.Code)
			require.Equal(t, []byte("1"), res.Data)
			res, ok = results[node2.ID()]
			require.True(t, ok)
			require.Equal(t, uint32(2), res.Code)
			require.Equal(t, []byte("2"), res.Data)
		})
	}
}

func TestNode_OnNotification_TwoNodes(t *testing.T) {
	t.Parallel()
	for _, tt := range excludeNoHistoryClusterTests(noHistoryRedisTests) {
		t.Run(tt.Name, func(t *testing.T) {
			redisConf := testSingleRedisConf(tt.Port)

			node1, _ := New(Config{})

			s, err := NewRedisShard(node1, redisConf)
			require.NoError(t, err)

			prefix := getUniquePrefix()

			b1, _ := NewRedisBroker(node1, RedisBrokerConfig{
				Prefix: prefix,
				Shards: []*RedisShard{s},
			})
			node1.SetBroker(b1)
			_ = node1.Run()
			defer func() { _ = node1.Shutdown(context.Background()) }()
			defer stopRedisBroker(b1)

			ch1 := make(chan struct{})

			node1.OnNotification(func(event NotificationEvent) {
				require.Equal(t, []byte(`notification`), event.Data)
				require.Equal(t, "test_op", event.Op)
				require.NotEmpty(t, event.FromNodeID)
				require.Equal(t, node1.ID(), event.FromNodeID)
				close(ch1)
			})

			node2, _ := New(Config{})

			s2, err := NewRedisShard(node2, redisConf)
			require.NoError(t, err)
			b2, _ := NewRedisBroker(node2, RedisBrokerConfig{
				Prefix: prefix,
				Shards: []*RedisShard{s2},
			})
			node2.SetBroker(b2)
			_ = node2.Run()
			defer func() { _ = node2.Shutdown(context.Background()) }()
			defer stopRedisBroker(b2)

			ch2 := make(chan struct{})

			node2.OnNotification(func(event NotificationEvent) {
				require.Equal(t, []byte(`notification`), event.Data)
				require.Equal(t, "test_op", event.Op)
				require.NotEqual(t, node2.ID(), event.FromNodeID)
				close(ch2)
			})

			waitAllNodes(t, node1, 2)

			err = node1.Notify("test_op", []byte(`notification`), "")
			require.NoError(t, err)
			tm := time.After(5 * time.Second)
			select {
			case <-ch1:
				select {
				case <-ch2:
				case <-tm:
					t.Fatal("timeout on ch2")
				}
			case <-tm:
				t.Fatal("timeout on ch1")
			}
		})
	}
}

func TestRedisPubSubTwoNodes(t *testing.T) {
	t.Parallel()
	for _, tt := range excludeNoHistoryClusterTests(noHistoryRedisTests) {
		t.Run(tt.Name, func(t *testing.T) {
			redisConf := testSingleRedisConf(tt.Port)

			prefix := getUniquePrefix()

			node1, _ := New(Config{})
			s, err := NewRedisShard(node1, redisConf)
			require.NoError(t, err)
			b1, _ := NewRedisBroker(node1, RedisBrokerConfig{
				Prefix:               prefix,
				Shards:               []*RedisShard{s},
				numResubscribeShards: 4,
				numPubSubProcessors:  2,
			})
			node1.SetBroker(b1)
			defer func() { _ = node1.Shutdown(context.Background()) }()
			defer stopRedisBroker(b1)

			msgNum := 10
			var numPublications int64
			pubCh := make(chan struct{})
			brokerEventHandler := &testBrokerEventHandler{
				HandleControlFunc: func(bytes []byte) error {
					return nil
				},
				HandlePublicationFunc: func(ch string, pub *Publication, sp StreamPosition, delta bool, prevPub *Publication) error {
					c := atomic.AddInt64(&numPublications, 1)
					if c == int64(msgNum) {
						close(pubCh)
					}
					return nil
				},
			}
			_ = b1.RegisterControlEventHandler(brokerEventHandler)
			_ = b1.RegisterEventHandler(brokerEventHandler)

			for i := 0; i < msgNum; i++ {
				require.NoError(t, b1.Subscribe("test"+strconv.Itoa(i)))
			}

			node2, _ := New(Config{})
			s2, err := NewRedisShard(node2, redisConf)
			require.NoError(t, err)

			b2, _ := NewRedisBroker(node2, RedisBrokerConfig{
				Prefix: prefix,
				Shards: []*RedisShard{s2},
			})
			node2.SetBroker(b2)
			_ = node2.Run()
			defer func() { _ = node2.Shutdown(context.Background()) }()
			defer stopRedisBroker(b2)

			for i := 0; i < msgNum; i++ {
				_, err = node2.Publish("test"+strconv.Itoa(i), []byte("123"))
				require.NoError(t, err)
			}

			select {
			case <-pubCh:
			case <-time.After(time.Second):
				require.Fail(t, "timeout waiting for PUB/SUB message")
			}
		})
	}
}

type testDeltaPublishHandle struct {
	ch      string
	pub     *Publication
	sp      StreamPosition
	prevPub *Publication
}

func TestRedisPubSubTwoNodesWithDelta(t *testing.T) {
	t.Parallel()
	// This is special because it actually uses history, but we re-use existing infrastructure.
	for _, tt := range excludeNoHistoryClusterTests(noHistoryRedisTests) {
		t.Run(tt.Name, func(t *testing.T) {
			redisConf := testSingleRedisConf(tt.Port)

			prefix := getUniquePrefix()

			ch := "test" + uuid.NewString()

			node1, _ := New(Config{})
			s, err := NewRedisShard(node1, redisConf)
			require.NoError(t, err)
			b1, _ := NewRedisBroker(node1, RedisBrokerConfig{
				Prefix:               prefix,
				Shards:               []*RedisShard{s},
				numResubscribeShards: 4,
				numPubSubProcessors:  2,
			})
			node1.SetBroker(b1)
			defer func() { _ = node1.Shutdown(context.Background()) }()
			defer stopRedisBroker(b1)

			msgNum := 2
			var numPublications int64
			pubCh := make(chan struct{})
			var resultsMu sync.Mutex
			results := make([]testDeltaPublishHandle, 0, msgNum)

			brokerEventHandler := &testBrokerEventHandler{
				HandleControlFunc: func(bytes []byte) error {
					return nil
				},
				HandlePublicationFunc: func(ch string, pub *Publication, sp StreamPosition, delta bool, prevPub *Publication) error {
					resultsMu.Lock()
					defer resultsMu.Unlock()
					results = append(results, testDeltaPublishHandle{
						ch:      ch,
						pub:     pub,
						sp:      sp,
						prevPub: prevPub,
					})
					c := atomic.AddInt64(&numPublications, 1)
					if c == int64(msgNum) {
						close(pubCh)
					}
					return nil
				},
			}
			_ = b1.RegisterControlEventHandler(brokerEventHandler)
			_ = b1.RegisterEventHandler(brokerEventHandler)

			require.NoError(t, b1.Subscribe(ch))

			node2, _ := New(Config{})
			s2, err := NewRedisShard(node2, redisConf)
			require.NoError(t, err)

			b2, _ := NewRedisBroker(node2, RedisBrokerConfig{
				Prefix: prefix,
				Shards: []*RedisShard{s2},
			})
			node2.SetBroker(b2)
			_ = node2.Run()
			defer func() { _ = node2.Shutdown(context.Background()) }()
			defer stopRedisBroker(b2)

			for i := 0; i < msgNum; i++ {
				sp, err := node2.Publish(ch, []byte("123"),
					WithHistory(1, time.Minute), WithDelta(true))
				require.NoError(t, err)
				require.Equal(t, sp.Offset, uint64(i+1))
			}

			select {
			case <-pubCh:
			case <-time.After(time.Second):
				require.Fail(t, "timeout waiting for PUB/SUB message")
			}

			resultsMu.Lock()
			defer resultsMu.Unlock()
			require.Len(t, results, msgNum)
			require.Nil(t, results[0].prevPub)
			require.NotNil(t, results[1].prevPub)
		})
	}
}

func TestRedisClusterShardedPubSub(t *testing.T) {
	t.Parallel()
	redisConf := RedisShardConfig{
		ClusterAddresses: []string{"localhost:7001", "localhost:7002", "localhost:7003"},
		IOTimeout:        10 * time.Second,
		ConnectTimeout:   10 * time.Second,
	}

	prefix := getUniquePrefix()

	node1, _ := New(Config{})
	s, err := NewRedisShard(node1, redisConf)
	require.NoError(t, err)
	b1, _ := NewRedisBroker(node1, RedisBrokerConfig{
		Prefix:                     prefix,
		Shards:                     []*RedisShard{s},
		numSubscribeShards:         2,
		NumShardedPubSubPartitions: 9,
	})
	node1.SetBroker(b1)
	defer func() { _ = node1.Shutdown(context.Background()) }()
	defer stopRedisBroker(b1)

	result := s.client.Do(context.Background(), s.client.B().Spublish().Channel(prefix+"._").Message("").Build())
	if result.Error() != nil && strings.Contains(result.Error().Error(), "unknown command") {
		t.Skip("sharded PUB/SUB not supported by this Redis version, skipping test")
	} else {
		require.NoError(t, result.Error())
	}

	msgNum := 50
	var numPublications int64
	pubCh := make(chan struct{})
	brokerEventHandler := &testBrokerEventHandler{
		HandleControlFunc: func(bytes []byte) error {
			return nil
		},
		HandlePublicationFunc: func(ch string, pub *Publication, sp StreamPosition, delta bool, prevPub *Publication) error {
			c := atomic.AddInt64(&numPublications, 1)
			if c == int64(msgNum) {
				close(pubCh)
			}
			return nil
		},
	}
	_ = b1.RegisterControlEventHandler(brokerEventHandler)
	_ = b1.RegisterEventHandler(brokerEventHandler)

	for i := 0; i < msgNum; i++ {
		require.NoError(t, b1.Subscribe("test"+strconv.Itoa(i)))
	}

	node2, _ := New(Config{})
	s2, err := NewRedisShard(node2, redisConf)
	require.NoError(t, err)

	b2, _ := NewRedisBroker(node2, RedisBrokerConfig{
		Prefix:                     prefix,
		Shards:                     []*RedisShard{s2},
		numSubscribeShards:         2,
		NumShardedPubSubPartitions: 9,
	})
	node2.SetBroker(b2)
	_ = node2.Run()
	defer func() { _ = node2.Shutdown(context.Background()) }()
	defer stopRedisBroker(b2)

	for i := 0; i < msgNum; i++ {
		_, err = node2.Publish("test"+strconv.Itoa(i), []byte("123"))
		require.NoError(t, err)
	}

	select {
	case <-pubCh:
	case <-time.After(time.Second):
		require.Fail(t, "timeout waiting for PUB/SUB message")
	}
}

func waitAllNodes(tb testing.TB, node *Node, numNodes int) {
	// Here we are waiting for 2 nodes join.
	// Note: maybe introduce events in future?
	i := 0
	maxLoops := 20
	time.Sleep(50 * time.Millisecond)
	for {
		info, err := node.Info()
		require.NoError(tb, err)
		if len(info.Nodes) == numNodes {
			break
		}
		i++
		if i > maxLoops {
			require.Fail(tb, "timeout waiting for all nodes in cluster")
		}
		time.Sleep(250 * time.Millisecond)
	}
}

type benchSurveyTest struct {
	Name          string
	NumOtherNodes int
	DataSize      int
	UseCluster    bool
}

var benchSurveyTests = func() (tests []benchSurveyTest) {
	for _, useCluster := range []bool{false, true} {
		if os.Getenv("CENTRIFUGE_REDIS_CLUSTER_BENCHMARKS") == "" && useCluster {
			continue
		}
		for _, dataSize := range []int{512, 4096} {
			for _, numOtherNodes := range []int{0, 1, 2, 3, 4, 9, 99} {
				name := ""
				if numOtherNodes+1 > 1 {
					name += fmt.Sprintf("%d nodes %dB", numOtherNodes+1, dataSize)
				} else {
					name += fmt.Sprintf("%d node %dB", numOtherNodes+1, dataSize)
				}
				if useCluster {
					name += " cluster"
				}
				tests = append(tests, benchSurveyTest{
					Name:          name,
					NumOtherNodes: numOtherNodes,
					DataSize:      dataSize,
					UseCluster:    useCluster,
				})
			}
		}
	}
	return
}()

func BenchmarkRedisSurvey(b *testing.B) {
	for _, tt := range benchSurveyTests {
		b.Run(tt.Name, func(b *testing.B) {
			prefix := getUniquePrefix()
			redisConf := testSingleRedisConf(6379)
			data := make([]byte, tt.DataSize)

			var nodes []*Node
			var shards []*RedisShard

			for i := 0; i < tt.NumOtherNodes; i++ {
				node, _ := New(Config{})
				shard, err := NewRedisShard(node, redisConf)
				if err != nil {
					b.Fatal(err)
				}
				broker, _ := NewRedisBroker(node, RedisBrokerConfig{
					Prefix: prefix,
					Shards: []*RedisShard{shard},
				})
				node.SetBroker(broker)
				_ = node.Run()
				nodes = append(nodes, node)
				shards = append(shards, shard)

				node.OnSurvey(func(event SurveyEvent, callback SurveyCallback) {
					callback(SurveyReply{
						Data: data,
						Code: 1,
					})
				})
			}

			node, _ := New(Config{})
			shard, err := NewRedisShard(node, redisConf)
			if err != nil {
				b.Fatal(err)
			}
			broker, _ := NewRedisBroker(node, RedisBrokerConfig{
				Prefix: prefix,
				Shards: []*RedisShard{shard},
			})
			node.SetBroker(broker)
			_ = node.Run()
			nodes = append(nodes, node)
			shards = append(shards, shard)

			node.OnSurvey(func(event SurveyEvent, callback SurveyCallback) {
				callback(SurveyReply{
					Data: data,
					Code: 2,
				})
			})

			waitAllNodes(b, node, tt.NumOtherNodes+1)

			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					_, err := node.Survey(context.Background(), "test_op", nil, "")
					if err != nil {
						b.Fatal(err)
					}
				}
			})
			b.StopTimer()
			for _, n := range nodes {
				_ = n.Shutdown(context.Background())
			}
			for _, s := range shards {
				s.Close()
			}
		})
	}
}

func BenchmarkRedisConsistentIndex(b *testing.B) {
	for i := 0; i < b.N; i++ {
		consistentIndex(strconv.Itoa(i), 4)
	}
}

func BenchmarkRedisIndex(b *testing.B) {
	for i := 0; i < b.N; i++ {
		index(strconv.Itoa(i), 4)
	}
}

func BenchmarkRedisPublish_1Ch(b *testing.B) {
	for _, tt := range noHistoryBenchRedisTests {
		b.Run(tt.Name, func(b *testing.B) {
			node := benchNode(b)
			broker := newTestRedisBroker(b, node, false, tt.UseCluster, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisBroker(broker)
			rawData := []byte(`{"bench": true}`)
			b.SetParallelism(getBenchParallelism())
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					_, err := broker.Publish(context.Background(), "channel", rawData, PublishOptions{})
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

const benchmarkNumDifferentChannels = 1024

func BenchmarkRedisPublish_ManyCh(b *testing.B) {
	for _, tt := range noHistoryRedisTests {
		b.Run(tt.Name, func(b *testing.B) {
			node := benchNode(b)
			broker := newTestRedisBroker(b, node, false, tt.UseCluster, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisBroker(broker)
			rawData := []byte(`{"bench": true}`)
			b.SetParallelism(getBenchParallelism())
			j := int32(0)
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					jj := atomic.AddInt32(&j, 1)
					channel := "channel" + strconv.Itoa(int(jj)%benchmarkNumDifferentChannels)
					_, err := broker.Publish(context.Background(), channel, rawData, PublishOptions{})
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

func BenchmarkRedisPublish_History_1Ch(b *testing.B) {
	for _, tt := range historyBenchRedisTests {
		b.Run(tt.Name, func(b *testing.B) {
			node := benchNode(b)
			broker := newTestRedisBroker(b, node, tt.UseStreams, tt.UseCluster, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisBroker(broker)
			rawData := []byte(`{"bench": true}`)
			chOpts := PublishOptions{HistorySize: 100, HistoryTTL: 100 * time.Second}
			b.SetParallelism(getBenchParallelism())
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					var err error
					res, err := broker.Publish(context.Background(), "channel", rawData, chOpts)
					if err != nil {
						b.Fatal(err)
					}
					if res.StreamPosition.Offset == 0 {
						b.Fail()
					}
				}
			})
		})
	}
}

func BenchmarkRedisPub_History_ManyCh(b *testing.B) {
	for _, tt := range historyBenchRedisTests {
		b.Run(tt.Name, func(b *testing.B) {
			node := benchNode(b)
			broker := newTestRedisBroker(b, node, tt.UseStreams, tt.UseCluster, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisBroker(broker)
			rawData := []byte(`{"bench": true}`)
			chOpts := PublishOptions{HistorySize: 100, HistoryTTL: 100 * time.Second}
			b.SetParallelism(getBenchParallelism())
			j := int32(0)
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					jj := atomic.AddInt32(&j, 1)
					channel := "channel" + strconv.Itoa(int(jj)%benchmarkNumDifferentChannels)
					var err error
					res, err := broker.Publish(context.Background(), channel, rawData, chOpts)
					if err != nil {
						b.Fatal(err)
					}
					if res.StreamPosition.Offset == 0 {
						b.Fail()
					}
				}
			})
		})
	}
}

func BenchmarkRedisSubscribe(b *testing.B) {
	for _, tt := range noHistoryRedisTests {
		b.Run(tt.Name, func(b *testing.B) {
			node := benchNode(b)
			broker := newTestRedisBroker(b, node, false, tt.UseCluster, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisBroker(broker)
			i := int32(0)
			b.SetParallelism(getBenchParallelism())
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					ii := atomic.AddInt32(&i, 1)
					err := broker.Subscribe("subscribe" + strconv.Itoa(int(ii)%benchmarkNumDifferentChannels))
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

func BenchmarkRedisHistory_1Ch(b *testing.B) {
	for _, tt := range historyBenchRedisTests {
		b.Run(tt.Name, func(b *testing.B) {
			node := benchNode(b)
			broker := newTestRedisBroker(b, node, tt.UseStreams, tt.UseCluster, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisBroker(broker)
			rawData := []byte("{}")
			for i := 0; i < 4; i++ {
				_, err := broker.Publish(context.Background(), "channel", rawData, PublishOptions{HistorySize: 4, HistoryTTL: 300 * time.Second})
				require.NoError(b, err)
			}
			b.SetParallelism(getBenchParallelism())
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					_, err := broker.node.History("channel", WithLimit(-1), WithSince(nil))
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

func BenchmarkRedisRecover_1Ch(b *testing.B) {
	for _, tt := range historyBenchRedisTests {
		b.Run(tt.Name, func(b *testing.B) {
			node := benchNode(b)
			broker := newTestRedisBroker(b, node, tt.UseStreams, tt.UseCluster, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisBroker(broker)
			rawData := []byte(randString(800))

			numMessages := 10
			numMissing := 10
			for i := 1; i <= numMessages; i++ {
				_, err := broker.Publish(context.Background(), "channel", rawData, PublishOptions{HistorySize: numMessages, HistoryTTL: 300 * time.Second})
				require.NoError(b, err)
			}
			b.SetParallelism(getBenchParallelism())
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					pubs, _, err := broker.History(context.Background(), "channel", HistoryOptions{
						Filter: HistoryFilter{
							Limit: -1,
							Since: &StreamPosition{Offset: uint64(numMessages - numMissing), Epoch: ""},
						},
					})
					if err != nil {
						b.Fatal(err)
					}
					if len(pubs) != numMissing {
						b.Fail()
					}
				}
			})
		})
	}
}

func nodeWithRedisBroker(tb testing.TB, useStreams bool, useCluster bool, port int) *Node {
	n, err := New(Config{})
	if err != nil {
		tb.Fatal(err)
	}
	newTestRedisBroker(tb, n, useStreams, useCluster, port)
	n.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{}, nil)
		})
		client.OnPublish(func(e PublishEvent, cb PublishCallback) {
			cb(PublishReply{}, nil)
		})
	})
	return n
}

func testRedisClientSubscribeRecover(t *testing.T, tt historyRedisTest, rt recoverTest, channel string) {
	node := nodeWithRedisBroker(t, tt.UseStreams, tt.UseCluster, tt.Port)
	node.config.RecoveryMaxPublicationLimit = rt.Limit
	defer func() { _ = node.Shutdown(context.Background()) }()
	defer stopRedisBroker(node.broker.(*RedisBroker))

	for i := 1; i <= rt.NumPublications; i++ {
		_, err := node.Publish(channel, []byte(`{"n": `+strconv.Itoa(i)+`}`), WithHistory(rt.HistorySize, time.Duration(rt.HistoryTTLSeconds)*time.Second))
		require.NoError(t, err)
	}

	time.Sleep(time.Duration(rt.Sleep) * time.Second)

	_, streamTop, err := node.broker.History(context.Background(), channel, HistoryOptions{
		Filter: HistoryFilter{
			Limit: 0,
			Since: nil,
		},
	})
	require.NoError(t, err)

	historyResult, err := node.recoverHistory(channel, StreamPosition{rt.SinceOffset, streamTop.Epoch}, 0, 0, 0)
	require.NoError(t, err)
	recoveredPubs, recovered := isStreamRecovered(historyResult, rt.SinceOffset, streamTop.Epoch, nil, nil)
	require.Equal(t, rt.NumRecovered, len(recoveredPubs))
	require.Equal(t, rt.Recovered, recovered)
}

var brokerRecoverTests = []recoverTest{
	{"empty_stream", 10, 60, 0, 0, 0, 0, 0, true, RecoveryModeStream},
	{"from_position", 10, 60, 10, 8, 2, 0, 0, true, RecoveryModeStream},
	{"from_position_limited", 10, 60, 10, 5, 0, 0, 2, false, RecoveryModeStream},
	{"from_position_with_server_limit", 10, 60, 10, 5, 0, 0, 1, false, RecoveryModeStream},
	{"from_position_that_already_gone", 10, 60, 20, 8, 0, 0, 0, false, RecoveryModeStream},
	{"from_position_that_not_exist_yet", 10, 60, 20, 108, 0, 0, 0, false, RecoveryModeStream},
	{"same_position_no_pubs_expected", 10, 60, 7, 7, 0, 0, 0, true, RecoveryModeStream},
	{"empty_position_recover_expected", 10, 60, 4, 0, 4, 0, 0, true, RecoveryModeStream},
	{"from_position_in_expired_stream", 10, 1, 10, 8, 0, 3, 0, false, RecoveryModeStream},
	{"from_same_position_in_expired_stream", 10, 1, 1, 1, 0, 3, 0, true, RecoveryModeStream},
}

func TestRedisClientSubscribeRecover(t *testing.T) {
	t.Parallel()
	for _, tt := range historyRedisTests {
		for _, rt := range brokerRecoverTests {
			t.Run(tt.Name+"_"+rt.Name, func(t *testing.T) {
				t.Parallel()
				channel := "test_recovery_redis_" + tt.Name + "_" + rt.Name
				testRedisClientSubscribeRecover(t, tt, rt, channel)
			})
		}
	}
}

func TestRedisHistoryIteration(t *testing.T) {
	t.Parallel()
	for _, tt := range historyRedisTests {
		t.Run(tt.Name, func(t *testing.T) {
			node := testNode(t)
			broker := newTestRedisBroker(t, node, tt.UseStreams, tt.UseCluster, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisBroker(broker)
			it := historyIterationTest{100, 5}
			startPosition := it.prepareHistoryIteration(t, broker.node)
			it.testHistoryIteration(t, broker.node, startPosition)
		})
	}
}

func TestRedisHistoryReversedNoMetaYet(t *testing.T) {
	t.Parallel()
	for _, tt := range historyRedisTests {
		t.Run(tt.Name, func(t *testing.T) {
			node := testNode(t)
			broker := newTestRedisBroker(t, node, tt.UseStreams, tt.UseCluster, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisBroker(broker)
			pubs, sp, err := broker.History(
				context.Background(),
				randString(10),
				HistoryOptions{
					Filter:  HistoryFilter{Limit: 10, Reverse: true},
					MetaTTL: 24 * time.Hour,
				},
			)
			require.NoError(t, err)
			require.Equal(t, uint64(0), sp.Offset)
			require.Len(t, pubs, 0)

			pubs, sp, err = broker.History(
				context.Background(),
				randString(10),
				HistoryOptions{
					Filter:  HistoryFilter{Limit: -1, Reverse: true},
					MetaTTL: 24 * time.Hour,
				},
			)
			require.NoError(t, err)
			require.Equal(t, uint64(0), sp.Offset)
			require.Len(t, pubs, 0)
		})
	}
}

func TestRedisHistoryIterationReverse(t *testing.T) {
	t.Parallel()
	for _, tt := range historyRedisTests {
		t.Run(tt.Name, func(t *testing.T) {
			if !tt.UseStreams || tt.UseCluster {
				t.Skip()
			}
			node := testNode(t)
			broker := newTestRedisBroker(t, node, tt.UseStreams, tt.UseCluster, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisBroker(broker)
			it := historyIterationTest{100, 5}
			startPosition := it.prepareHistoryIteration(t, broker.node)
			it.testHistoryIterationReverse(t, broker.node, startPosition)
		})
	}
}

func TestRedisHistoryReverseSince(t *testing.T) {
	t.Parallel()
	for _, tt := range historyRedisTests {
		t.Run(tt.Name, func(t *testing.T) {
			if !tt.UseStreams {
				t.Skip("lists don't support reverse reads")
			}
			node := testNode(t)
			broker := newTestRedisBroker(t, node, tt.UseStreams, tt.UseCluster, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisBroker(broker)
			testBrokerHistoryReverseSince(t, broker)
		})
	}
}

func BenchmarkRedisHistoryIteration(b *testing.B) {
	for _, tt := range historyBenchRedisTests {
		b.Run(tt.Name, func(b *testing.B) {
			node := benchNode(b)
			broker := newTestRedisBroker(b, node, tt.UseStreams, tt.UseCluster, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisBroker(broker)
			it := historyIterationTest{10000, 100}
			startPosition := it.prepareHistoryIteration(b, broker.node)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				it.testHistoryIteration(b, broker.node, startPosition)
			}
		})
	}
}

type throughputTest struct {
	NumSubscribeShards   int
	NumResubscribeShards int
	NumPubSubProcessors  int
	Port                 int
}

var throughputTests = []throughputTest{
	{1, 0, 0, 6379},
	{2, 0, 0, 6379},
	{4, 0, 0, 6379},
	{1, 0, 0, 36379},
	{2, 0, 0, 36379},
	{4, 0, 0, 36379},
}

func BenchmarkPubSubThroughput(b *testing.B) {
	for _, tt := range throughputTests {
		b.Run(fmt.Sprintf("%dsh_%dsub_%dproc_%d", tt.NumSubscribeShards, tt.NumResubscribeShards, tt.NumPubSubProcessors, tt.Port), func(b *testing.B) {
			redisConf := testSingleRedisConf(tt.Port)

			node1, _ := New(Config{})
			defer func() { _ = node1.Shutdown(context.Background()) }()

			s, err := NewRedisShard(node1, redisConf)
			require.NoError(b, err)

			prefix := getUniquePrefix()

			b1, err := NewRedisBroker(node1, RedisBrokerConfig{
				Prefix:               prefix,
				Shards:               []*RedisShard{s},
				numSubscribeShards:   tt.NumSubscribeShards,
				numResubscribeShards: tt.NumResubscribeShards,
				numPubSubProcessors:  tt.NumPubSubProcessors,
			})
			require.NoError(b, err)
			defer stopRedisBroker(b1)

			node1.SetBroker(b1)

			numChannels := benchmarkNumDifferentChannels
			pubCh := make(chan struct{}, numChannels)
			brokerEventHandler := &testBrokerEventHandler{
				HandleControlFunc: func(bytes []byte) error {
					return nil
				},
				HandlePublicationFunc: func(ch string, pub *Publication, sp StreamPosition, delta bool, prevPub *Publication) error {
					pubCh <- struct{}{}
					return nil
				},
			}
			_ = b1.RegisterControlEventHandler(brokerEventHandler)
			_ = b1.RegisterEventHandler(brokerEventHandler)

			for i := 0; i < numChannels; i++ {
				require.NoError(b, b1.Subscribe("test"+strconv.Itoa(i)))
			}

			node2, _ := New(Config{})
			s2, err := NewRedisShard(node2, redisConf)
			require.NoError(b, err)

			b2, _ := NewRedisBroker(node2, RedisBrokerConfig{
				Prefix: prefix,
				Shards: []*RedisShard{s2},
			})
			node2.SetBroker(b2)
			_ = node2.Run()
			defer func() { _ = node2.Shutdown(context.Background()) }()
			defer stopRedisBroker(b2)

			b.ReportAllocs()
			b.SetParallelism(getBenchParallelism())
			b.ResetTimer()
			var i int64
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					currentI := atomic.AddInt64(&i, 1) % int64(numChannels)
					_, err = node2.Publish("test"+strconv.FormatInt(currentI, 10), []byte("123"))
					if err != nil {
						b.Fatal(err)
					}
					<-pubCh
				}
			})
		})
	}
}

type shardedSlotsTestCase struct {
	numRedisNodes   int
	numShards       int
	clusterPartFunc clusterFuncWrapper
}

func detectRedisNodeIndex(slot uint16, numNodes int) int {
	slotsPerRedis := 16384 / numNodes
	s := 0
	for i := 0; i < numNodes; i++ {
		s += slotsPerRedis
		if int(slot) < s {
			return i
		}
	}
	return numNodes - 1
}

type clusterPartFunc func(string) string

type clusterFuncWrapper struct {
	name string
	fn   clusterPartFunc
}

// TestPreShardedSlots allows experimenting with Redis slots and its distribution.
func TestPreShardedSlots(t *testing.T) {
	t.Parallel()
	t.Skip()
	redisNodesChoices := []int{3, 5, 8, 16}
	numShardsChoices := []int{32}

	clusterPartFuncChoices := []clusterFuncWrapper{
		{
			name: "simple_number",
			fn: func(idx string) string {
				return "{" + idx + "}"
			},
		},
		{
			name: "repeat_number",
			fn: func(idx string) string {
				return "{" + idx + "," + idx + "," + idx + "," + idx + "}"
			},
		},
	}

	var testCases []shardedSlotsTestCase

	for _, fw := range clusterPartFuncChoices {
		for _, rn := range redisNodesChoices {
			for _, sc := range numShardsChoices {
				testCases = append(testCases, shardedSlotsTestCase{
					numRedisNodes:   rn,
					numShards:       sc,
					clusterPartFunc: fw,
				})
			}
		}
	}

	for _, tc := range testCases {
		t.Run(fmt.Sprintf("%s_%d_nodes_%d_shards", tc.clusterPartFunc.name, tc.numRedisNodes, tc.numShards), func(t *testing.T) {
			nodeIndexCounts := make([]int, tc.numRedisNodes)
			for i := 0; i < tc.numShards; i++ {
				ch := tc.clusterPartFunc.fn(strconv.Itoa(i))
				slot := redisSlot(ch)
				nodeIndex := detectRedisNodeIndex(slot, tc.numRedisNodes)
				nodeIndexCounts[nodeIndex]++
			}
			t.Logf("%s: %v", t.Name(), nodeIndexCounts)
		})
	}
}

func TestParseDeltaPush(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name           string
		input          string
		expectError    bool
		expectedResult deltaPublicationPush
	}{
		{
			name:        "valid data with colon in payload",
			input:       "d1:1234567890:epoch1:4:test:18:payload:with:colon",
			expectError: false,
			expectedResult: deltaPublicationPush{
				Offset:            1234567890,
				Epoch:             "epoch1",
				PrevPayloadLength: 4,
				PrevPayload:       "test",
				PayloadLength:     18,
				Payload:           "payload:with:colon",
			},
		},
		{
			name:        "valid data with empty payload",
			input:       "d1:1234567890:epoch2:0::0:",
			expectError: false,
			expectedResult: deltaPublicationPush{
				Offset:            1234567890,
				Epoch:             "epoch2",
				PrevPayloadLength: 0,
				PrevPayload:       "",
				PayloadLength:     0,
				Payload:           "",
			},
		},
		{
			name:        "invalid format - missing parts",
			input:       "d1:123456:epoch3",
			expectError: true,
		},
		{
			name:        "invalid offset",
			input:       "d1:notanumber:epoch4:4:test:5:hello",
			expectError: true,
		},
		{
			name:        "invalid prev payload length",
			input:       "d1:12:epoch4:invalid:test:5:hello",
			expectError: true,
		},
		{
			name:        "invalid prev payload length",
			input:       "d1:12:epoch4:4:test:invalid:hello",
			expectError: true,
		},
		{
			name:        "invalid format no payload",
			input:       "d1:12:epoch4:4:test:5:",
			expectError: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			result, err := parseDeltaPush(tc.input)
			if tc.expectError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.expectedResult, result)
			}
		})
	}
}

// 1000 streams with 100 messages in each stream, each message 500 bytes => 63MB in Redis.
// 2000 streams with 100 messages in each stream, each message 500 bytes => 126MB in Redis.
// 1000 streams with 200 messages in each stream, each message 500 bytes => 121MB in Redis.
// 1000 streams with 400 messages in each stream, each message 500 bytes => 242MB in Redis.
func TestRedisMemoryUsage(t *testing.T) {
	t.Parallel()
	t.Skip()
	numStreams := 1000
	numMessagesInStream := 400
	messageSizeBytes := 500
	for _, tt := range historyRedisTests {
		t.Run(tt.Name, func(t *testing.T) {
			node := testNode(t)
			broker := newTestRedisBroker(t, node, tt.UseStreams, tt.UseCluster, tt.Port)
			defer func() { _ = node.Shutdown(context.Background()) }()
			defer stopRedisBroker(broker)
			rawData := []byte(randString(messageSizeBytes))
			for i := 0; i < numStreams; i++ {
				for j := 0; j < numMessagesInStream; j++ {
					_, err := broker.Publish(context.Background(), "channel"+strconv.Itoa(i), rawData, PublishOptions{
						HistorySize: numMessagesInStream,
						HistoryTTL:  100 * time.Second,
					})
					require.NoError(t, err)
				}
			}
		})
	}
}

// See https://github.com/centrifugal/centrifugo/issues/925.
// If there is a deadlock – test will hang.
func TestRedisClientSubscribeRecoveryServerSubs(t *testing.T) {
	t.Parallel()
	isInTest.Store(true)
	doneCh := make(chan struct{})
	defer close(doneCh)
	node := nodeWithRedisBroker(t, true, false, 6379)
	defer func() { _ = node.Shutdown(context.Background()) }()
	defer stopRedisBroker(node.broker.(*RedisBroker))

	channel1 := testChannelRedisClientSubscribeRecoveryDeadlock1
	channel2 := testChannelRedisClientSubscribeRecoveryDeadlock2

	for _, ch := range []string{channel1, channel2} {
		go func(channel string) {
			i := 0
			for {
				_, err := node.Publish(channel, []byte(`{"n": `+strconv.Itoa(i)+`}`), WithHistory(1000, time.Second))
				if err != nil {
					if !strings.Contains(err.Error(), "rueidis client is closing") {
						require.NoError(t, err)
					}
					return
				}
				time.Sleep(10 * time.Millisecond)
				i++
			}
		}(ch)
	}

	node.OnConnecting(func(ctx context.Context, event ConnectEvent) (ConnectReply, error) {
		return ConnectReply{
			Subscriptions: map[string]SubscribeOptions{
				channel1: {EnableRecovery: true},
				channel2: {EnableRecovery: true},
			},
		}, nil
	})

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, callback SubscribeCallback) {
			callback(SubscribeReply{
				Options: SubscribeOptions{EnableRecovery: true},
			}, nil)
		})
	})

	time.Sleep(10 * time.Millisecond)

	var wg sync.WaitGroup

	for i := 0; i < 1; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			client := newTestClient(t, node, "42")
			rwWrapper := testReplyWriterWrapper()
			err := client.connectCmd(&protocol.ConnectRequest{
				Subs: map[string]*protocol.SubscribeRequest{},
			}, &protocol.Command{}, time.Now(), rwWrapper.rw)
			require.NoError(t, err)
			require.Nil(t, rwWrapper.replies[0].Error)
			require.True(t, client.authenticated)
			_ = extractConnectReply(rwWrapper.replies)
			client.triggerConnect()
			client.scheduleOnConnectTimers()
		}()
	}

	waitGroupWithTimeout(t, &wg, 5*time.Second)
}

func waitGroupWithTimeout(t *testing.T, wg *sync.WaitGroup, timeout time.Duration) {
	c := make(chan struct{})
	go func() {
		wg.Wait()
		close(c)
	}()
	select {
	case <-c:
	case <-time.After(timeout):
		require.Fail(t, "timeout")
	}
}

// Similar to TestRedisClientSubscribeRecoveryServerSubs test, but uses client-side subscriptions.
func TestRedisClientSubscribeRecoveryClientSubs(t *testing.T) {
	t.Parallel()
	doneCh := make(chan struct{})
	defer close(doneCh)
	node := nodeWithRedisBroker(t, true, false, 6379)
	defer func() { _ = node.Shutdown(context.Background()) }()
	defer stopRedisBroker(node.broker.(*RedisBroker))

	channel1 := "TestRedisClientSubscribeRecovery1"
	channel2 := "TestRedisClientSubscribeRecovery2"

	for _, channel := range []string{channel1, channel2} {
		go func(channel string) {
			i := 0
			for {
				_, err := node.Publish(channel, []byte(`{"n": `+strconv.Itoa(i)+`}`), WithHistory(1000, time.Second))
				if err != nil {
					if !strings.Contains(err.Error(), "rueidis client is closing") {
						require.NoError(t, err)
					}
					return
				}
				time.Sleep(10 * time.Millisecond)
				i++
			}
		}(channel)
	}

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, callback SubscribeCallback) {
			callback(SubscribeReply{
				Options: SubscribeOptions{EnableRecovery: true},
			}, nil)
		})
	})

	time.Sleep(10 * time.Millisecond)

	var wg sync.WaitGroup

	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			client := newTestClient(t, node, "42")
			connectClientV2(t, client)
			rwWrapper := testReplyWriterWrapper()
			err := client.handleSubscribe(&protocol.SubscribeRequest{
				Channel: channel1,
				Recover: true,
				Epoch:   "",
			}, &protocol.Command{}, time.Now(), rwWrapper.rw)
			require.NoError(t, err)
			require.Equal(t, 1, len(rwWrapper.replies))
			require.Nil(t, rwWrapper.replies[0].Error)
			res := extractSubscribeResult(rwWrapper.replies)
			require.Empty(t, res.Offset)
			require.NotZero(t, res.Epoch)
			require.True(t, res.Recovered)

			err = client.handleUnsubscribe(&protocol.UnsubscribeRequest{
				Channel: channel1,
			}, &protocol.Command{}, time.Now(), rwWrapper.rw)
			require.NoError(t, err)
			require.Equal(t, 2, len(rwWrapper.replies))
			require.Nil(t, rwWrapper.replies[1].Error)

			err = client.handleSubscribe(&protocol.SubscribeRequest{
				Channel: channel1,
				Recover: true,
				Epoch:   "",
			}, &protocol.Command{}, time.Now(), rwWrapper.rw)
			require.NoError(t, err)
			require.Equal(t, 3, len(rwWrapper.replies))
			require.Nil(t, rwWrapper.replies[2].Error)
			res = extractSubscribeResult(rwWrapper.replies)
			require.Empty(t, res.Offset)
			require.NotZero(t, res.Epoch)
			require.True(t, res.Recovered)
		}()
	}

	wg.Wait()
}

func TestRedisBroker_MessageChannelID_ClusterHashTags(t *testing.T) {
	t.Parallel()
	// Create mock shards
	clusterShard := &RedisShard{isCluster: true}
	nonClusterShard := &RedisShard{isCluster: false}

	t.Run("non-cluster without hash tags", func(t *testing.T) {
		broker := &RedisBroker{
			config: RedisBrokerConfig{
				Prefix: "test",
			},
			messagePrefix: "test.client.",
		}

		chID := broker.messageChannelID(nonClusterShard, "mychannel")
		require.Equal(t, channelID("test.client.mychannel"), chID)

		extracted := broker.extractChannel(false, chID)
		require.Equal(t, "mychannel", extracted)
	})

	t.Run("cluster always uses hash tags", func(t *testing.T) {
		broker := &RedisBroker{
			config: RedisBrokerConfig{
				Prefix: "test",
			},
			messagePrefix: "test.client.",
		}

		chID := broker.messageChannelID(clusterShard, "mychannel")
		require.Equal(t, channelID("test.client.{mychannel}"), chID)

		extracted := broker.extractChannel(true, chID)
		require.Equal(t, "mychannel", extracted)
	})

	t.Run("sharded pub/sub format", func(t *testing.T) {
		broker := &RedisBroker{
			config: RedisBrokerConfig{
				NumShardedPubSubPartitions: 16,
				Prefix:                     "test",
			},
			messagePrefix: "test.client.",
		}

		chID := broker.messageChannelID(clusterShard, "mychannel")
		// Sharded pub/sub uses {idx}.channel format
		require.Contains(t, string(chID), "test.client.{")
		require.Contains(t, string(chID), "}.mychannel")

		extracted := broker.extractChannel(true, chID)
		require.Equal(t, "mychannel", extracted)
	})

	t.Run("extractChannel with sharded pub/sub", func(t *testing.T) {
		broker := &RedisBroker{
			config: RedisBrokerConfig{
				NumShardedPubSubPartitions: 16,
				Prefix:                     "test",
			},
			messagePrefix: "test.client.",
		}

		// Test sharded pub/sub format - should work
		extracted := broker.extractChannel(true, channelID("test.client.{5}.mychannel"))
		require.Equal(t, "mychannel", extracted)

		// Test invalid format when sharded pub/sub is enabled - should return empty
		extracted = broker.extractChannel(true, channelID("test.client.mychannel"))
		require.Equal(t, "", extracted)

		// Test hash tag without dot - should return empty
		extracted = broker.extractChannel(true, channelID("test.client.{mychannel}"))
		require.Equal(t, "", extracted)
	})

	t.Run("extractChannel with cluster mode", func(t *testing.T) {
		broker := &RedisBroker{
			config: RedisBrokerConfig{
				NumShardedPubSubPartitions: 0,
				Prefix:                     "test",
			},
			messagePrefix: "test.client.",
		}

		// Test hash tag format - should work
		extracted := broker.extractChannel(true, channelID("test.client.{mychannel}"))
		require.Equal(t, "mychannel", extracted)

		// Test invalid format when cluster - should return empty
		extracted = broker.extractChannel(true, channelID("test.client.mychannel"))
		require.Equal(t, "", extracted)

		// Test sharded pub/sub format when in cluster - should return empty (wrong format)
		extracted = broker.extractChannel(true, channelID("test.client.{5}.mychannel"))
		require.Equal(t, "", extracted)
	})

	t.Run("extractChannel without cluster", func(t *testing.T) {
		broker := &RedisBroker{
			config: RedisBrokerConfig{
				NumShardedPubSubPartitions: 0,
				Prefix:                     "test",
			},
			messagePrefix: "test.client.",
		}

		// Test regular channel - should work
		extracted := broker.extractChannel(false, channelID("test.client.mychannel"))
		require.Equal(t, "mychannel", extracted)

		// With braces - returned as-is (not validated in non-cluster)
		extracted = broker.extractChannel(false, channelID("test.client.{mychannel}"))
		require.Equal(t, "{mychannel}", extracted)

		extracted = broker.extractChannel(false, channelID("test.client.{5}.mychannel"))
		require.Equal(t, "{5}.mychannel", extracted)
	})
}

func TestRedisBroker_ClusterHashTags_Consistency(t *testing.T) {
	t.Parallel()
	// This test verifies that in cluster mode, channel names always use the same
	// hash tag as their associated keys (history, result cache), ensuring they're
	// in the same Redis Cluster slot. This is required for Lua scripts in serverless
	// Redis (e.g., AWS Elasticache Serverless).

	clusterShard := &RedisShard{
		isCluster: true,
	}

	broker := &RedisBroker{
		config: RedisBrokerConfig{
			Prefix: "centrifuge",
		},
		messagePrefix: "centrifuge.client.",
	}

	channelName := "test-channel"

	// Get the channel ID (used for PUB/SUB)
	channelID := broker.messageChannelID(clusterShard, channelName)
	require.Equal(t, "centrifuge.client.{test-channel}", string(channelID))

	// Get the stream key (used for history)
	streamKey := broker.historyStreamKey(clusterShard, channelName)
	require.Equal(t, "centrifuge.stream.{test-channel}", string(streamKey))

	// Both should have the same hash tag {test-channel}, ensuring they're in the same slot.
	require.Contains(t, string(channelID), "{test-channel}")
	require.Contains(t, string(streamKey), "{test-channel}")
}

func TestRedisBroker_PubSubPartitionHashTag(t *testing.T) {
	t.Parallel()
	t.Run("default scheme returns bare integer", func(t *testing.T) {
		broker := &RedisBroker{
			config: RedisBrokerConfig{NumShardedPubSubPartitions: 16},
		}
		for i := 0; i < 16; i++ {
			require.Equal(t, strconv.Itoa(i), broker.pubSubPartitionHashTag(i))
		}
	})

	t.Run("precomputed scheme returns table tag", func(t *testing.T) {
		tags, err := redispartition.FindTags(16)
		require.NoError(t, err)
		broker := &RedisBroker{
			config:        RedisBrokerConfig{NumShardedPubSubPartitions: 16, UsePrecomputedPartitionTags: true},
			partitionTags: tags,
		}
		for i := 0; i < 16; i++ {
			require.Equal(t, tags[i], broker.pubSubPartitionHashTag(i))
		}
	})
}

// TestRedisBroker_PrecomputedTags_KeyConsistency walks every key/channel
// builder for a sample channel and asserts they all embed the precomputed
// hash tag (not the bare partition index). This locks in that no builder
// regresses to using strconv.Itoa(idx) directly.
func TestRedisBroker_PrecomputedTags_KeyConsistency(t *testing.T) {
	t.Parallel()
	tags, err := redispartition.FindTags(16)
	require.NoError(t, err)

	broker := &RedisBroker{
		config: RedisBrokerConfig{
			Prefix:                      "centrifuge",
			NumShardedPubSubPartitions:  16,
			UsePrecomputedPartitionTags: true,
		},
		messagePrefix: "centrifuge.client.",
		partitionTags: tags,
	}
	clusterShard := &RedisShard{isCluster: true}

	channelName := "my-channel"
	idx := consistentIndex(channelName, 16)
	expectedTag := tags[idx]
	bareIdx := strconv.Itoa(idx)
	wrapped := "{" + expectedTag + "}"

	cases := []struct {
		name string
		got  string
	}{
		{"messageChannelID", string(broker.messageChannelID(clusterShard, channelName))},
		{"resultCacheKey", string(broker.resultCacheKey(clusterShard, channelName, "idem"))},
		{"historyListKey", string(broker.historyListKey(clusterShard, channelName))},
		{"historyStreamKey", string(broker.historyStreamKey(clusterShard, channelName))},
		{"historyMetaKey", string(broker.historyMetaKey(clusterShard, channelName))},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			require.Contains(t, c.got, wrapped, "should embed precomputed tag {%s}", expectedTag)
			// And must NOT contain the bare integer wrapped as a hash tag.
			require.NotContains(t, c.got, "{"+bareIdx+"}", "should not embed bare partition index as hash tag")
		})
	}
}

// TestRedisBroker_UsePrecomputedPartitionTags_ClusterE2E exercises the full
// publish/subscribe path with the precomputed-tag scheme enabled against a
// live Redis Cluster. Requires a 3-node cluster on 7001-7003 with sharded
// PUB/SUB support (Redis 7+); skipped otherwise.
func TestRedisBroker_UsePrecomputedPartitionTags_ClusterE2E(t *testing.T) {
	t.Parallel()
	redisConf := RedisShardConfig{
		ClusterAddresses: []string{"localhost:7001", "localhost:7002", "localhost:7003"},
		IOTimeout:        10 * time.Second,
		ConnectTimeout:   10 * time.Second,
	}

	prefix := getUniquePrefix()

	// Subscriber node.
	node1, _ := New(Config{})
	s1, err := NewRedisShard(node1, redisConf)
	require.NoError(t, err)
	skipIfNoShardedPubSub(t, s1, prefix)

	b1, err := NewRedisBroker(node1, RedisBrokerConfig{
		Prefix:                      prefix,
		Shards:                      []*RedisShard{s1},
		numSubscribeShards:          2,
		NumShardedPubSubPartitions:  16,
		UsePrecomputedPartitionTags: true,
	})
	require.NoError(t, err)
	require.NotNil(t, b1.partitionTags, "partitionTags must be loaded when option is enabled")
	require.Len(t, b1.partitionTags, 16)
	node1.SetBroker(b1)
	defer func() { _ = node1.Shutdown(context.Background()) }()
	defer stopRedisBroker(b1)

	const msgNum = 32 // > 16 so we exercise channels across all partitions
	var numPublications int64
	pubCh := make(chan struct{})
	brokerEventHandler := &testBrokerEventHandler{
		HandleControlFunc: func([]byte) error { return nil },
		HandlePublicationFunc: func(_ string, _ *Publication, _ StreamPosition, _ bool, _ *Publication) error {
			if atomic.AddInt64(&numPublications, 1) == int64(msgNum) {
				close(pubCh)
			}
			return nil
		},
	}
	require.NoError(t, b1.RegisterControlEventHandler(brokerEventHandler))
	require.NoError(t, b1.RegisterEventHandler(brokerEventHandler))

	for i := 0; i < msgNum; i++ {
		require.NoError(t, b1.Subscribe("ch_precomputed_"+strconv.Itoa(i)))
	}

	// Publisher node — separate broker, same configuration.
	node2, _ := New(Config{})
	s2, err := NewRedisShard(node2, redisConf)
	require.NoError(t, err)
	b2, err := NewRedisBroker(node2, RedisBrokerConfig{
		Prefix:                      prefix,
		Shards:                      []*RedisShard{s2},
		numSubscribeShards:          2,
		NumShardedPubSubPartitions:  16,
		UsePrecomputedPartitionTags: true,
	})
	require.NoError(t, err)
	node2.SetBroker(b2)
	require.NoError(t, node2.Run())
	defer func() { _ = node2.Shutdown(context.Background()) }()
	defer stopRedisBroker(b2)

	for i := 0; i < msgNum; i++ {
		_, err = node2.Publish("ch_precomputed_"+strconv.Itoa(i), []byte("payload"))
		require.NoError(t, err)
	}

	select {
	case <-pubCh:
	case <-time.After(5 * time.Second):
		require.Failf(t, "timeout", "received %d / %d publications", atomic.LoadInt64(&numPublications), msgNum)
	}
}

// TestRedisBroker_PartitionSlotInvariant asserts that for any channel, the
// cluster slot of its messageChannelID equals the slot of its partition's
// shard channel (pubSubShardChannelID). Strategies that derive node ownership
// from the partition's hash tag rely on this — if the slots diverged, a
// subscriber and publisher could end up on different nodes for the same
// partition. Run for both tag schemes.
func TestRedisBroker_PartitionSlotInvariant(t *testing.T) {
	t.Parallel()
	clusterShard := &RedisShard{isCluster: true}
	const numPartitions = 16
	const numPsShards = 2
	channels := []string{"alpha", "beta", "user-42", "long-channel-name-with-dashes", "x"}

	check := func(t *testing.T, broker *RedisBroker) {
		t.Helper()
		for _, ch := range channels {
			partIdx := consistentIndex(ch, numPartitions)
			msgID := string(broker.messageChannelID(clusterShard, ch))
			msgSlot := redisSlot(msgID)
			for psShard := 0; psShard < numPsShards; psShard++ {
				shardID := string(broker.pubSubShardChannelID(partIdx, psShard, true))
				shardSlot := redisSlot(shardID)
				require.Equal(t, msgSlot, shardSlot,
					"channel=%q partIdx=%d psShard=%d msgID=%s shardID=%s", ch, partIdx, psShard, msgID, shardID)
			}
		}
	}

	t.Run("default scheme", func(t *testing.T) {
		broker := &RedisBroker{
			config:        RedisBrokerConfig{Prefix: "centrifuge", NumShardedPubSubPartitions: numPartitions},
			messagePrefix: "centrifuge.client.",
			shardChannel:  "centrifuge" + redisPubSubShardChannelSuffix,
		}
		check(t, broker)
	})

	t.Run("precomputed scheme", func(t *testing.T) {
		tags, err := redispartition.FindTags(numPartitions)
		require.NoError(t, err)
		broker := &RedisBroker{
			config: RedisBrokerConfig{
				Prefix:                      "centrifuge",
				NumShardedPubSubPartitions:  numPartitions,
				UsePrecomputedPartitionTags: true,
			},
			messagePrefix: "centrifuge.client.",
			shardChannel:  "centrifuge" + redisPubSubShardChannelSuffix,
			partitionTags: tags,
		}
		check(t, broker)
	})
}

func TestRedisBroker_UsePrecomputedPartitionTags_Validation(t *testing.T) {
	t.Parallel()
	n, err := New(Config{LogHandler: func(LogEntry) {}})
	require.NoError(t, err)

	t.Run("rejects zero partition count", func(t *testing.T) {
		_, err := NewRedisBroker(n, RedisBrokerConfig{
			Shards:                      []*RedisShard{{}},
			UsePrecomputedPartitionTags: true,
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "UsePrecomputedPartitionTags")
		require.Contains(t, err.Error(), "NumShardedPubSubPartitions")
	})

	t.Run("rejects unsupported partition count", func(t *testing.T) {
		_, err := NewRedisBroker(n, RedisBrokerConfig{
			Shards:                      []*RedisShard{{}},
			NumShardedPubSubPartitions:  3,
			UsePrecomputedPartitionTags: true,
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "not precomputed")
	})

	t.Run("rejects partition count above max", func(t *testing.T) {
		_, err := NewRedisBroker(n, RedisBrokerConfig{
			Shards:                      []*RedisShard{{}},
			NumShardedPubSubPartitions:  100,
			UsePrecomputedPartitionTags: true,
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "not precomputed")
	})
}

func TestRedisClusterMultipleChannelsTwoNodes(t *testing.T) {
	t.Parallel()
	redisConf := RedisShardConfig{
		ClusterAddresses: []string{"localhost:7001", "localhost:7002", "localhost:7003"},
		IOTimeout:        10 * time.Second,
		ConnectTimeout:   10 * time.Second,
	}

	prefix := getUniquePrefix()

	// Create first node
	node1, _ := New(Config{})
	s1, err := NewRedisShard(node1, redisConf)
	require.NoError(t, err)
	b1, err := NewRedisBroker(node1, RedisBrokerConfig{
		Prefix: prefix,
		Shards: []*RedisShard{s1},
	})
	require.NoError(t, err)
	node1.SetBroker(b1)
	defer func() { _ = node1.Shutdown(context.Background()) }()
	defer stopRedisBroker(b1)

	// Check if Redis Cluster is available
	result := s1.client.Do(context.Background(), s1.client.B().Ping().Build())
	if result.Error() != nil {
		t.Skip("Redis Cluster not available, skipping test")
	}

	numChannels := 10
	var numPublications int64
	pubCh := make(chan struct{})

	// Track received messages per channel
	receivedChannels := make(map[string]bool)
	var mu sync.Mutex

	brokerEventHandler := &testBrokerEventHandler{
		HandleControlFunc: func(bytes []byte) error {
			return nil
		},
		HandlePublicationFunc: func(ch string, pub *Publication, sp StreamPosition, delta bool, prevPub *Publication) error {
			mu.Lock()
			receivedChannels[ch] = true
			mu.Unlock()

			c := atomic.AddInt64(&numPublications, 1)
			if c == int64(numChannels) {
				close(pubCh)
			}
			return nil
		},
	}
	_ = b1.RegisterControlEventHandler(brokerEventHandler)
	_ = b1.RegisterEventHandler(brokerEventHandler)

	// Subscribe to all channels on node1
	for i := 0; i < numChannels; i++ {
		channelName := "channel" + strconv.Itoa(i)
		require.NoError(t, b1.Subscribe(channelName))
	}

	// Create second node
	node2, _ := New(Config{})
	s2, err := NewRedisShard(node2, redisConf)
	require.NoError(t, err)

	b2, err := NewRedisBroker(node2, RedisBrokerConfig{
		Prefix: prefix,
		Shards: []*RedisShard{s2},
	})
	require.NoError(t, err)
	node2.SetBroker(b2)
	_ = node2.Run()
	defer func() { _ = node2.Shutdown(context.Background()) }()
	defer stopRedisBroker(b2)

	// Publish messages from node2 to all channels
	for i := 0; i < numChannels; i++ {
		channelName := "channel" + strconv.Itoa(i)
		_, err = node2.Publish(channelName, []byte("message"+strconv.Itoa(i)))
		require.NoError(t, err)
	}

	// Wait for all publications to be received
	select {
	case <-pubCh:
		// Success - verify all channels received messages
		mu.Lock()
		defer mu.Unlock()
		require.Equal(t, numChannels, len(receivedChannels), "Not all channels received messages")
		for i := 0; i < numChannels; i++ {
			channelName := "channel" + strconv.Itoa(i)
			require.True(t, receivedChannels[channelName], "Channel %s did not receive message", channelName)
		}
	case <-time.After(5 * time.Second):
		mu.Lock()
		defer mu.Unlock()
		require.Fail(t, "timeout waiting for PUB/SUB messages, received %d out of %d", len(receivedChannels), numChannels)
	}
}

// TestSharedPollPublish_CrossNodeDelivery_TwoNodes proves end-to-end
// that SharedPollPublish on one node reaches subscribers tracking the
// key on a different node. This is the contract the publish() refactor
// guarantees: routing is a function of PublishEnabled, not local
// subscriber state, so a publisher node that has never tracked the key
// still delivers via the broker.
//
// Setup: two Nodes (node1, node2) share a Redis broker. node1's client
// subscribes + tracks key1 — its broker.Subscribe registers node1's
// callback for the key-scoped channel. node2 has no tracks, no broker
// subscription for that key. node2 calls SharedPollPublish; the broker
// fans it out to subscribed nodes, node1 receives via its callback,
// and node1's client gets the publication on its transport sink.
//
// Pre-fix: node2's publish() would read its own brokerSubChans (empty
// for key1, since node2 never tracked it), fall back to
// handlePublishedData locally, and silently no-op. node1's client
// would never see the publication.
func TestSharedPollPublish_CrossNodeDelivery_TwoNodes(t *testing.T) {
	t.Parallel()
	for _, tt := range excludeNoHistoryClusterTests(noHistoryRedisTests) {
		t.Run(tt.Name, func(t *testing.T) {
			redisConf := testSingleRedisConf(tt.Port)
			prefix := getUniquePrefix()

			pollOpts := SharedPollChannelOptions{
				Mode:                 SharedPollModeVersioned,
				RefreshInterval:      30 * time.Second,
				RefreshBatchSize:     100,
				MaxKeysPerConnection: 100,
				PublishEnabled:       true,
			}
			pollHandler := func(ctx context.Context, event SharedPollEvent) (SharedPollResult, error) {
				return SharedPollResult{}, nil
			}
			cfg := Config{
				LogLevel:   LogLevelTrace,
				LogHandler: func(entry LogEntry) {},
				SharedPoll: SharedPollConfig{
					GetSharedPollChannelOptions: func(channel string) (SharedPollChannelOptions, bool) {
						return pollOpts, true
					},
				},
			}

			// Subscriber node: hosts the client tracking key1.
			node1, err := New(cfg)
			require.NoError(t, err)
			node1.OnSharedPoll(pollHandler)
			setupSharedPollHandlers(node1)
			shard1, err := NewRedisShard(node1, redisConf)
			require.NoError(t, err)
			b1, err := NewRedisBroker(node1, RedisBrokerConfig{
				Prefix: prefix,
				Shards: []*RedisShard{shard1},
			})
			require.NoError(t, err)
			node1.SetBroker(b1)
			require.NoError(t, node1.Run())
			addCleanup(t, func() { _ = node1.Shutdown(context.Background()) })
			addCleanup(t, func() { stopRedisBroker(b1) })

			// Publisher node: never tracks the key, only calls SharedPollPublish.
			node2, err := New(cfg)
			require.NoError(t, err)
			node2.OnSharedPoll(pollHandler)
			setupSharedPollHandlers(node2)
			shard2, err := NewRedisShard(node2, redisConf)
			require.NoError(t, err)
			b2, err := NewRedisBroker(node2, RedisBrokerConfig{
				Prefix: prefix,
				Shards: []*RedisShard{shard2},
			})
			require.NoError(t, err)
			node2.SetBroker(b2)
			require.NoError(t, node2.Run())
			addCleanup(t, func() { _ = node2.Shutdown(context.Background()) })
			addCleanup(t, func() { stopRedisBroker(b2) })

			// Connect a client to node1 with a sink-backed transport so we
			// can observe publications.
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			transport := newTestTransport(cancel)
			transport.setProtocolVersion(ProtocolVersion2)
			transport.setProtocolType(ProtocolTypeProtobuf)
			sink := make(chan []byte, 100)
			transport.sink = sink
			credCtx := SetCredentials(ctx, &Credentials{UserID: "user1"})
			client, err := newClient(t, credCtx, node1, transport)
			require.NoError(t, err)
			connectClientV2(t, client)

			channel := "test:xnode_" + prefix
			subscribeSharedPollClient(t, client, channel)
			trackSharedPollClient(t, client, channel, []*protocol.KeyedItem{
				{Key: "key1", Version: 0},
			})

			// Wait until node1 has the broker subscription for key1 — this
			// is what makes node1's broker callback actually fire for
			// publications on the key-scoped channel.
			require.Eventually(t, func() bool {
				keyCh := sharedPollKeyChannel(channel, "key1")
				node1.sharedPollManager.brokerSubMu.RLock()
				defer node1.sharedPollManager.brokerSubMu.RUnlock()
				_, ok := node1.sharedPollManager.brokerSubChans[keyCh]
				return ok
			}, 5*time.Second, 25*time.Millisecond,
				"node1 must have registered a broker subscription for key1 before the cross-node publish")

			// Confirm node2 has no local state / broker subscription for
			// key1 — the property we're testing depends on the publisher
			// node NOT having tracked the key.
			node2.sharedPollManager.mu.RLock()
			_, n2HasChannel := node2.sharedPollManager.channels[channel]
			node2.sharedPollManager.mu.RUnlock()
			require.False(t, n2HasChannel,
				"node2 must not have shared-poll channel state for this channel")
			node2.sharedPollManager.brokerSubMu.RLock()
			_, n2HasKey := node2.sharedPollManager.brokerSubChans[sharedPollKeyChannel(channel, "key1")]
			node2.sharedPollManager.brokerSubMu.RUnlock()
			require.False(t, n2HasKey,
				"node2 must not have a broker subscription for key1")

			// Drain any earlier messages (connect reply, subscribe reply,
			// initial cold-key auto-poll, etc.) so we read only the
			// cross-node publication below.
		drainPre:
			for {
				select {
				case <-sink:
				case <-time.After(50 * time.Millisecond):
					break drainPre
				}
			}

			// Cross-node publish from node2.
			payload := []byte(`"hello-from-node2"`)
			require.NoError(t, node2.SharedPollPublish(
				context.Background(), channel, "key1", 100, "", payload,
			))

			// node1's client must receive the publication on its transport.
			deadline := time.After(5 * time.Second)
			received := false
		recv:
			for !received {
				select {
				case msg := <-sink:
					reply := &protocol.Reply{}
					if err := reply.UnmarshalCF(msg); err != nil {
						continue
					}
					if reply.Push == nil || reply.Push.Pub == nil {
						continue
					}
					pub := reply.Push.Pub
					if pub.Key != "key1" {
						continue
					}
					if !strings.Contains(string(pub.Data), "hello-from-node2") {
						continue
					}
					require.EqualValues(t, 100, pub.Version)
					received = true
				case <-deadline:
					break recv
				}
			}
			require.True(t, received,
				"BUG: node1's subscriber did not receive the publication that "+
					"node2 published cross-node. publish() must route through "+
					"the broker on PublishEnabled channels regardless of whether "+
					"node2 has locally tracked the key.")
		})
	}
}

// TestNewRedisBrokerErrors covers input-validation branches in NewRedisBroker.
// These tests don't actually connect to Redis since the failures occur before any
// connection attempt, but they live with the rest of the integration-tagged tests
// for this type to keep all RedisBroker tests together.
func TestNewRedisBrokerErrors(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	// Empty shards.
	_, err := NewRedisBroker(node, RedisBrokerConfig{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "no Redis shards")

	// SubscribeOnReplica without replica client.
	_, err = NewRedisBroker(node, RedisBrokerConfig{
		Shards:             []*RedisShard{{}},
		SubscribeOnReplica: true,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "SubscribeOnReplica")

	// NumShardedPubSubPartitions > 0 without cluster.
	_, err = NewRedisBroker(node, RedisBrokerConfig{
		Shards:                     []*RedisShard{{}},
		NumShardedPubSubPartitions: 2,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "sharded PUB/SUB")
}

// TestRedisBrokerHistoryEmptyChannel verifies History returns empty publications
// and a stream position for a channel that has no publications. This drives the
// historyStream/historyList read paths against a not-yet-existing channel — a
// common edge case for new subscriptions.
func TestRedisBrokerHistoryEmptyChannel(t *testing.T) {
	t.Parallel()
	node := testNode(t)
	broker := newTestRedisBroker(t, node, true, false, 6379)
	defer func() { _ = node.Shutdown(context.Background()) }()

	channel := "empty-history-" + randString(4)
	pubs, sp, err := broker.History(context.Background(), channel, HistoryOptions{
		Filter:  HistoryFilter{Limit: -1},
		MetaTTL: 5 * time.Minute,
	})
	require.NoError(t, err)
	require.Empty(t, pubs)
	require.NotEmpty(t, sp.Epoch)
}

// TestRedisBrokerIdempotentPublishDuringSlotMigration checks an idempotent
// publication with sharded PUB/SUB fails while the slot of its partition
// migrates, rather than being reported a success nobody received.
//
// The node owning a migrating slot does not have a result key still to be
// written, so Redis sends the call to the node importing the slot, and a call
// naming only the result key ran there: it published where the channel has no
// subscribers and remembered the result, so a retry with the same key was
// suppressed too.
//
// The slot is only marked as migrating, no key moves, and it is made stable
// again at the end.
func TestRedisBrokerIdempotentPublishDuringSlotMigration(t *testing.T) {
	node := testNode(t)
	defer func() { _ = node.Shutdown(context.Background()) }()
	s, err := NewRedisShard(node, RedisShardConfig{
		ClusterAddresses: []string{"localhost:7001", "localhost:7002", "localhost:7003"},
		IOTimeout:        10 * time.Second,
		ConnectTimeout:   10 * time.Second,
	})
	require.NoError(t, err)
	// One partition, so the channel and its result key share the one slot
	// which migrates.
	b, err := NewRedisBroker(node, RedisBrokerConfig{
		Prefix: getUniquePrefix(), Shards: []*RedisShard{s}, NumShardedPubSubPartitions: 1,
	})
	require.NoError(t, err)
	var mu sync.Mutex
	var got []string
	require.NoError(t, b.RegisterEventHandler(&testBrokerEventHandler{
		HandlePublicationFunc: func(ch string, pub *Publication, _ StreamPosition, _ bool, _ *Publication) error {
			mu.Lock()
			got = append(got, string(pub.Data))
			mu.Unlock()
			return nil
		},
	}))
	defer stopRedisBroker(b)

	result := s.client.Do(context.Background(), s.client.B().Spublish().Channel(getUniquePrefix()+"._").Message("").Build())
	if result.Error() != nil && strings.Contains(result.Error().Error(), "unknown command") {
		t.Skip("sharded PUB/SUB not supported by this Redis version")
	}
	require.NoError(t, result.Error())

	require.NoError(t, b.Subscribe("idem"))
	// Probes only wait for the subscription, and one still in flight may
	// arrive later, so they are left out.
	received := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.DeleteFunc(slices.Clone(got), func(data string) bool { return data == "probe" })
	}
	require.Eventually(t, func() bool {
		_, err := b.Publish(context.Background(), "idem", []byte("probe"), PublishOptions{})
		require.NoError(t, err)
		mu.Lock()
		defer mu.Unlock()
		return len(got) > 0
	}, 10*time.Second, 100*time.Millisecond, "the subscription never started delivering")

	// Find the node owning the slot, and another to migrate it to. A node
	// answers MOVED for a key of a slot it does not own.
	ctx := context.Background()
	resultKey := string(b.resultCacheKey(s, "idem", "key"))
	var src, dst rueidis.Client
	for _, c := range s.client.Nodes() {
		err := c.Do(ctx, c.B().Get().Key(resultKey).Build()).Error()
		if err == nil || rueidis.IsRedisNil(err) {
			src = c
		} else if redisErr, ok := rueidis.IsRedisErr(err); ok {
			_, moved := redisErr.IsMoved()
			require.True(t, moved, "unexpected error: %v", err)
			if dst == nil {
				dst = c
			}
		} else {
			require.NoError(t, err)
		}
	}
	require.NotNil(t, src, "no node owns the slot")
	require.NotNil(t, dst, "the cluster has a single node")
	slot, err := src.Do(ctx, src.B().ClusterKeyslot().Key(resultKey).Build()).AsInt64()
	require.NoError(t, err)
	srcID, err := src.Do(ctx, src.B().ClusterMyid().Build()).ToString()
	require.NoError(t, err)
	dstID, err := dst.Do(ctx, dst.B().ClusterMyid().Build()).ToString()
	require.NoError(t, err)
	setSlot := func(c rueidis.Client, args ...string) {
		t.Helper()
		cmd := append([]string{"CLUSTER", "SETSLOT", strconv.FormatInt(slot, 10)}, args...)
		require.NoError(t, c.Do(ctx, c.B().Arbitrary(cmd...).Build()).Error())
	}
	setSlot(dst, "IMPORTING", srcID)
	setSlot(src, "MIGRATING", dstID)
	stable := func() {
		setSlot(src, "STABLE")
		setSlot(dst, "STABLE")
	}
	defer stable()

	opts := PublishOptions{IdempotencyKey: "key"}
	_, err = b.Publish(context.Background(), "idem", []byte("during"), opts)
	require.Error(t, err, "a publication during the migration must fail rather than be lost")
	require.Contains(t, err.Error(), "TRYAGAIN")

	// Nothing ran, so nothing was remembered: once the slot is stable the
	// same idempotency key publishes.
	stable()
	res, err := b.Publish(context.Background(), "idem", []byte("after"), opts)
	require.NoError(t, err)
	require.False(t, res.Suppressed, "the failed publication must not have been remembered")
	res, err = b.Publish(context.Background(), "idem", []byte("again"), opts)
	require.NoError(t, err)
	require.True(t, res.Suppressed)
	require.Eventually(t, func() bool { return len(received()) > 0 }, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, []string{"after"}, received())
}

// TestRedisRejectsChannelStartingWithBrace checks the Redis broker (without
// sharded PUB/SUB) and presence manager in Redis Cluster refuse a channel whose
// name starts with "}", with a bad request error.
//
// Their keys carry the channel as a hash tag, and for such a name the tag is
// empty, so Redis put one channel's keys in different slots and building a
// call which uses several of them panicked.
func TestRedisRejectsChannelStartingWithBrace(t *testing.T) {
	// A node each: the helpers run the node they are given, and a node runs once.
	newNode := func() *Node {
		node := testNode(t)
		addCleanup(t, func() { _ = node.Shutdown(context.Background()) })
		return node
	}
	b := NewTestRedisBrokerCluster(t, newNode(), getUniquePrefix(), true, 7001)
	defer stopRedisBroker(b)
	require.False(t, b.useShardedPubSub(b.shards[0].shard))
	pm := NewTestRedisPresenceManagerClusterWithPrefix(t, newNode(), getUniquePrefix(), false, 7001)
	defer stopRedisPresenceManager(pm)

	const ch = "}x"
	history := PublishOptions{HistorySize: 10, HistoryTTL: time.Minute}
	calls := map[string]func() error{
		"Publish": func() error {
			_, err := b.Publish(context.Background(), ch, []byte("{}"), PublishOptions{})
			return err
		},
		"Publish history": func() error { _, err := b.Publish(context.Background(), ch, []byte("{}"), history); return err },
		"Subscribe":       func() error { return b.Subscribe(ch) },
		"Subscribe many":  func() error { return b.Subscribe("fine", ch) },
		"History":         func() error { _, _, err := b.History(context.Background(), ch, HistoryOptions{}); return err },
		"RemoveHistory":   func() error { return b.RemoveHistory(context.Background(), ch) },
		"AddPresence": func() error {
			_, err := pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: "uid"}, AddPresenceOptions{EmitJoin: true})
			return err
		},
		"AddPresence join only": func() error {
			_, err := pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: "uid"}, AddPresenceOptions{EmitJoin: true, SkipStore: true})
			return err
		},
		"RemovePresence": func() error {
			_, err := pm.RemovePresence(context.Background(), ch, &ClientInfo{ClientID: "uid"}, RemovePresenceOptions{EmitLeave: true})
			return err
		},
		"PresenceSubscribe": func() error { return pm.Subscribe(ch) },
		"Presence":          func() error { _, err := presenceAll(pm, ch); return err },
		"PresenceStats":     func() error { _, err := pm.PresenceStats(context.Background(), ch); return err },
	}
	for name, call := range calls {
		err := call()
		require.ErrorIs(t, err, errRedisUnsupportedChannel, name)
		var clientErr *Error
		require.ErrorAs(t, err, &clientErr, name)
		require.Equal(t, ErrorBadRequest.Code, clientErr.Code, name)
	}
}

// TestRedisSingleChannelStartingWithBrace checks a channel whose name starts
// with "}" keeps working outside Redis Cluster, where keys have no slots.
func TestRedisSingleChannelStartingWithBrace(t *testing.T) {
	node := testNode(t)
	defer func() { _ = node.Shutdown(context.Background()) }()
	b := newTestRedisBroker(t, node, true, false, 6379)
	defer stopRedisBroker(b)

	const ch = "}x"
	res, err := b.Publish(context.Background(), ch, []byte("{}"), PublishOptions{HistorySize: 10, HistoryTTL: time.Minute})
	require.NoError(t, err)
	pubs, sp, err := b.History(context.Background(), ch, HistoryOptions{Filter: HistoryFilter{Limit: -1}})
	require.NoError(t, err)
	require.Len(t, pubs, 1)
	require.Equal(t, res.StreamPosition, sp)
}

// TestRedisShardedChannelStartingWithBrace checks a channel whose name starts
// with "}" keeps working with sharded PUB/SUB, whose keys are tagged by
// partition rather than by channel.
func TestRedisShardedChannelStartingWithBrace(t *testing.T) {
	node := testNode(t)
	defer func() { _ = node.Shutdown(context.Background()) }()
	s, err := NewRedisShard(node, RedisShardConfig{
		ClusterAddresses: []string{"localhost:7001", "localhost:7002", "localhost:7003"},
		IOTimeout:        10 * time.Second,
	})
	require.NoError(t, err)
	b, err := NewRedisBroker(node, RedisBrokerConfig{
		Prefix: getUniquePrefix(), Shards: []*RedisShard{s}, NumShardedPubSubPartitions: 4,
	})
	require.NoError(t, err)
	require.NoError(t, b.RegisterEventHandler(&testBrokerEventHandler{}))
	defer stopRedisBroker(b)

	const ch = "}x"
	res, err := b.Publish(context.Background(), ch, []byte("{}"), PublishOptions{HistorySize: 10, HistoryTTL: time.Minute})
	require.NoError(t, err)
	pubs, sp, err := b.History(context.Background(), ch, HistoryOptions{Filter: HistoryFilter{Limit: -1}})
	require.NoError(t, err)
	require.Len(t, pubs, 1)
	require.Equal(t, res.StreamPosition, sp)
}

// TestRedisClusterChannelWithBraceInside checks a "}" further into a channel
// name still works in Redis Cluster: the hash tag stops at it, the same way
// for every key of the channel, so they still share a slot.
func TestRedisClusterChannelWithBraceInside(t *testing.T) {
	// A node each: the helpers run the node they are given, and a node runs once.
	brokerNode, presenceNode := testNode(t), testNode(t)
	defer func() { _ = brokerNode.Shutdown(context.Background()) }()
	defer func() { _ = presenceNode.Shutdown(context.Background()) }()
	b := NewTestRedisBrokerCluster(t, brokerNode, getUniquePrefix(), true, 7001)
	defer stopRedisBroker(b)
	pm := NewTestRedisPresenceManagerClusterWithPrefix(t, presenceNode, getUniquePrefix(), false, 7001)
	defer stopRedisPresenceManager(pm)

	const ch = "a}b"
	res, err := b.Publish(context.Background(), ch, []byte("{}"), PublishOptions{HistorySize: 10, HistoryTTL: time.Minute})
	require.NoError(t, err)
	pubs, sp, err := b.History(context.Background(), ch, HistoryOptions{Filter: HistoryFilter{Limit: -1}})
	require.NoError(t, err)
	require.Len(t, pubs, 1)
	require.Equal(t, res.StreamPosition, sp)
	_, err = pm.AddPresence(context.Background(), ch, &ClientInfo{ClientID: "uid"}, AddPresenceOptions{})
	require.NoError(t, err)
	presence, err := presenceAll(pm, ch)
	require.NoError(t, err)
	require.Len(t, presence, 1)
}
