//go:build integration

package centrifuge

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Channels and idempotency keys, whatever their names are, don't share Redis keys.
func TestRedisBrokerKeysDiffer(t *testing.T) {
	parts := []string{"a", "b", "meta", "4", "result", ""}
	var names []string
	for _, x := range parts {
		names = append(names, x)
		for _, y := range parts {
			names = append(names, x+"."+y)
			for _, z := range parts {
				names = append(names, x+"."+y+"."+z)
			}
		}
	}
	for _, useLists := range []bool{false, true} {
		for _, tt := range []struct {
			cluster    bool
			partitions int
		}{{false, 0}, {true, 0}, {true, 2}} {
			broker := &RedisBroker{config: RedisBrokerConfig{Prefix: "p", UseLists: useLists, NumShardedPubSubPartitions: tt.partitions}}
			shard := &RedisShard{isCluster: tt.cluster}
			owners := map[channelID]string{}
			add := func(key channelID, owner string) {
				if prev, ok := owners[key]; ok && prev != owner {
					require.Fail(t, "shared key", "%s: %s and %s", key, prev, owner)
				}
				owners[key] = owner
			}
			for _, ch := range names {
				history := broker.historyStreamKey(shard, ch)
				if useLists {
					history = broker.historyListKey(shard, ch)
				}
				add(history, fmt.Sprintf("history of %q", ch))
				add(broker.historyMetaKey(shard, ch), fmt.Sprintf("meta of %q", ch))
				for _, key := range names {
					add(broker.resultCacheKey(shard, ch, key), fmt.Sprintf("result of %q in %q", key, ch))
				}
			}
		}
	}
}

func TestRedisKeyNames(t *testing.T) {
	single, cluster := &RedisShard{}, &RedisShard{isCluster: true}
	streams := &RedisBroker{config: RedisBrokerConfig{Prefix: "p"}}
	require.Equal(t, "p.stream.data.room", string(streams.historyStreamKey(single, "room")))
	require.Equal(t, "p.stream.meta.room", string(streams.historyMetaKey(single, "room")))
	require.Equal(t, "p.stream.idempotency.4.room.key", string(streams.resultCacheKey(single, "room", "key")))
	require.Equal(t, "p.stream.data.{room}", string(streams.historyStreamKey(cluster, "room")))
	require.Equal(t, ".stream.pubsub.", redisMessageChannelPrefix)
	require.Equal(t, "p.stream.idempotency.4.{room}.key", string(streams.resultCacheKey(cluster, "room", "key")))
	lists := &RedisBroker{config: RedisBrokerConfig{Prefix: "p", UseLists: true}}
	require.Equal(t, "p.list.data.room", string(lists.historyListKey(single, "room")))
	require.Equal(t, "p.list.meta.room", string(lists.historyMetaKey(single, "room")))
	maps := &RedisMapBroker{conf: RedisMapBrokerConfig{Prefix: "p"}}
	require.Equal(t, "p.map.state.room", maps.stateHashKey(single, "room"))
	require.Equal(t, "p.map.meta.room", maps.metaKey(single, "room"))
	require.Equal(t, "p.map.idempotency.4.room.key", maps.resultCacheKey(single, "room", "key"))
	require.Equal(t, "p.map.cleanup", maps.cleanupRegistrationKeyForChannel(single, "room"))
	partitioned := &RedisBroker{config: RedisBrokerConfig{Prefix: "p", NumShardedPubSubPartitions: 1}}
	require.Equal(t, "p.stream.meta.{0}.room", string(partitioned.historyMetaKey(cluster, "room")))
}

// Channels of RedisBroker and RedisMapBroker with one prefix don't share PUB/SUB.
func TestRedisStreamsAndMapsPubSubDiffer(t *testing.T) {
	node := testNode(t)
	defer func() { _ = node.Shutdown(t.Context()) }()
	shard, err := NewRedisShard(node, testSingleRedisConf(6379))
	require.NoError(t, err)
	streams, err := NewRedisBroker(node, RedisBrokerConfig{Prefix: "p", Shards: []*RedisShard{shard}})
	require.NoError(t, err)
	maps, err := NewRedisMapBroker(node, RedisMapBrokerConfig{Prefix: "p", Shards: []*RedisShard{shard}})
	require.NoError(t, err)
	require.Equal(t, "p.stream.pubsub.room", string(streams.messageChannelID(shard, "room")))
	require.Equal(t, "p.map.pubsub.room", maps.messageChannelID(shard, "room"))
	require.Equal(t, "p.stream.shard", streams.shardChannel)
	require.Equal(t, "p.map.shard", maps.shardChannel)
}

func TestRedisBrokerChannelsWithSimilarNames(t *testing.T) {
	for _, tt := range historyRedisTests {
		t.Run(tt.Name, func(t *testing.T) {
			node := testNode(t)
			broker := newTestRedisBroker(t, node, tt.UseStreams, tt.UseCluster, tt.Port)
			defer func() { _ = node.Shutdown(t.Context()) }()
			defer stopRedisBroker(broker)
			room := randomChannel("room")
			channels := []string{room, "meta." + room, "meta.meta." + room}
			opts := PublishOptions{HistorySize: 10, HistoryTTL: time.Minute}
			for range 2 {
				for _, ch := range channels {
					_, err := broker.Publish(t.Context(), ch, []byte(ch), opts)
					require.NoError(t, err, ch)
				}
			}
			for _, ch := range channels {
				pubs, pos, err := broker.History(t.Context(), ch, HistoryOptions{Filter: HistoryFilter{Limit: -1}})
				require.NoError(t, err, ch)
				require.Len(t, pubs, 2, ch)
				require.Equal(t, ch, string(pubs[0].Data))
				require.Equal(t, uint64(2), pos.Offset)
				require.NoError(t, broker.RemoveHistory(t.Context(), ch))
			}

			// "x.b" with "c" is not "x" with "b.c".
			opts.IdempotencyKey = "c"
			res, err := broker.Publish(t.Context(), room+".b", []byte("1"), opts)
			require.NoError(t, err)
			require.False(t, res.Suppressed)
			opts.IdempotencyKey = "b.c"
			for _, suppressed := range []bool{false, true} {
				res, err = broker.Publish(t.Context(), room, []byte("2"), opts)
				require.NoError(t, err)
				require.Equal(t, suppressed, res.Suppressed)
			}
		})
	}
}
