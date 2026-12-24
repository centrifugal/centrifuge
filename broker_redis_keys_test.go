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
				// A key of the previous version, of a channel with any name.
				require.NotRegexp(t, `^p(\.(stream|list|result)\.|:)`, string(key))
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
	require.Equal(t, "p.streams.data.room", string(streams.historyStreamKey(single, "room")))
	require.Equal(t, "p.streams.meta.room", string(streams.historyMetaKey(single, "room")))
	require.Equal(t, "p.streams.idempotency.4.room.key", string(streams.resultCacheKey(single, "room", "key")))
	require.Equal(t, "p.streams.data.{room}", string(streams.historyStreamKey(cluster, "room")))
	require.Equal(t, ".streams.pubsub.", redisMessageChannelPrefix)
	require.Equal(t, "p.streams.idempotency.4.{room}.key", string(streams.resultCacheKey(cluster, "room", "key")))
	lists := &RedisBroker{config: RedisBrokerConfig{Prefix: "p", UseLists: true}}
	require.Equal(t, "p.lists.data.room", string(lists.historyListKey(single, "room")))
	require.Equal(t, "p.lists.meta.room", string(lists.historyMetaKey(single, "room")))
	maps := &RedisMapBroker{conf: RedisMapBrokerConfig{Prefix: "p"}}
	require.Equal(t, "p.maps.state.room", maps.stateHashKey(single, "room"))
	require.Equal(t, "p.maps.meta.room", maps.metaKey(single, "room"))
	require.Equal(t, "p.maps.idempotency.4.room.key", maps.resultCacheKey(single, "room", "key"))
	require.Equal(t, "p.maps.cleanup", maps.cleanupRegistrationKeyForChannel(single, "room"))
	partitioned := &RedisBroker{config: RedisBrokerConfig{Prefix: "p", NumShardedPubSubPartitions: 1}}
	require.Equal(t, "p.streams.meta.{0}.room", string(partitioned.historyMetaKey(cluster, "room")))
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
	require.Equal(t, "p.streams.pubsub.room", string(streams.messageChannelID(shard, "room")))
	require.Equal(t, "p.maps.pubsub.room", maps.messageChannelID(shard, "room"))
	require.Equal(t, "p.streams.shard", streams.shardChannel)
	require.Equal(t, "p.maps.shard", maps.shardChannel)
}

// The history left by v0.40.1 is not the one of another channel.
func TestRedisBrokerPreviousVersionKeys(t *testing.T) {
	for _, tt := range historyRedisTests {
		if tt.UseCluster {
			continue
		}
		t.Run(tt.Name, func(t *testing.T) {
			node := testNode(t)
			broker := newTestRedisBroker(t, node, tt.UseStreams, tt.UseCluster, tt.Port)
			defer func() { _ = node.Shutdown(t.Context()) }()
			defer stopRedisBroker(broker)
			client := broker.shards[0].shard.client
			room := randomChannel("room")
			for _, ch := range []string{"data." + room, "meta." + room} {
				var res error
				if tt.UseStreams {
					res = client.Do(t.Context(), client.B().Xadd().Key(broker.config.Prefix+".stream."+ch).Id("5-0").FieldValue().FieldValue("d", ch).Build()).Error()
				} else {
					res = client.Do(t.Context(), client.B().Lpush().Key(broker.config.Prefix+".list."+ch).Element(ch).Build()).Error()
				}
				require.NoError(t, res)
			}
			for i := range 6 {
				res, err := broker.Publish(t.Context(), room, []byte("room"), PublishOptions{HistorySize: 10, HistoryTTL: time.Minute})
				require.NoError(t, err)
				require.Equal(t, uint64(i+1), res.Offset)
			}
			pubs, _, err := broker.History(t.Context(), room, HistoryOptions{Filter: HistoryFilter{Limit: -1}})
			require.NoError(t, err)
			require.Len(t, pubs, 6)
			for _, pub := range pubs {
				require.Equal(t, "room", string(pub.Data))
			}
		})
	}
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
