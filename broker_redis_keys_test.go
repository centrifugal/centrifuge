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
	parts := []string{"a", "a}", "meta", "4", "result", ""}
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

// Names of keys and PUB/SUB channels are those of v0.40.1, but for the channels and the
// idempotency keys which could share a key with others.
func TestRedisKeyNames(t *testing.T) {
	single, cluster := &RedisShard{}, &RedisShard{isCluster: true}
	streams := &RedisBroker{config: RedisBrokerConfig{Prefix: "p"}}
	lists := &RedisBroker{config: RedisBrokerConfig{Prefix: "p", UseLists: true}}
	partitioned := &RedisBroker{config: RedisBrokerConfig{Prefix: "p", NumShardedPubSubPartitions: 1}}
	maps := &RedisMapBroker{conf: RedisMapBrokerConfig{Prefix: "p", NumShardedPubSubPartitions: 1}}

	require.Equal(t, ".client.", redisClientChannelPrefix)
	require.Equal(t, ".shard", redisPubSubShardChannelSuffix)
	for _, tt := range []struct {
		expected string
		key      string
	}{
		{"p.stream.room", string(streams.historyStreamKey(single, "room"))},
		{"p.stream.metaroom", string(streams.historyStreamKey(single, "metaroom"))},
		{"p.stream.meta.room", string(streams.historyMetaKey(single, "room"))},
		{"p.result.room.key", string(streams.resultCacheKey(single, "room", "key"))},
		{"p.list.room", string(lists.historyListKey(single, "room"))},
		{"p.list.meta.room", string(lists.historyMetaKey(single, "room"))},
		{"p.stream.{room}", string(streams.historyStreamKey(cluster, "room"))},
		{"p.stream.{meta.room}", string(streams.historyStreamKey(cluster, "meta.room"))},
		{"p.list.{meta.room}", string(lists.historyListKey(cluster, "meta.room"))},
		{"p.result.{room}.key", string(streams.resultCacheKey(cluster, "room", "key"))},
		{"p.result.{room}.a.b", string(streams.resultCacheKey(cluster, "room", "a.b"))},
		{"p.stream.{0}.meta.room", string(partitioned.historyStreamKey(cluster, "meta.room"))},
		{"p:stream:room", maps.streamKey(single, "room")},
		{"p:meta:room", maps.metaKey(single, "room")},
		{"p:state:room", maps.stateHashKey(single, "room")},
		{"p:state:order:room", maps.stateOrderKey(single, "room")},
		{"p:state:expire:room", maps.stateExpireKey(single, "room")},
		{"p:state:meta:room", maps.stateMetaKey(single, "room")},
		{"p:state:{0}.order:room", maps.stateHashKey(cluster, "order:room")},
		{"p:cleanup:channels", maps.cleanupRegistrationKeyForChannel(single, "room")},
		{"p.result.room.key", maps.resultCacheKey(single, "room", "key")},

		// New names.
		{"p.streams.data.meta.room", string(streams.historyStreamKey(single, "meta.room"))},
		{"p.streams.meta.meta.room", string(streams.historyMetaKey(single, "meta.room"))},
		{"p.lists.data.meta.room", string(lists.historyListKey(single, "meta.room"))},
		{"p.lists.meta.meta.room", string(lists.historyMetaKey(single, "meta.room"))},
		{"p.streams.idempotency.4.room.a.b", string(streams.resultCacheKey(single, "room", "a.b"))},
		{"p.streams.idempotency.4.{room}.a}.b", string(streams.resultCacheKey(cluster, "room", "a}.b"))},
		{"p.streams.idempotency.4.{0}.room.a.b", string(partitioned.resultCacheKey(cluster, "room", "a.b"))},
		{"p.maps.state.order:room", maps.stateHashKey(single, "order:room")},
		{"p.maps.state_order.order:room", maps.stateOrderKey(single, "order:room")},
		{"p.maps.meta.meta:room", maps.metaKey(single, "meta:room")},
		{"p.maps.stream.expire:room", maps.streamKey(single, "expire:room")},
		{"p.maps.state_tags.expire:room", maps.tagsKey(single, "expire:room")},
		{"p.maps.idempotency.4.room.a.b", maps.resultCacheKey(single, "room", "a.b")},
		{"p.maps.idempotency.4.{0}.room.a.b", maps.resultCacheKey(cluster, "room", "a.b")},
	} {
		require.Equal(t, tt.expected, tt.key)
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
