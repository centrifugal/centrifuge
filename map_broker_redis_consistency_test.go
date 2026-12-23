//go:build integration

package centrifuge

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/centrifugal/protocol"
	"github.com/stretchr/testify/require"
)

func TestRedisMapBroker_PrevTagsAndRemovedVersions(t *testing.T) {
	runMapBrokerTest(t, func(t *testing.T, mb redisMapBrokerFactory) {
		node, _ := New(Config{})
		broker := mb.make(t, node)
		testMapBrokerPrevTags(t, broker, randomChannel("prev_tags"))
		ch := randomChannel("removed_versions")
		testMapBrokerRemovedVersions(t, broker, ch)

		// An expired version is forgotten, and dropped by later removals.
		ctx := context.Background()
		_, err := broker.Remove(ctx, ch, "x", MapRemoveOptions{Version: 5})
		require.NoError(t, err)
		_, err = broker.Remove(ctx, ch, "y", MapRemoveOptions{Version: 5})
		require.NoError(t, err)
		s := broker.getShard(ch).shard
		hash, order := broker.removedKey(s, ch), broker.removedOrderKey(s, ch)
		past := time.Now().Add(-time.Second).UnixMilli()
		for _, key := range []string{"x", "y"} {
			require.NoError(t, s.client.Do(ctx, s.client.B().Zadd().Key(order).ScoreMember().ScoreMember(float64(past), key).Build()).Error())
			require.NoError(t, s.client.Do(ctx, s.client.B().Hset().Key(hash).FieldValue().FieldValue(key, strconv.FormatInt(past, 10)+":5:").Build()).Error())
		}
		res, err := broker.Publish(ctx, ch, "x", MapPublishOptions{Data: []byte(`1`), Version: 1})
		require.NoError(t, err)
		require.False(t, res.Suppressed)
		_, err = broker.Remove(ctx, ch, "z", MapRemoveOptions{Version: 5})
		require.NoError(t, err)
		members, err := s.client.Do(ctx, s.client.B().Zrange().Key(order).Min("0").Max("-1").Build()).AsStrSlice()
		require.NoError(t, err)
		require.Equal(t, []string{"z"}, members)
		fields, err := s.client.Do(ctx, s.client.B().Hkeys().Key(hash).Build()).AsStrSlice()
		require.NoError(t, err)
		require.Equal(t, []string{"z"}, fields)
		for _, key := range []string{hash, order} {
			ttl, err := s.client.Do(ctx, s.client.B().Pttl().Key(key).Build()).AsInt64()
			require.NoError(t, err)
			require.Greater(t, ttl, int64(0))
		}
	})
}

// The tags change through Redis PUB/SUB.
func TestRedisMapBroker_TagsChangeLive(t *testing.T) {
	runMapBrokerTest(t, func(t *testing.T, mb redisMapBrokerFactory) {
		node, _ := New(Config{Map: MapConfig{GetMapChannelOptions: func(string) MapChannelOptions {
			return MapChannelOptions{Mode: MapModeRecoverable, KeyTTL: time.Minute}
		}}})
		broker := mb.make(t, node)
		node.SetMapBroker(broker)
		require.NoError(t, node.Run())
		defer func() { _ = node.Shutdown(context.Background()) }()
		node.OnConnect(func(client *Client) {
			client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
				cb(SubscribeReply{Options: SubscribeOptions{Type: SubscriptionTypeMap, AllowTagsFilter: true}}, nil)
			})
		})
		ch := randomChannel("tags_live")
		publish := func(status string) {
			_, err := broker.Publish(context.Background(), ch, "k", MapPublishOptions{Data: []byte(`"` + status + `"`), Tags: map[string]string{"status": status}})
			require.NoError(t, err)
		}
		publish("open")
		c := newMapConvergenceClient(t, node, ch, &protocol.FilterNode{Key: "status", Cmp: "eq", Val: "open"}, nil)
		require.Equal(t, []string{"k"}, c.replica.keys())
		publish("closed")
		c.replica.pushes(c.sink, 500*time.Millisecond)
		require.Empty(t, c.replica.keys())
	})
}

func TestRedisMapBroker_RemovedVersionsLife(t *testing.T) {
	runMapBrokerTest(t, func(t *testing.T, mb redisMapBrokerFactory) {
		node, _ := New(Config{Map: MapConfig{GetMapChannelOptions: shortMapOptions}})
		broker := mb.make(t, node)
		require.NoError(t, broker.RegisterEventHandler(&testBrokerEventHandler{}))
		testMapBrokerRemovedVersionsLife(t, broker, randomChannel("removed_life"))
	})
}
