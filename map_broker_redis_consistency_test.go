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

// The tags kept for the comparison follow the entries, and an entry without them (of
// a node of a previous version) is read instead.
func TestRedisMapBroker_KeptTags(t *testing.T) {
	runMapBrokerTest(t, func(t *testing.T, mb redisMapBrokerFactory) {
		for _, mode := range []MapMode{MapModeRecoverable, MapModeEphemeral} {
			node, _ := New(Config{Map: MapConfig{GetMapChannelOptions: func(string) MapChannelOptions {
				return MapChannelOptions{Mode: mode, KeyTTL: time.Second}
			}}})
			broker := mb.make(t, node)
			pubs := make(chan *Publication, 100)
			ch := randomChannel("kept_tags")
			require.NoError(t, broker.RegisterEventHandler(&testBrokerEventHandler{
				HandlePublicationFunc: func(channel string, pub *Publication, _ StreamPosition, _ bool, _ *Publication) error {
					if channel == ch {
						pubs <- pub
					}
					return nil
				},
			}))
			require.NoError(t, broker.Subscribe(ch))
			ctx := context.Background()
			next := func() *Publication {
				select {
				case pub := <-pubs:
					return pub
				case <-time.After(10 * time.Second):
					require.Fail(t, "no publication")
					return nil
				}
			}
			publish := func(tags map[string]string) map[string]string {
				_, err := broker.Publish(ctx, ch, "k", MapPublishOptions{Data: []byte(`1`), Tags: tags})
				require.NoError(t, err)
				return next().PrevTags
			}
			a, b := map[string]string{"x": "1", "y": "2", "": ""}, map[string]string{"x": "2"}
			s := broker.getShard(ch).shard
			kept := func() int64 {
				n, err := s.client.Do(ctx, s.client.B().Hlen().Key(broker.tagsKey(s, ch)).Build()).AsInt64()
				require.NoError(t, err)
				return n
			}
			require.Nil(t, publish(a))
			require.Equal(t, int64(1), kept())
			for i := 0; i < 20; i++ {
				require.Nil(t, publish(a), "the order of the tags doesn't matter")
			}
			for i := 0; i < 2; i++ {
				require.NoError(t, s.client.Do(ctx, s.client.B().Del().Key(broker.tagsKey(s, ch)).Build()).Error())
				require.Nil(t, publish(a), "the same tags, read from the entry")
			}
			require.NoError(t, s.client.Do(ctx, s.client.B().Del().Key(broker.tagsKey(s, ch)).Build()).Error())
			require.Equal(t, a, publish(b), "other tags, read from the entry")
			require.Equal(t, b, publish(nil))
			require.Nil(t, publish(nil))
			require.Equal(t, int64(1), kept(), "also of an entry without tags")
			require.Equal(t, map[string]string{}, publish(a))

			_, err := broker.Remove(ctx, ch, "k", MapRemoveOptions{})
			require.NoError(t, err)
			require.True(t, next().Removed)
			require.Zero(t, kept(), "after a removal")
			require.Nil(t, publish(b), "no entry to replace")
			require.True(t, next().Removed, "expired")
			require.Zero(t, kept(), "after the key TTL")
			require.Nil(t, publish(a))
			require.NoError(t, broker.Clear(ctx, ch, MapClearOptions{}))
			require.Zero(t, kept())
		}
	})
}

// An operation which creates the meta of a channel and then doesn't publish must not
// leave the meta without a TTL.
func TestRedisMapBroker_SuppressedCreatesExpiringMeta(t *testing.T) {
	runMapBrokerTest(t, func(t *testing.T, mb redisMapBrokerFactory) {
		const metaTTL, initialTTL = 20 * time.Minute, 5 * time.Minute
		ctx := context.Background()
		position := &StreamPosition{Offset: 1, Epoch: "other"}
		for _, initial := range []time.Duration{0, initialTTL} {
			node, _ := New(Config{Map: MapConfig{GetMapChannelOptions: func(string) MapChannelOptions {
				return MapChannelOptions{Mode: MapModeRecoverable, KeyTTL: time.Minute, MetaTTL: metaTTL, MetaTTLInitial: initial}
			}}})
			broker := mb.make(t, node)
			require.NoError(t, broker.RegisterEventHandler(&testBrokerEventHandler{}))
			metaPTTL := func(ch string) time.Duration {
				s := broker.getShard(ch).shard
				ms, err := s.client.Do(ctx, s.client.B().Pttl().Key(broker.metaKey(s, ch)).Build()).AsInt64()
				require.NoError(t, err)
				return time.Duration(ms) * time.Millisecond
			}
			empty := metaTTL
			if initial > 0 {
				empty = initial
			}
			for _, tc := range []struct {
				name   string
				ttl    time.Duration
				reason SuppressReason
				do     func(ch string) (MapUpdateResult, error)
			}{
				{"removal", empty, SuppressReasonKeyNotFound, func(ch string) (MapUpdateResult, error) {
					return broker.Remove(ctx, ch, "k", MapRemoveOptions{})
				}},
				// Remembers the version, as long as the memory broker does.
				{"removal with version", metaTTL, SuppressReasonKeyNotFound, func(ch string) (MapUpdateResult, error) {
					return broker.Remove(ctx, ch, "k", MapRemoveOptions{Version: 2})
				}},
				{"removal with position", empty, SuppressReasonPositionMismatch, func(ch string) (MapUpdateResult, error) {
					return broker.Remove(ctx, ch, "k", MapRemoveOptions{ExpectedPosition: position})
				}},
				{"publish if exists", empty, SuppressReasonKeyNotFound, func(ch string) (MapUpdateResult, error) {
					return broker.Publish(ctx, ch, "k", MapPublishOptions{Data: []byte(`1`), KeyMode: KeyModeIfExists})
				}},
				{"publish with position", empty, SuppressReasonPositionMismatch, func(ch string) (MapUpdateResult, error) {
					return broker.Publish(ctx, ch, "k", MapPublishOptions{Data: []byte(`1`), ExpectedPosition: position})
				}},
			} {
				t.Run(tc.name+"/initial "+initial.String(), func(t *testing.T) {
					ch := randomChannel("suppressed_meta")
					res, err := tc.do(ch)
					require.NoError(t, err)
					require.Equal(t, tc.reason, res.SuppressReason)
					ttl := metaPTTL(ch)
					require.Greater(t, ttl, tc.ttl-time.Minute)
					require.LessOrEqual(t, ttl, tc.ttl)
				})
			}
		}
	})
}

// The kept tags may be gone while the entry is there. That is not the same as an
// entry without tags, also when the new publication has none.
func TestRedisMapBroker_KeptTagsGone(t *testing.T) {
	runMapBrokerTest(t, func(t *testing.T, mb redisMapBrokerFactory) {
		ctx := context.Background()
		tags := map[string]string{"x": "1"}
		for _, tc := range []struct {
			name string
			opts MapChannelOptions
			lose func(t *testing.T, broker *RedisMapBroker, ch string)
		}{
			{
				"deleted", MapChannelOptions{Mode: MapModeRecoverable, KeyTTL: time.Minute},
				func(t *testing.T, broker *RedisMapBroker, ch string) {
					s := broker.getShard(ch).shard
					require.NoError(t, s.client.Do(ctx, s.client.B().Del().Key(broker.tagsKey(s, ch)).Build()).Error())
				},
			},
			{
				"entry kept alive", MapChannelOptions{Mode: MapModeRecoverable, KeyTTL: 2 * time.Second, StreamTTL: 2 * time.Second, MetaTTL: 2 * time.Second},
				func(t *testing.T, broker *RedisMapBroker, ch string) {
					for start := time.Now(); time.Since(start) < 3*time.Second; time.Sleep(200 * time.Millisecond) {
						res, err := broker.Publish(ctx, ch, "k", MapPublishOptions{
							Data: []byte(`2`), KeyMode: KeyModeIfNew, RefreshTTLOnSuppress: true,
						})
						require.NoError(t, err)
						require.Equal(t, SuppressReasonKeyExists, res.SuppressReason)
					}
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				node, _ := New(Config{Map: MapConfig{GetMapChannelOptions: func(string) MapChannelOptions { return tc.opts }}})
				broker := mb.make(t, node)
				require.NoError(t, broker.RegisterEventHandler(&testBrokerEventHandler{}))
				ch := randomChannel("kept_tags_gone")
				_, err := broker.Publish(ctx, ch, "k", MapPublishOptions{Data: []byte(`1`), Tags: tags})
				require.NoError(t, err)
				tc.lose(t, broker, ch)
				for i := 0; i < 2; i++ {
					_, err = broker.Publish(ctx, ch, "k", MapPublishOptions{Data: []byte(`3`)})
					require.NoError(t, err)
				}
				res, err := broker.ReadStream(ctx, ch, MapReadStreamOptions{Filter: StreamFilter{Limit: -1}})
				require.NoError(t, err)
				n := len(res.Publications)
				require.GreaterOrEqual(t, n, 2)
				require.Equal(t, tags, res.Publications[n-2].PrevTags)
				require.Nil(t, res.Publications[n-1].PrevTags, "no tags before and after")
			})
		}
	})
}

func TestRedisMapBroker_RemovalProlongsMeta(t *testing.T) {
	runMapBrokerTest(t, func(t *testing.T, mb redisMapBrokerFactory) {
		node, _ := New(Config{Map: MapConfig{GetMapChannelOptions: shortMapOptions}})
		testMapBrokerRemovalProlongsMeta(t, mb.make(t, node), randomChannel("prolong"))
	})
}

func runMapBrokerFuncTest(t *testing.T, test func(t *testing.T, newBroker newMapBrokerFunc)) {
	runMapBrokerTest(t, func(t *testing.T, mb redisMapBrokerFactory) {
		test(t, func(t *testing.T, options func(string) MapChannelOptions, h BrokerEventHandler) MapBroker {
			node, err := New(Config{Map: MapConfig{GetMapChannelOptions: options}})
			require.NoError(t, err)
			return mb.makeWithHandler(t, node, h)
		})
	})
}

func TestRedisMapBroker_KeyModes(t *testing.T) {
	runMapBrokerFuncTest(t, testMapBrokerKeyModes)
}

func TestRedisMapBroker_LastKeyExpires(t *testing.T) {
	runMapBrokerFuncTest(t, testMapBrokerLastKeyExpires)
}

func TestRedisMapBroker_BecomesPersistent(t *testing.T) {
	runMapBrokerFuncTest(t, func(t *testing.T, newBroker newMapBrokerFunc) {
		testMapBrokerBecomesPersistent(t, newBroker, true)
		testMapBrokerBecomesPersistent(t, newBroker, false)
	})
}

// The keys of a channel are not those of the state of another one.
func TestRedisMapBroker_RemovedAndTagsKeys(t *testing.T) {
	runMapBrokerTest(t, func(t *testing.T, mb redisMapBrokerFactory) {
		node, _ := New(Config{Map: MapConfig{GetMapChannelOptions: shortMapOptions}})
		broker := mb.make(t, node)
		shard := broker.shards[0].shard
		for _, prefix := range []string{"removed:", "removed_order:", "tags:"} {
			state := broker.stateHashKey(shard, prefix+"room")
			require.NotContains(t, []string{
				broker.removedKey(shard, "room"), broker.removedOrderKey(shard, "room"), broker.tagsKey(shard, "room"),
			}, state)
		}
	})
}

// A map becomes persistent while a node with the previous options still works with it:
// the TTL it sets is dropped by the next publication.
func TestRedisMapBroker_BecomesPersistentNodeByNode(t *testing.T) {
	ctx := context.Background()
	for name, op := range map[string]func(b *RedisMapBroker, ch string) error{
		"position_check": func(b *RedisMapBroker, ch string) error {
			_, err := b.ReadStream(ctx, ch, MapReadStreamOptions{})
			return err
		},
		"remove": func(b *RedisMapBroker, ch string) error {
			_, err := b.Remove(ctx, ch, "first", MapRemoveOptions{})
			return err
		},
		"publish": func(b *RedisMapBroker, ch string) error {
			_, err := b.Publish(ctx, ch, "first", MapPublishOptions{Data: []byte(`2`)})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			runMapBrokerTest(t, func(t *testing.T, mb redisMapBrokerFactory) {
				newNode := func(opts MapChannelOptions) *Node {
					node, err := New(Config{Map: MapConfig{GetMapChannelOptions: fixedMapOptions(opts)}})
					require.NoError(t, err)
					return node
				}
				previous := mb.makeCustom(t, newNode(MapChannelOptions{
					Mode: MapModeRecoverable, KeyTTL: time.Minute, StreamTTL: time.Minute, MetaTTL: time.Minute,
				}), nil, nil)
				broker := mb.makeCustom(t, newNode(MapChannelOptions{Mode: MapModePersistent}), nil, func(c *RedisMapBrokerConfig) {
					c.Prefix = previous.conf.Prefix
				})
				ch := randomChannel("node_by_node")
				publish := func(b *RedisMapBroker, key string) {
					_, err := b.Publish(ctx, ch, key, MapPublishOptions{Data: []byte(`1`)})
					require.NoError(t, err)
				}
				publish(previous, "first")
				publish(broker, "second")
				require.NoError(t, op(previous, ch))
				publish(broker, "third")
				s := broker.getShard(ch).shard
				for _, key := range []string{broker.metaKey(s, ch), broker.stateMetaKey(s, ch), broker.stateHashKey(s, ch)} {
					ttl, err := s.client.Do(ctx, s.client.B().Pttl().Key(key).Build()).AsInt64()
					require.NoError(t, err)
					require.Equal(t, int64(-1), ttl, key)
				}
			})
		})
	}
}
