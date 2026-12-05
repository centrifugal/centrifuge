//go:build integration

package centrifuge

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type redisJoinLeaveCase struct {
	name        string
	cluster     bool
	mapping     bool
	fieldTTL    bool
	partitions  int
	precomputed bool
	// ordered is RedisPresenceManagerConfig.OrderedPresence (newRedisSweepManager).
	ordered func(string) bool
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
			res, err := pm1.AddPresence(ch, "c1", info, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			require.True(t, res.Joined)
			requireEvents(t, h2, "join:room:c1")

			// A touch of a present client publishes nothing.
			res, err = pm1.AddPresence(ch, "c1", info, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			require.False(t, res.Joined)
			// Presence without join/leave publishes nothing either.
			res, err = pm1.AddPresence(ch, "c2", &ClientInfo{ClientID: "c2", UserID: "u2"}, AddPresenceOptions{})
			require.NoError(t, err)
			require.False(t, res.Joined)

			p, err := presenceAll(pm1, ch)
			require.NoError(t, err)
			require.Len(t, p, 2)
			stats, err := pm1.PresenceStats(ch)
			require.NoError(t, err)
			require.Equal(t, PresenceStats{NumClients: 2, NumUsers: 2}, stats)

			rres, err := pm1.RemovePresence(ch, info, RemovePresenceOptions{EmitLeave: true})
			require.NoError(t, err)
			require.True(t, rres.Left)
			// Already removed: no leave.
			rres, err = pm1.RemovePresence(ch, info, RemovePresenceOptions{EmitLeave: true})
			require.NoError(t, err)
			require.False(t, rres.Left)

			// Join/leave without presence: unconditional, nothing stored.
			jo := &ClientInfo{ClientID: "j1", UserID: "uj"}
			res, err = pm1.AddPresence(ch, "j1", jo, AddPresenceOptions{EmitJoin: true, SkipStore: true})
			require.NoError(t, err)
			require.True(t, res.Joined)
			rres, err = pm1.RemovePresence(ch, jo, RemovePresenceOptions{EmitLeave: true, SkipStore: true})
			require.NoError(t, err)
			require.True(t, rres.Left)
			requireEvents(t, h2, "join:room:c1", "leave:room:c1", "join:room:j1", "leave:room:j1")
			p, err = presenceAll(pm1, ch)
			require.NoError(t, err)
			require.Len(t, p, 1)
			stats, err = pm1.PresenceStats(ch)
			require.NoError(t, err)
			require.Equal(t, PresenceStats{NumClients: 1, NumUsers: 1}, stats)

			// The leave carries the info passed in.
			h3 := &recordingInfoHandler{}
			pm3 := newRedisJoinLeaveManager(t, c, prefix, h3)
			require.NoError(t, pm3.Subscribe(ch))
			_, err = pm1.AddPresence(ch, "c3", &ClientInfo{ClientID: "c3", UserID: "u3", ConnInfo: []byte("x")}, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			_, err = pm1.RemovePresence(ch, &ClientInfo{ClientID: "c3", UserID: "u3", ConnInfo: []byte("x")}, RemovePresenceOptions{EmitLeave: true})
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
			_, err = pm1.AddPresence(ch, "c4", &ClientInfo{ClientID: "c4"}, AddPresenceOptions{EmitJoin: true})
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
			_, err := pm1.AddPresence(ch, "c1", &ClientInfo{ClientID: "c1"}, AddPresenceOptions{EmitJoin: true})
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
		_, err := pm.AddPresence(ch, "c1", &ClientInfo{ClientID: "c1"}, AddPresenceOptions{EmitJoin: true})
		require.NoError(t, err)
		_, err = pm.AddPresence(ch, "c2", &ClientInfo{ClientID: "c2"}, AddPresenceOptions{EmitJoin: true, SkipStore: true})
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
	require.Len(t, p.Presence, 1)

	sender.Unsubscribe("room")
	waitPush("leave")
}

func bytesHasPush(data []byte, kind, clientID string) bool {
	s := string(data)
	return strings.Contains(s, `"`+kind+`":`) && strings.Contains(s, clientID)
}
