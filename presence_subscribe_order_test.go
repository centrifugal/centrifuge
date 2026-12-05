package centrifuge

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/centrifugal/protocol"
	"github.com/stretchr/testify/require"
)

// hookPresenceManager is a MemoryPresenceManager with hooks on its adds and
// removals.
type hookPresenceManager struct {
	*MemoryPresenceManager
	onAdd    func(ch string, clientID string, opts AddPresenceOptions)
	addErr   atomic.Bool
	mu       sync.Mutex
	removals []RemovePresenceResult
	joins    int
}

func (m *hookPresenceManager) AddPresence(ch string, clientID string, info *ClientInfo, opts AddPresenceOptions) (AddPresenceResult, error) {
	if m.onAdd != nil {
		m.onAdd(ch, clientID, opts)
	}
	if m.addErr.Load() {
		return AddPresenceResult{}, errors.New("add failed")
	}
	res, err := m.MemoryPresenceManager.AddPresence(ch, clientID, info, opts)
	if res.Joined {
		m.mu.Lock()
		m.joins++
		m.mu.Unlock()
	}
	return res, err
}

// joinsLeaves returns the joins and leaves the manager published.
func (m *hookPresenceManager) joinsLeaves() (int, int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	leaves := 0
	for _, r := range m.removals {
		if r.Left {
			leaves++
		}
	}
	return m.joins, leaves
}

func (m *hookPresenceManager) RemovePresence(ch string, info *ClientInfo, opts RemovePresenceOptions) (RemovePresenceResult, error) {
	res, err := m.MemoryPresenceManager.RemovePresence(ch, info, opts)
	m.mu.Lock()
	m.removals = append(m.removals, res)
	m.mu.Unlock()
	return res, err
}

func newHookPresenceNode(t *testing.T, opts SubscribeOptions, connectSubs map[string]SubscribeOptions) (*Node, *hookPresenceManager) {
	t.Helper()
	node, err := New(Config{LogLevel: LogLevelError, LogHandler: func(LogEntry) {}})
	require.NoError(t, err)
	mem, err := NewMemoryPresenceManager(node, MemoryPresenceManagerConfig{})
	require.NoError(t, err)
	pm := &hookPresenceManager{MemoryPresenceManager: mem}
	node.SetPresenceManager(pm)
	if connectSubs != nil {
		node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
			return ConnectReply{Subscriptions: connectSubs}, nil
		})
	}
	node.OnConnect(func(c *Client) {
		c.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: opts}, nil)
		})
	})
	require.NoError(t, node.Run())
	addCleanup(t, func() { _ = node.Shutdown(context.Background()) })
	return node, pm
}

// waitOwnJoin waits for the join push of clientID in ch.
func waitOwnJoin(t *testing.T, sink chan []byte, ch, clientID string) {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case data := <-sink:
			s := string(data)
			if strings.Contains(s, `"join"`) && strings.Contains(s, `"channel":"`+ch+`"`) && strings.Contains(s, clientID) {
				return
			}
		case <-timeout:
			require.Fail(t, "own join not delivered")
		}
	}
}

// A subscription with presence is in presence before its subscribe reply is
// written, with join/leave too (its join is published by that add). The
// subscriber still gets its own join, after the reply: the add publishes it
// before the subscription is committed, and the subscribe buffer keeps it.
func TestClientSubscribePresenceBeforeReply(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		opts SubscribeOptions
	}{
		{"presence", SubscribeOptions{EmitPresence: true}},
		{"join_leave", SubscribeOptions{EmitPresence: true, EmitJoinLeave: true, PushJoinLeave: true}},
		{"join_leave_recovery", SubscribeOptions{EmitPresence: true, EmitJoinLeave: true, PushJoinLeave: true, EnableRecovery: true}},
		{"join_leave_positioning", SubscribeOptions{EmitPresence: true, EmitJoinLeave: true, PushJoinLeave: true, EnablePositioning: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			node, pm := newHookPresenceNode(t, tc.opts, nil)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			transport := newTestTransport(cancel)
			transport.sink = make(chan []byte, 100)
			transport.setProtocolType(ProtocolTypeJSON)
			transport.setProtocolVersion(ProtocolVersion2)
			client := newTestConnectedClientWithTransport(t, ctx, node, transport, "u")

			rw := testReplyWriterWrapper()
			var repliesAtAdd []int
			var mu sync.Mutex
			pm.onAdd = func(ch string, clientID string, opts AddPresenceOptions) {
				if ch == "ch" && clientID == client.ID() && !opts.SkipStore {
					mu.Lock()
					repliesAtAdd = append(repliesAtAdd, len(rw.replies))
					mu.Unlock()
				}
			}
			require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{Channel: "ch"}, &protocol.Command{Id: 1}, time.Now(), rw.rw))
			require.Len(t, rw.replies, 1)
			require.Nil(t, rw.replies[0].Error)
			mu.Lock()
			require.Equal(t, []int{0}, repliesAtAdd, "presence must be added before the subscribe reply")
			mu.Unlock()

			res, err := node.Presence("ch", PresenceOptions{})
			require.NoError(t, err)
			require.Contains(t, res.Presence, client.ID())
			if tc.opts.PushJoinLeave {
				waitOwnJoin(t, transport.sink, "ch", client.ID())
			}
		})
	}
}

// Server-side subscriptions add presence (and publish the join) before the
// connect reply, and the client gets its own join after it.
func TestServerSideSubscribePresenceBeforeReply(t *testing.T) {
	t.Parallel()
	subOpts := SubscribeOptions{EmitPresence: true, EmitJoinLeave: true, PushJoinLeave: true}
	node, pm := newHookPresenceNode(t, subOpts, map[string]SubscribeOptions{"server_ch": subOpts})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transport := newTestTransport(cancel)
	transport.sink = make(chan []byte, 100)
	transport.setProtocolType(ProtocolTypeJSON)
	transport.setProtocolVersion(ProtocolVersion2)
	client := newTestClientCustomTransport(t, ctx, node, transport, "u")

	rw := testReplyWriterWrapper()
	var repliesAtAdd []int
	var mu sync.Mutex
	pm.onAdd = func(ch string, clientID string, opts AddPresenceOptions) {
		if ch == "server_ch" && clientID == client.ID() && !opts.SkipStore {
			mu.Lock()
			repliesAtAdd = append(repliesAtAdd, len(rw.replies))
			mu.Unlock()
		}
	}
	require.NoError(t, client.connectCmd(&protocol.ConnectRequest{}, &protocol.Command{}, time.Now(), rw.rw))
	require.Len(t, rw.replies, 1)
	require.Nil(t, rw.replies[0].Error)
	mu.Lock()
	require.Equal(t, []int{0}, repliesAtAdd, "presence must be added before the connect reply")
	mu.Unlock()
	waitOwnJoin(t, transport.sink, "server_ch", client.ID())
}

// A subscribe which fails after its presence add published the join publishes
// the leave when it removes the presence.
func TestClientSubscribeRollbackPublishesLeave(t *testing.T) {
	t.Parallel()
	node, pm := newHookPresenceNode(t, SubscribeOptions{EmitPresence: true, EmitJoinLeave: true}, nil)
	client := newTestClientV2(t, node, "u")
	connectClientV2(t, client)

	// Close the client while its subscribe is in the presence add: the commit
	// then rolls the subscription back.
	pm.onAdd = func(ch string, clientID string, opts AddPresenceOptions) {
		if ch != "ch" || clientID != client.ID() {
			return
		}
		go func() { _ = client.close(DisconnectForceNoReconnect) }()
		require.Eventually(t, func() bool {
			client.mu.RLock()
			defer client.mu.RUnlock()
			return client.status == statusClosed
		}, 5*time.Second, time.Millisecond)
	}
	rw := testReplyWriterWrapper()
	_ = client.handleSubscribe(&protocol.SubscribeRequest{Channel: "ch"}, &protocol.Command{Id: 1}, time.Now(), rw.rw)

	res, err := node.Presence("ch", PresenceOptions{})
	require.NoError(t, err)
	require.NotContains(t, res.Presence, client.ID())
	pm.mu.Lock()
	defer pm.mu.Unlock()
	left := 0
	for _, r := range pm.removals {
		if r.Left {
			left++
		}
	}
	require.Equal(t, 1, left, "the rollback must publish the leave of the published join")
}

// Every way a stream subscription with presence and join/leave ends, failed or
// not, leaves no presence behind, and publishes a leave for each join.
func TestClientSubscribePresenceJoinLeaveEveryExit(t *testing.T) {
	t.Parallel()
	opts := SubscribeOptions{EmitPresence: true, EmitJoinLeave: true, PushJoinLeave: true}
	type env struct {
		node   *Node
		pm     *hookPresenceManager
		broker *faultyHistoryBroker
		client *Client
	}
	for _, tc := range []struct {
		name    string
		recover bool
		connect map[string]SubscribeOptions
		run     func(t *testing.T, e *env)
		joins   int
	}{
		{name: "unsubscribe", joins: 1, run: func(t *testing.T, e *env) {
			subscribeClientV2(t, e.client, "ch")
			e.client.Unsubscribe("ch")
		}},
		{name: "disconnect", joins: 1, run: func(t *testing.T, e *env) {
			subscribeClientV2(t, e.client, "ch")
			_ = e.client.close(DisconnectForceNoReconnect)
		}},
		{name: "history_error_after_add", recover: true, joins: 1, run: func(t *testing.T, e *env) {
			e.broker.history = func(string, HistoryOptions) ([]*Publication, StreamPosition, error) {
				return nil, StreamPosition{}, errors.New("history failed")
			}
			rw := testReplyWriterWrapper()
			_ = e.client.handleSubscribe(&protocol.SubscribeRequest{Channel: "ch"}, &protocol.Command{Id: 1}, time.Now(), rw.rw)
			require.False(t, e.client.IsSubscribed("ch"), "subscribe must fail")
		}},
		{name: "presence_add_error", joins: 0, run: func(t *testing.T, e *env) {
			e.pm.addErr.Store(true)
			rw := testReplyWriterWrapper()
			_ = e.client.handleSubscribe(&protocol.SubscribeRequest{Channel: "ch"}, &protocol.Command{Id: 1}, time.Now(), rw.rw)
		}},
		{name: "closed_during_add", joins: 1, run: func(t *testing.T, e *env) {
			e.pm.onAdd = func(ch string, clientID string, _ AddPresenceOptions) {
				if ch != "ch" {
					return
				}
				go func() { _ = e.client.close(DisconnectForceNoReconnect) }()
				require.Eventually(t, func() bool {
					e.client.mu.RLock()
					defer e.client.mu.RUnlock()
					return e.client.status == statusClosed
				}, 5*time.Second, time.Millisecond)
			}
			rw := testReplyWriterWrapper()
			_ = e.client.handleSubscribe(&protocol.SubscribeRequest{Channel: "ch"}, &protocol.Command{Id: 1}, time.Now(), rw.rw)
		}},
		{name: "server_side_unsubscribe", joins: 1, run: func(t *testing.T, e *env) {
			require.NoError(t, e.client.Subscribe("ch", WithEmitPresence(true), WithEmitJoinLeave(true), WithPushJoinLeave(true)))
			e.client.Unsubscribe("ch")
		}},
		{name: "connect_aborted", connect: map[string]SubscribeOptions{
			"ch":  opts,
			"bad": {EmitPresence: true, EmitJoinLeave: true, ExpireAt: time.Now().Unix() - 3600},
		}, joins: 1, run: func(t *testing.T, e *env) {
			rw := testReplyWriterWrapper()
			require.NotNil(t, e.client.connectCmd(&protocol.ConnectRequest{}, &protocol.Command{}, time.Now(), rw.rw))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			node, err := New(Config{LogLevel: LogLevelError, LogHandler: func(LogEntry) {}})
			require.NoError(t, err)
			memBroker, err := NewMemoryBroker(node, MemoryBrokerConfig{})
			require.NoError(t, err)
			broker := &faultyHistoryBroker{MemoryBroker: memBroker}
			node.SetBroker(broker)
			mem, err := NewMemoryPresenceManager(node, MemoryPresenceManagerConfig{})
			require.NoError(t, err)
			pm := &hookPresenceManager{MemoryPresenceManager: mem}
			node.SetPresenceManager(pm)
			if tc.connect != nil {
				node.OnConnecting(func(context.Context, ConnectEvent) (ConnectReply, error) {
					return ConnectReply{Subscriptions: tc.connect}, nil
				})
			}
			subOpts := opts
			subOpts.EnableRecovery = tc.recover
			node.OnConnect(func(c *Client) {
				c.OnSubscribe(func(_ SubscribeEvent, cb SubscribeCallback) {
					cb(SubscribeReply{Options: subOpts}, nil)
				})
			})
			require.NoError(t, node.Run())
			addCleanup(t, func() { _ = node.Shutdown(context.Background()) })
			client := newTestClientV2(t, node, "u")
			if tc.connect == nil {
				connectClientV2(t, client)
			}
			tc.run(t, &env{node: node, pm: pm, broker: broker, client: client})

			require.Eventually(t, func() bool {
				res, err := node.Presence("ch", PresenceOptions{})
				return err == nil && len(res.Presence) == 0
			}, 5*time.Second, time.Millisecond, "presence left behind")
			require.Eventually(t, func() bool {
				joins, leaves := pm.joinsLeaves()
				return joins == tc.joins && leaves == tc.joins
			}, 5*time.Second, time.Millisecond, "joins and leaves must pair")
		})
	}
}
