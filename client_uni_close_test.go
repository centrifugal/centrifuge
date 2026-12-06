package centrifuge

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/centrifugal/protocol"
	"github.com/stretchr/testify/require"
)

// loopUniTransport is a unidirectional transport written to only by its
// handler's write loop, which runs once ProtocolConnect returned: a write
// waits for the loop to take it, Close for the handler to end (as
// Centrifugo's uni HTTP stream transport does).
type loopUniTransport struct {
	mu           sync.Mutex
	closed       bool
	messages     chan [][]byte
	ack          chan struct{}
	disconnectCh chan struct{}
	closedCh     chan struct{}
}

func newLoopUniTransport() *loopUniTransport {
	return &loopUniTransport{messages: make(chan [][]byte), ack: make(chan struct{}),
		disconnectCh: make(chan struct{}), closedCh: make(chan struct{})}
}

func (t *loopUniTransport) Name() string                     { return "loop_uni" }
func (t *loopUniTransport) Protocol() ProtocolType           { return ProtocolTypeJSON }
func (t *loopUniTransport) ProtocolVersion() ProtocolVersion { return ProtocolVersion2 }
func (t *loopUniTransport) Unidirectional() bool             { return true }
func (t *loopUniTransport) Emulation() bool                  { return false }
func (t *loopUniTransport) DisabledPushFlags() uint64        { return 0 }
func (t *loopUniTransport) AcceptProtocol() string           { return "test" }
func (t *loopUniTransport) Write(message []byte) error       { return t.WriteMany(message) }
func (t *loopUniTransport) PingPongConfig() PingPongConfig {
	return PingPongConfig{PingInterval: 25 * time.Second, PongTimeout: 10 * time.Second}
}

func (t *loopUniTransport) WriteMany(messages ...[]byte) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil
	}
	select {
	case t.messages <- messages:
	case <-t.closedCh:
		return nil
	}
	select {
	case <-t.ack:
	case <-t.closedCh:
	}
	return nil
}

func (t *loopUniTransport) Close(Disconnect) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil
	}
	t.closed = true
	close(t.disconnectCh)
	<-t.closedCh
	return nil
}

// heldJoinBroker is a presence manager which holds the first presence add that
// may publish a join until released.
type heldJoinBroker struct {
	*MemoryPresenceManager
	once     sync.Once
	entered  chan struct{}
	released chan struct{}
}

func (b *heldJoinBroker) AddPresence(ctx context.Context, ch string, info *ClientInfo, opts AddPresenceOptions) (AddPresenceResult, error) {
	if opts.EmitJoin {
		b.once.Do(func() {
			close(b.entered)
			<-b.released
		})
	}
	return b.MemoryPresenceManager.AddPresence(ctx, ch, info, opts)
}

// A unidirectional client closed while its connect applies the connect-time
// subscriptions (here: during the join publish, after the subscribe) gets its
// connect push and then the disconnect, and the connection ends. Before,
// close held connectMu through the writer's flush, which waited for the
// handler's write loop, while the connect waited in connect() for connectMu:
// the handler never left ProtocolConnect and the client never got a byte.
func TestUnidirectionalCloseDuringConnectNoDeadlock(t *testing.T) {
	node, err := New(Config{LogLevel: LogLevelNone})
	require.NoError(t, err)
	mem, err := NewMemoryPresenceManager(node, MemoryPresenceManagerConfig{})
	require.NoError(t, err)
	b := &heldJoinBroker{MemoryPresenceManager: mem, entered: make(chan struct{}), released: make(chan struct{})}
	node.SetPresenceManager(b)
	require.NoError(t, node.Run())
	addCleanup(t, func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = node.Shutdown(ctx)
	})
	node.OnConnecting(func(context.Context, ConnectEvent) (ConnectReply, error) {
		return ConnectReply{Credentials: &Credentials{UserID: "u"},
			Subscriptions: map[string]SubscribeOptions{"ch": {EmitJoinLeave: true}}}, nil
	})

	tr := newLoopUniTransport()
	c, closeFn, err := NewClient(context.Background(), node, tr)
	require.NoError(t, err)
	var frames []string
	ended := make(chan struct{})
	go func() {
		// the handler: connect, then the write loop
		defer close(ended)
		defer func() { _ = closeFn() }()
		defer close(tr.closedCh)
		c.ProtocolConnect(&protocol.ConnectRequest{})
		for {
			select {
			case <-tr.disconnectCh:
				return
			case msgs := <-tr.messages:
				for _, m := range msgs {
					frames = append(frames, string(m))
				}
				tr.ack <- struct{}{}
			}
		}
	}()
	<-b.entered
	c.Disconnect(DisconnectInsufficientState)
	require.Eventually(t, func() bool { // the close under way
		c.mu.RLock()
		defer c.mu.RUnlock()
		return c.status == statusClosed
	}, 5*time.Second, time.Millisecond)
	close(b.released)
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("deadlock: the connect and the close wait for each other")
	}
	all := strings.Join(frames, "\n")
	connectAt := strings.Index(all, `"connect"`)
	disconnectAt := strings.Index(all, `"disconnect"`)
	require.GreaterOrEqual(t, connectAt, 0)
	require.Greater(t, disconnectAt, connectAt, "the disconnect comes after the connect push")
}

// heldLeaveBroker is a presence manager which holds the first removal that may
// publish a leave until released.
type heldLeaveBroker struct {
	*MemoryPresenceManager
	once     sync.Once
	entered  chan struct{}
	released chan struct{}
}

func (b *heldLeaveBroker) RemovePresence(ctx context.Context, ch string, info *ClientInfo, opts RemovePresenceOptions) (RemovePresenceResult, error) {
	if opts.EmitLeave {
		b.once.Do(func() {
			close(b.entered)
			<-b.released
		})
	}
	return b.MemoryPresenceManager.RemovePresence(ctx, ch, info, opts)
}

// A close that finds the client already closing returns only once that close
// ended: Node.Shutdown closes the brokers after its closes returned, and a
// transport handler ends the connection's context after its close returned.
func TestClientSecondCloseWaitsForFirst(t *testing.T) {
	t.Parallel()
	node, err := New(Config{LogLevel: LogLevelNone})
	require.NoError(t, err)
	mem, err := NewMemoryPresenceManager(node, MemoryPresenceManagerConfig{})
	require.NoError(t, err)
	b := &heldLeaveBroker{MemoryPresenceManager: mem, entered: make(chan struct{}), released: make(chan struct{})}
	node.SetPresenceManager(b)
	require.NoError(t, node.Run())
	defer func() { _ = node.Shutdown(context.Background()) }()

	var disconnected atomic.Bool
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(_ SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{EmitJoinLeave: true}}, nil)
		})
		client.OnDisconnect(func(DisconnectEvent) { disconnected.Store(true) })
	})
	client := newTestSubscribedClientV2(t, node, "42", "ch")

	go func() { _ = client.close(DisconnectForceNoReconnect) }()
	<-b.entered // the first close is in its teardown, publishing the leave

	secondReturned := make(chan struct{})
	go func() {
		// Releases the leave once the second close returned or, as it
		// should, still waits: a second close returning early fails below
		// at once, so this never makes the test pass when it should not.
		select {
		case <-secondReturned:
		case <-time.After(100 * time.Millisecond):
		}
		close(b.released)
	}()
	_ = client.close(DisconnectConnectionClosed)
	close(secondReturned)
	require.True(t, disconnected.Load(), "the second close returned before the first one ended")
}
