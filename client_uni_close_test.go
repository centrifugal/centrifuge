package centrifuge

import (
	"context"
	"strings"
	"sync"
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

// heldJoinBroker holds PublishJoin of its first call until released.
type heldJoinBroker struct {
	*MemoryBroker
	once     sync.Once
	entered  chan struct{}
	released chan struct{}
}

func (b *heldJoinBroker) PublishJoin(ch string, info *ClientInfo) error {
	b.once.Do(func() {
		close(b.entered)
		<-b.released
	})
	return b.MemoryBroker.PublishJoin(ch, info)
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
	mem, err := NewMemoryBroker(node, MemoryBrokerConfig{})
	require.NoError(t, err)
	b := &heldJoinBroker{MemoryBroker: mem, entered: make(chan struct{}), released: make(chan struct{})}
	node.SetBroker(b)
	require.NoError(t, node.Run())
	t.Cleanup(func() {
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
	time.Sleep(200 * time.Millisecond) // the close under way
	close(b.released)
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("deadlock: the connect and the close wait for each other")
	}
	all := strings.Join(frames, "\n")
	require.Contains(t, all, `"connect"`)
	require.Contains(t, all, `"disconnect"`)
}
