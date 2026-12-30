package centrifuge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/centrifugal/centrifuge/internal/filter"
	"github.com/centrifugal/fdelta"
	"github.com/centrifugal/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// setIsInTest sets isInTest for the test.
func setIsInTest(t testing.TB) {
	prev := isInTest.Load()
	isInTest.Store(true)
	addCleanup(t, func() { isInTest.Store(prev) })
}

// setTestAtSyncPoint sets testAtSyncPoint for the test.
func setTestAtSyncPoint(t testing.TB, f func(channel string)) {
	testAtSyncPoint.Store(&f)
	addCleanup(t, func() { testAtSyncPoint.Store(nil) })
}

func newClient(tb testing.TB, ctx context.Context, n *Node, t Transport) (*Client, error) {
	c, _, err := NewClient(ctx, n, t)
	if err != nil {
		return nil, err
	}
	addCleanup(tb, func() { testClients.checkAtTestEnd(c) })
	return c, nil
}

// testClients keeps the clients which still had a recovery buffer when their
// test ended, see TestMain.
var testClients clientRegistry

// clientRegistry keeps only those clients: holding every client the tests make
// would keep each one's node in memory until the process ends, gigabytes under
// -race.
type clientRegistry struct {
	mu      sync.Mutex
	clients []*Client
}

// checkAtTestEnd keeps c for the check in TestMain if it still has a recovery
// buffer: a subscribe may still be ending when its test ends.
func (r *clientRegistry) checkAtTestEnd(c *Client) {
	if !hasRecoveryBuffer(c) {
		return
	}
	r.mu.Lock()
	r.clients = append(r.clients, c)
	r.mu.Unlock()
}

func hasRecoveryBuffer(c *Client) bool {
	return c.pubSubSync.Buffering() || c.pubSubSync.Held() != 0
}

// withLeakedRecoveryBuffers returns the clients which still have a recovery buffer
// when no subscribe is in progress any more: every subscribe attempt must stop or
// cancel its buffer, a leaked one queues the channel's publications forever. So is
// one which still counts publications towards the client's limit.
func (r *clientRegistry) withLeakedRecoveryBuffers() []*Client {
	r.mu.Lock()
	defer r.mu.Unlock()
	var leaked []*Client
	for _, c := range r.clients {
		if hasRecoveryBuffer(c) {
			leaked = append(leaked, c)
		}
	}
	return leaked
}

func TestMain(m *testing.M) {
	code := m.Run()
	if code == 0 {
		if leaked := testClients.withLeakedRecoveryBuffers(); len(leaked) > 0 {
			for _, c := range leaked {
				fmt.Printf("client %s (user %q) leaked a recovery buffer\n", c.uid, c.user)
			}
			code = 1
		}
	}
	os.Exit(code)
}

func newTestConnectedClientV2(t *testing.T, n *Node, userID string) *Client {
	client := newTestClientV2(t, n, userID)
	connectClientV2(t, client)
	require.True(t, len(n.hub.UserConnections(userID)) > 0)
	return client
}

func newTestConnectedClientWithTransport(t testing.TB, ctx context.Context, n *Node, transport Transport, userID string) *Client {
	client := newTestClientCustomTransport(t, ctx, n, transport, userID)
	connectClientV2(t, client)
	require.True(t, len(n.hub.UserConnections(userID)) > 0)
	return client
}

func newTestSubscribedClientV2(t *testing.T, n *Node, userID, chanID string) *Client {
	client := newTestConnectedClientV2(t, n, userID)
	subscribeClientV2(t, client, chanID)
	require.True(t, n.hub.NumSubscribers(chanID) > 0)
	require.Contains(t, client.channels, chanID)
	return client
}

func newTestSubscribedClientWithTransport(t *testing.T, ctx context.Context, n *Node, transport Transport, userID, chanID string) *Client {
	client := newTestConnectedClientWithTransport(t, ctx, n, transport, userID)
	subscribeClientV2(t, client, chanID)
	require.True(t, n.hub.NumSubscribers(chanID) > 0)
	require.Contains(t, client.channels, chanID)
	return client
}

func TestConnectRequestToProto(t *testing.T) {
	t.Parallel()
	r := ConnectRequest{
		Token: "token",
		Subs: map[string]SubscribeRequest{
			"test": {
				Recover: true,
				Offset:  1,
				Epoch:   "epoch",
			},
		}}
	protoReq := r.toProto()
	require.Equal(t, "token", protoReq.GetToken())
	require.Equal(t, uint64(1), protoReq.Subs["test"].Offset)
	require.Equal(t, "epoch", protoReq.Subs["test"].Epoch)
	require.True(t, protoReq.Subs["test"].Recover)
}

func TestSetCredentials(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	newCtx := SetCredentials(ctx, &Credentials{})
	val := newCtx.Value(credentialsContextKey).(*Credentials)
	require.NotNil(t, val)
}

func TestNewClient(t *testing.T) {
	t.Parallel()
	node := defaultTestNodeT(t)
	transport := newTestTransport(func() {})
	client, err := newClient(t, context.Background(), node, transport)
	require.NoError(t, err)
	require.NotNil(t, client)
}

func TestClientInitialState(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	transport := newTestTransport(func() {})
	client, _ := newClient(t, context.Background(), node, transport)
	require.Equal(t, client.uid, client.ID())
	require.NotNil(t, "", client.user)
	require.Equal(t, 0, len(client.Channels()))
	require.Equal(t, ProtocolTypeJSON, client.Transport().Protocol())
	require.Equal(t, "websocket", client.Transport().Name())
	require.True(t, client.status == statusConnecting)
	require.False(t, client.authenticated)
}

func TestClientClosedState(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	transport := newTestTransport(func() {})
	client, _ := newClient(t, context.Background(), node, transport)
	err := client.close(DisconnectForceNoReconnect)
	require.NoError(t, err)
	require.True(t, client.status == statusClosed)
}

func TestClientTimer(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	node.config.ClientStaleCloseDelay = 25 * time.Second
	defer func() { _ = node.Shutdown(context.Background()) }()
	transport := newTestTransport(func() {})
	client, _ := newClient(t, context.Background(), node, transport)
	require.NotNil(t, client.timer)
	node.config.ClientStaleCloseDelay = 0
	client, _ = newClient(t, context.Background(), node, transport)
	require.Nil(t, client.timer)
}

func TestClientOnTimerOpClosedClient(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client := newTestClient(t, node, "42")
	err := client.close(DisconnectForceNoReconnect)
	require.NoError(t, err)
	client.onTimerOp()
	require.False(t, client.timer.Stop())
}

func TestClientUnsubscribeClosedClient(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client := newTestClient(t, node, "42")
	connectClientV2(t, client)
	subscribeClientV2(t, client, "test")
	err := client.close(DisconnectForceNoReconnect)
	require.NoError(t, err)
	client.Unsubscribe("test")
}

func TestClientTimerSchedule(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	transport := newTestTransport(func() {})
	client, _ := newClient(t, context.Background(), node, transport)
	client.mu.Lock()
	defer client.mu.Unlock()
	client.nextExpire = time.Now().Add(5 * time.Second).UnixNano()
	client.nextPresence = time.Now().Add(10 * time.Second).UnixNano()
	client.scheduleNextTimer()
	require.NotNil(t, client.timer)
	require.Equal(t, timerOpExpire, client.timerOp)
	client.nextPresence = time.Now().Add(time.Second).UnixNano()
	client.scheduleNextTimer()
	require.NotNil(t, client.timer)
	require.Equal(t, timerOpPresence, client.timerOp)
}

func TestClientGetPingData(t *testing.T) {
	t.Parallel()
	data := getPingData(true, ProtocolTypeJSON)
	require.Equal(t, jsonPingPush, data)
	data = getPingData(false, ProtocolTypeJSON)
	require.Equal(t, jsonPingReply, data)
	data = getPingData(true, ProtocolTypeProtobuf)
	require.Equal(t, protobufPingPush, data)
	data = getPingData(false, ProtocolTypeProtobuf)
	require.Equal(t, protobufPingReply, data)
}

func TestClientV2TimerSchedule(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client := newTestClientV2(t, node, "42")

	client.mu.Lock()
	require.NotNil(t, client.timer)
	require.Equal(t, timerOpStale, client.timerOp)
	client.mu.Unlock()

	connectClientV2(t, client)

	client.mu.Lock()
	require.NotNil(t, client.timer)
	require.Equal(t, timerOpPing, client.timerOp)
	client.mu.Unlock()

	client.sendPing()

	client.mu.Lock()
	require.NotZero(t, client.lastPing)
	require.NotZero(t, client.nextPong)
	require.NotNil(t, client.timer)
	require.Equal(t, timerOpPong, client.timerOp)
	client.mu.Unlock()
}

func TestClientV2DisconnectNoPong(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	done := make(chan struct{})
	node.OnConnect(func(client *Client) {
		client.OnDisconnect(func(event DisconnectEvent) {
			require.Equal(t, DisconnectNoPong.Code, event.Disconnect.Code)
			close(done)
		})
	})
	pingInterval := 1 * time.Second
	pongTimeout := 500 * time.Millisecond
	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)
	transport.setProtocolVersion(ProtocolVersion2)
	transport.setPing(pingInterval, pongTimeout)
	client := newTestClientCustomTransport(t, ctx, node, transport, "42")
	connectClientV2(t, client)
	// Disconnect should fire after pingInterval+pongTimeout=1.5s. Use a
	// wide deadline so -race -count=N scheduler stretch doesn't flake.
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("no disconnect in timeout")
	}
}

func TestClientV2PingPong(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	done := make(chan struct{})
	node.OnConnect(func(client *Client) {
		client.OnDisconnect(func(event DisconnectEvent) {
			close(done)
		})
	})
	pingInterval := 1 * time.Second
	pongTimeout := 500 * time.Millisecond
	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)
	transport.setProtocolVersion(ProtocolVersion2)
	transport.setPing(pingInterval, pongTimeout)
	messages := make(chan []byte)
	transport.setSink(messages)
	client := newTestClientCustomTransport(t, ctx, node, transport, "42")
	go func() {
		for msg := range messages {
			if string(msg) == "{}" {
				// PING
				HandleReadFrame(client, bytes.NewReader([]byte("{}")), 1<<20)
			}
		}
	}()
	connectClientV2(t, client)
	// Wait at least one full ping-pong cycle so LatestPingPongLatency is set,
	// then assert that no disconnect happened during that window.
	select {
	case <-done:
		t.Fatal("unexpected disconnect, client must receive pong")
	case <-time.After(pingInterval + pongTimeout + time.Second):
	}
	lat, ok := client.LatestPingPongLatency()
	require.True(t, ok)
	require.Greater(t, lat, time.Duration(0))
}

func TestClientConnectNoCredentialsNoToken(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	transport := newTestTransport(func() {})
	client, _ := newClient(t, context.Background(), node, transport)
	rwWrapper := testReplyWriterWrapper()
	err := client.connectCmd(&protocol.ConnectRequest{}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, DisconnectBadRequest, err)
}

func TestClientConnectContextCredentials(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	node.config.ClientConnectIncludeServerTime = true

	transport := newTestTransport(func() {})
	ctx := context.Background()
	newCtx := SetCredentials(ctx, &Credentials{
		UserID:   "42",
		ExpireAt: time.Now().Unix() + 60,
	})
	client, _ := newClient(t, newCtx, node, transport)

	rwWrapper := testReplyWriterWrapper()
	err := client.connectCmd(&protocol.ConnectRequest{}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	result := extractConnectReply(rwWrapper.replies)
	require.Equal(t, false, result.Expires)
	require.Equal(t, uint32(0), result.Ttl)
	require.NotZero(t, result.Time)
	require.True(t, client.authenticated)
	require.Equal(t, "42", client.UserID())
}

func TestClientRefreshHandlerClosingExpiredClient(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnect(func(client *Client) {
		client.OnRefresh(func(_ RefreshEvent, callback RefreshCallback) {
			callback(RefreshReply{
				Expired: true,
			}, nil)
		})
	})

	transport := newTestTransport(func() {})
	ctx := context.Background()
	newCtx := SetCredentials(ctx, &Credentials{
		UserID:   "42",
		ExpireAt: time.Now().Unix() + 60,
	})
	client, _ := newClient(t, newCtx, node, transport)

	rwWrapper := testReplyWriterWrapper()
	err := client.connectCmd(&protocol.ConnectRequest{}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	client.triggerConnect()
	client.expire()
	require.True(t, client.status == statusClosed)
}

func TestClientRefreshHandlerProlongsClientSession(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	transport := newTestTransport(func() {})
	ctx := context.Background()
	newCtx := SetCredentials(ctx, &Credentials{
		UserID:   "42",
		ExpireAt: time.Now().Unix() + 60,
	})
	client, _ := newClient(t, newCtx, node, transport)

	expireAt := time.Now().Unix() + 60

	node.OnConnect(func(client *Client) {
		client.OnRefresh(func(_ RefreshEvent, cb RefreshCallback) {
			cb(RefreshReply{
				ExpireAt: expireAt,
			}, nil)
		})
	})

	rwWrapper := testReplyWriterWrapper()
	err := client.connectCmd(&protocol.ConnectRequest{}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	client.expire()
	require.False(t, client.status == statusClosed)
	require.Equal(t, expireAt, client.exp)
}

func TestClientConnectWithExpiredContextCredentials(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	transport := newTestTransport(func() {})
	ctx := context.Background()
	newCtx := SetCredentials(ctx, &Credentials{
		UserID:   "42",
		ExpireAt: time.Now().Unix() - 60,
	})
	client, _ := newClient(t, newCtx, node, transport)

	node.OnConnect(func(client *Client) {
		client.OnRefresh(func(_ RefreshEvent, cb RefreshCallback) {
			cb(RefreshReply{}, nil)
		})
	})

	rwWrapper := testReplyWriterWrapper()
	err := client.connectCmd(&protocol.ConnectRequest{}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, ErrorExpired, err)
}

func extractSubscribeResult(replies []*protocol.Reply) *protocol.SubscribeResult {
	return replies[0].Subscribe
}

func extractConnectReply(replies []*protocol.Reply) *protocol.ConnectResult {
	return replies[0].Connect
}

func subscribeClientV2(t testing.TB, client *Client, ch string) *protocol.SubscribeResult {
	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: ch,
	}, &protocol.Command{Id: 1}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Nil(t, rwWrapper.replies[0].Error)
	return rwWrapper.replies[0].Subscribe
}

func TestClientSubscribe(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options: SubscribeOptions{
					EmitJoinLeave:     true,
					PushJoinLeave:     true,
					EmitPresence:      true,
					EnablePositioning: true,
					EnableRecovery:    true,
					ChannelInfo:       []byte("{}"),
					ExpireAt:          time.Now().Unix() + 3600,
					Data:              []byte("{}"),
				},
			}, nil)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	require.Equal(t, 0, len(client.Channels()))

	rwWrapper := testReplyWriterWrapper()

	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test1",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Equal(t, 1, len(rwWrapper.replies))
	require.Nil(t, rwWrapper.replies[0].Error)
	res := extractSubscribeResult(rwWrapper.replies)
	require.Empty(t, res.Offset)
	require.False(t, res.Recovered)
	require.Empty(t, res.Publications)
	require.Equal(t, 1, len(client.Channels()))
	require.Equal(t, 1, len(client.ChannelsWithContext()))

	rwWrapper = testReplyWriterWrapper()
	err = client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test2",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Equal(t, 2, len(client.Channels()))
	require.Equal(t, 1, node.Hub().NumClients())
	require.Equal(t, 2, node.Hub().NumChannels())

	rwWrapper = testReplyWriterWrapper()
	err = client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test2",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, ErrorAlreadySubscribed, err)
}

func TestClientSubscribeBrokerErrorOnSubscribe(t *testing.T) {
	t.Parallel()
	broker := NewTestBroker()
	broker.errorOnSubscribe = true
	node := nodeWithBroker(broker)
	defer func() { _ = node.Shutdown(context.Background()) }()

	done := make(chan struct{})

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, callback SubscribeCallback) {
			callback(SubscribeReply{}, nil)
		})
		client.OnDisconnect(func(event DisconnectEvent) {
			require.Equal(t, DisconnectServerError.Code, event.Code)
			close(done)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test1",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)

	select {
	case <-time.After(time.Second):
		require.Fail(t, "timeout waiting for channel close")
	case <-done:
	}
}

func TestClientSubscribeBrokerErrorOnStreamTop(t *testing.T) {
	t.Parallel()
	broker := NewTestBroker()
	broker.errorOnHistory = true
	node := nodeWithBroker(broker)
	defer func() { _ = node.Shutdown(context.Background()) }()

	done := make(chan struct{})

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, callback SubscribeCallback) {
			callback(SubscribeReply{
				Options: SubscribeOptions{EnableRecovery: true},
			}, nil)
		})
		client.OnDisconnect(func(event DisconnectEvent) {
			require.Equal(t, DisconnectServerError.Code, event.Code)
			close(done)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test1",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)

	select {
	case <-time.After(time.Second):
		require.Fail(t, "timeout waiting for channel close")
	case <-done:
	}
}

func TestClientSubscribeUnrecoverablePosition(t *testing.T) {
	t.Parallel()
	broker := NewTestBroker()
	node := nodeWithBroker(broker)
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, callback SubscribeCallback) {
			callback(SubscribeReply{
				Options: SubscribeOptions{EnableRecovery: true},
			}, nil)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test1",
		Recover: true,
		Epoch:   "xxx",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Equal(t, 1, len(rwWrapper.replies))
	require.Nil(t, rwWrapper.replies[0].Error)
	res := extractSubscribeResult(rwWrapper.replies)
	require.Empty(t, res.Offset)
	require.Empty(t, res.Epoch)
	require.False(t, res.Recovered)
	require.Empty(t, res.Publications)
}

func TestClientSubscribeRejectUnrecovered(t *testing.T) {
	t.Parallel()
	// When the client sets subscriptionFlagRejectUnrecovered, the server
	// should return ErrorUnrecoverablePosition instead of subscribing
	// with recovered=false.
	broker := NewTestBroker()
	node := nodeWithBroker(broker)
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, callback SubscribeCallback) {
			callback(SubscribeReply{
				Options: SubscribeOptions{EnableRecovery: true},
			}, nil)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	// Without the flag — should get recovered=false (existing behavior).
	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test_no_flag",
		Recover: true,
		Epoch:   "wrong_epoch",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Len(t, rwWrapper.replies, 1)
	require.Nil(t, rwWrapper.replies[0].Error)
	res := extractSubscribeResult(rwWrapper.replies)
	require.False(t, res.Recovered)

	// With the flag — should get ErrorUnrecoverablePosition error.
	rwWrapper = testReplyWriterWrapper()
	err = client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test_with_flag",
		Recover: true,
		Epoch:   "wrong_epoch",
		Flag:    subscriptionFlagRejectUnrecovered,
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Len(t, rwWrapper.replies, 1)
	require.NotNil(t, rwWrapper.replies[0].Error)
	require.Equal(t, ErrorUnrecoverablePosition.Code, rwWrapper.replies[0].Error.Code)
}

func TestClientSubscribeRejectUnrecovered_SuccessfulRecovery(t *testing.T) {
	t.Parallel()
	// When recovery succeeds, the flag should not interfere — normal result.
	node := nodeWithTestBroker()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, callback SubscribeCallback) {
			callback(SubscribeReply{
				Options: SubscribeOptions{EnableRecovery: true},
			}, nil)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	// First subscribe without recovery to get the epoch.
	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test_recover_ok",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Nil(t, rwWrapper.replies[0].Error)
	res := rwWrapper.replies[0].Subscribe
	epoch := res.Epoch
	offset := res.Offset

	// Resubscribe with correct position + flag — should succeed.
	rwWrapper = testReplyWriterWrapper()
	err = client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test_recover_ok_2",
		Recover: true,
		Epoch:   epoch,
		Offset:  offset,
		Flag:    subscriptionFlagRejectUnrecovered,
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Len(t, rwWrapper.replies, 1)
	require.Nil(t, rwWrapper.replies[0].Error)
	res = rwWrapper.replies[0].Subscribe
	require.True(t, res.Recovered)
}

func TestClientSubscribePositionedError(t *testing.T) {
	t.Parallel()
	broker := NewTestBroker()
	broker.errorOnHistory = true
	node := nodeWithBroker(broker)
	defer func() { _ = node.Shutdown(context.Background()) }()

	done := make(chan struct{})

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, callback SubscribeCallback) {
			callback(SubscribeReply{
				Options: SubscribeOptions{EnablePositioning: true},
			}, nil)
		})
		client.OnDisconnect(func(event DisconnectEvent) {
			require.Equal(t, DisconnectServerError.Code, event.Code)
			close(done)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test1",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)

	select {
	case <-time.After(time.Second):
		require.Fail(t, "timeout waiting for channel close")
	case <-done:
	}
}

func TestClientSubscribePositioned(t *testing.T) {
	t.Parallel()
	node := nodeWithTestBroker()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, callback SubscribeCallback) {
			callback(SubscribeReply{
				Options: SubscribeOptions{EnablePositioning: true},
			}, nil)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test1",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)

	require.Nil(t, rwWrapper.replies[0].Error)
	result := rwWrapper.replies[0].Subscribe
	require.NoError(t, err)
	require.True(t, result.Positioned)
}

func TestClientSubscribeBrokerErrorOnRecoverHistory(t *testing.T) {
	t.Parallel()
	broker := NewTestBroker()
	broker.errorOnHistory = true
	node := nodeWithBroker(broker)
	defer func() { _ = node.Shutdown(context.Background()) }()

	done := make(chan struct{})

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, callback SubscribeCallback) {
			callback(SubscribeReply{Options: SubscribeOptions{EnableRecovery: true}}, nil)
		})
		client.OnDisconnect(func(event DisconnectEvent) {
			require.Equal(t, DisconnectServerError.Code, event.Code)
			close(done)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test1",
		Recover: true,
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)

	select {
	case <-time.After(time.Second):
		require.Fail(t, "timeout waiting for channel close")
	case <-done:
	}
}

func TestClientSubscribeDeltaNotAllowed(t *testing.T) {
	t.Parallel()
	n := defaultTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()

	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)
	transport.sink = make(chan []byte, 100)
	transport.setProtocolType(ProtocolTypeJSON)
	transport.setProtocolVersion(ProtocolVersion2)
	client := newTestConnectedClientWithTransport(t, ctx, n, transport, "42")
	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test_channel",
		Delta:   string(DeltaTypeFossil),
	}, &protocol.Command{Id: 1}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Equal(t, 1, len(rwWrapper.replies))
	require.Nil(t, rwWrapper.replies[0].Error)
	res := extractSubscribeResult(rwWrapper.replies)
	require.False(t, res.Delta)
}

// Delta compression isn't used together with tags filters. The server delivered
// publications filtered out for a delta subscriber (to keep its chain of deltas),
// bypassing the filter; with a client or server tags filter delta must not be
// negotiated.
func TestClientSubscribeDeltaNotNegotiatedWithTagsFilter(t *testing.T) {
	t.Parallel()
	fossil := []DeltaType{DeltaTypeFossil}
	tests := []struct {
		name      string
		options   SubscribeOptions
		reqFilter *protocol.FilterNode
		wantDelta bool
	}{
		{name: "no_filter", options: SubscribeOptions{AllowedDeltaTypes: fossil}, wantDelta: true},
		{name: "client_tags_filter", options: SubscribeOptions{AllowedDeltaTypes: fossil, AllowTagsFilter: true}, reqFilter: &protocol.FilterNode{Key: "team", Cmp: "eq", Val: "eng"}},
		{name: "server_tags_filter", options: SubscribeOptions{AllowedDeltaTypes: fossil, ServerTagsFilter: &FilterNode{Key: "team", Cmp: "eq", Val: "eng"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := defaultNodeNoHandlers()
			defer func() { _ = node.Shutdown(context.Background()) }()
			node.OnConnect(func(c *Client) {
				c.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
					cb(SubscribeReply{Options: tt.options}, nil)
				})
			})
			client := newTestClientV2(t, node, "u")
			connectClientV2(t, client)
			rw := testReplyWriterWrapper()
			require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{
				Channel: "ch", Delta: string(DeltaTypeFossil), Tf: tt.reqFilter,
			}, &protocol.Command{Id: 1}, time.Now(), rw.rw))
			require.Len(t, rw.replies, 1)
			require.Nil(t, rw.replies[0].Error)
			require.Equal(t, tt.wantDelta, rw.replies[0].Subscribe.Delta)
		})
	}
}

// A subscriber requesting delta got the publications its server tags filter
// excludes.
func TestClientSubscribeDeltaWithServerTagsFilterGetsFilteredPublications(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	node.OnConnect(func(c *Client) {
		c.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{
				EnableRecovery:    true,
				AllowedDeltaTypes: []DeltaType{DeltaTypeFossil},
				ServerTagsFilter:  &FilterNode{Key: "team", Cmp: "eq", Val: "eng"},
			}}, nil)
		})
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transport := newTestTransport(cancel)
	transport.sink = make(chan []byte, 100)
	transport.setProtocolType(ProtocolTypeJSON)
	transport.setProtocolVersion(ProtocolVersion2)
	client := newTestConnectedClientWithTransport(t, ctx, node, transport, "u")
	rw := testReplyWriterWrapper()
	require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "ch", Delta: string(DeltaTypeFossil),
	}, &protocol.Command{Id: 1}, time.Now(), rw.rw))
	require.Len(t, rw.replies, 1)
	require.Nil(t, rw.replies[0].Error)

	for _, team := range []string{"sales", "eng"} {
		_, err := node.Publish("ch", []byte(`{"team":"`+team+`"}`),
			WithHistory(10, time.Minute), WithTags(map[string]string{"team": team}), WithDelta(true))
		require.NoError(t, err)
	}
	timeout := time.After(2 * time.Second)
	for {
		select {
		case data := <-transport.sink:
			require.NotContains(t, string(data), "sales", "publication excluded by the server tags filter delivered")
			if strings.Contains(string(data), "eng") {
				return
			}
		case <-timeout:
			require.Fail(t, "timeout waiting for the eng publication")
		}
	}
}

// A sub refresh setting a server tags filter on a subscription with delta
// compression hot-swapped the filter, which isn't applied to delta subscribers.
// The subscription must resubscribe instead, which doesn't negotiate delta. The
// refresh command is still replied to.
func TestSubRefreshServerTagsFilterResubscribesDeltaSubscription(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		return ConnectReply{ClientSideRefresh: true, Credentials: &Credentials{UserID: "user1"}}, nil
	})
	unsubscribeCh := make(chan UnsubscribeEvent, 1)
	// The number of replies to the refresh when the subscription is unsubscribed.
	repliesOnUnsubscribe := make(chan int, 1)
	refreshRW := testReplyWriterWrapper()
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options: SubscribeOptions{
					ExpireAt:          time.Now().Unix() + 60,
					AllowedDeltaTypes: []DeltaType{DeltaTypeFossil},
				},
				ClientSideRefresh: true,
			}, nil)
		})
		client.OnSubRefresh(func(e SubRefreshEvent, cb SubRefreshCallback) {
			cb(SubRefreshReply{
				ExpireAt:         time.Now().Unix() + 60,
				ServerTagsFilter: &FilterNode{Key: "team", Cmp: "eq", Val: "eng"},
			}, nil)
		})
		client.OnUnsubscribe(func(e UnsubscribeEvent) {
			unsubscribeCh <- e
			repliesOnUnsubscribe <- len(refreshRW.replies)
		})
	})
	client := newTestConnectedClientV2(t, node, "user1")
	rw := testReplyWriterWrapper()
	require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "ch", Delta: string(DeltaTypeFossil),
	}, &protocol.Command{Id: 1}, time.Now(), rw.rw))
	require.Len(t, rw.replies, 1)
	require.True(t, rw.replies[0].Subscribe.Delta)

	require.NoError(t, client.handleSubRefresh(&protocol.SubRefreshRequest{
		Channel: "ch", Token: "new_token",
	}, &protocol.Command{Id: 2}, time.Now(), refreshRW.rw))
	select {
	case e := <-unsubscribeCh:
		require.Equal(t, UnsubscribeCodeInsufficient, e.Code)
	case <-time.After(time.Second):
		require.Fail(t, "delta subscription not resubscribed after the server tags filter was set")
	}
	require.Equal(t, 1, <-repliesOnUnsubscribe, "sub refresh must be replied to before the unsubscribe")
	require.Len(t, refreshRW.replies, 1)
	require.Nil(t, refreshRW.replies[0].Error)
	require.NotNil(t, refreshRW.replies[0].SubRefresh)
}

// History is not filtered by a server tags filter, so a subscriber narrowed by
// one is refused history: it would read exactly what the filter withholds.
// Without a filter history is answered as usual.
func TestClientHistoryRefusedWithServerTagsFilter(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			opts := SubscribeOptions{}
			if e.Channel == "filtered" {
				opts.ServerTagsFilter = &FilterNode{Key: "team", Cmp: "eq", Val: "eng"}
			}
			cb(SubscribeReply{Options: opts}, nil)
		})
		client.OnHistory(func(e HistoryEvent, cb HistoryCallback) {
			cb(HistoryReply{}, nil)
		})
	})
	client := newTestConnectedClientV2(t, node, "user1")
	for _, ch := range []string{"filtered", "plain"} {
		_, err := node.Publish(ch, []byte(`{}`), WithHistory(10, time.Minute), WithTags(map[string]string{"team": "sales"}))
		require.NoError(t, err)
		rw := testReplyWriterWrapper()
		require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{Channel: ch}, &protocol.Command{Id: 1}, time.Now(), rw.rw))
		require.Len(t, rw.replies, 1)
		require.Nil(t, rw.replies[0].Error)
	}

	rw := testReplyWriterWrapper()
	err := client.handleHistory(&protocol.HistoryRequest{Channel: "filtered"}, &protocol.Command{}, time.Now(), rw.rw)
	require.Equal(t, ErrorPermissionDenied, err)
	require.Empty(t, rw.replies)

	rw = testReplyWriterWrapper()
	require.NoError(t, client.handleHistory(&protocol.HistoryRequest{Channel: "plain"}, &protocol.Command{}, time.Now(), rw.rw))
	require.Len(t, rw.replies, 1)
	require.Nil(t, rw.replies[0].Error)
	require.Len(t, rw.replies[0].History.Publications, 0)
	require.Equal(t, uint64(1), rw.replies[0].History.Offset)
}

// A sub refresh which narrows a subscription with a server tags filter makes
// the subscription one which is refused history from then on.
func TestClientHistoryRefusedAfterSubRefreshSetsServerTagsFilter(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		return ConnectReply{ClientSideRefresh: true, Credentials: &Credentials{UserID: "user1"}}, nil
	})
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options:           SubscribeOptions{ExpireAt: time.Now().Unix() + 60},
				ClientSideRefresh: true,
			}, nil)
		})
		client.OnSubRefresh(func(e SubRefreshEvent, cb SubRefreshCallback) {
			cb(SubRefreshReply{
				ExpireAt:         time.Now().Unix() + 60,
				ServerTagsFilter: &FilterNode{Key: "team", Cmp: "eq", Val: "eng"},
			}, nil)
		})
		client.OnHistory(func(e HistoryEvent, cb HistoryCallback) {
			cb(HistoryReply{}, nil)
		})
	})
	client := newTestConnectedClientV2(t, node, "user1")
	rw := testReplyWriterWrapper()
	require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{Channel: "ch"}, &protocol.Command{Id: 1}, time.Now(), rw.rw))
	require.Len(t, rw.replies, 1)
	require.Nil(t, rw.replies[0].Error)

	rw = testReplyWriterWrapper()
	require.NoError(t, client.handleHistory(&protocol.HistoryRequest{Channel: "ch"}, &protocol.Command{}, time.Now(), rw.rw))
	require.Len(t, rw.replies, 1)
	require.Nil(t, rw.replies[0].Error)

	refreshRW := testReplyWriterWrapper()
	require.NoError(t, client.handleSubRefresh(&protocol.SubRefreshRequest{
		Channel: "ch", Token: "new_token",
	}, &protocol.Command{}, time.Now(), refreshRW.rw))
	require.Len(t, refreshRW.replies, 1)
	require.Nil(t, refreshRW.replies[0].Error)

	rw = testReplyWriterWrapper()
	err := client.handleHistory(&protocol.HistoryRequest{Channel: "ch"}, &protocol.Command{}, time.Now(), rw.rw)
	require.Equal(t, ErrorPermissionDenied, err)
}

// A subscription refreshed on the server side, when it expires, takes the server
// tags filter of the refresh reply as one refreshed by the client does: the
// filter was ignored there before.
func TestClientServerSideSubRefreshSetsServerTagsFilter(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		return ConnectReply{Credentials: &Credentials{UserID: "user1"}}, nil
	})
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{ExpireAt: time.Now().Unix() + 60}}, nil)
		})
		client.OnSubRefresh(func(e SubRefreshEvent, cb SubRefreshCallback) {
			cb(SubRefreshReply{
				ExpireAt:         time.Now().Unix() + 7200,
				ServerTagsFilter: &FilterNode{Key: "team", Cmp: "eq", Val: "eng"},
			}, nil)
		})
		client.OnHistory(func(e HistoryEvent, cb HistoryCallback) {
			cb(HistoryReply{}, nil)
		})
	})
	client := newTestConnectedClientV2(t, node, "user1")
	rw := testReplyWriterWrapper()
	require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{Channel: "ch"}, &protocol.Command{Id: 1}, time.Now(), rw.rw))
	require.Len(t, rw.replies, 1)
	require.Nil(t, rw.replies[0].Error)

	client.mu.RLock()
	chCtx := client.channels["ch"]
	client.mu.RUnlock()
	require.False(t, channelHasFlag(chCtx.flags, flagServerTagsFilter))

	node.mu.Lock()
	node.nowTimeGetter = func() time.Time { return time.Now().Add(time.Hour) }
	node.mu.Unlock()
	refreshed := make(chan bool, 1)
	client.checkSubscriptionExpiration("ch", chCtx, 0, func(ok bool) { refreshed <- ok })
	require.True(t, <-refreshed)

	client.mu.RLock()
	chCtx = client.channels["ch"]
	client.mu.RUnlock()
	require.True(t, channelHasFlag(chCtx.flags, flagServerTagsFilter))

	// The hub entry of the refreshed subscription filters publications with it.
	shard := node.hub.subShards[index("ch", numHubShards)]
	shard.mu.RLock()
	sub := shard.subs["ch"][client.uid]
	shard.mu.RUnlock()
	require.Equal(t, chCtx.subGen, sub.subGen)
	require.NotNil(t, sub.serverTagsFilter)
	require.Equal(t, filter.Hash(&FilterNode{Key: "team", Cmp: "eq", Val: "eng"}), sub.serverTagsFilter.hash)

	rw = testReplyWriterWrapper()
	err := client.handleHistory(&protocol.HistoryRequest{Channel: "ch"}, &protocol.Command{}, time.Now(), rw.rw)
	require.Equal(t, ErrorPermissionDenied, err)
}

// A delta subscription refreshed on the server side with a server tags filter
// resubscribes, as one refreshed by the client does: delta compression isn't
// used together with a server tags filter.
func TestClientServerSideSubRefreshServerTagsFilterResubscribesDeltaSubscription(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		return ConnectReply{Credentials: &Credentials{UserID: "user1"}}, nil
	})
	unsubscribeCh := make(chan UnsubscribeEvent, 1)
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options: SubscribeOptions{
					ExpireAt:          time.Now().Unix() + 60,
					AllowedDeltaTypes: []DeltaType{DeltaTypeFossil},
				},
			}, nil)
		})
		client.OnSubRefresh(func(e SubRefreshEvent, cb SubRefreshCallback) {
			cb(SubRefreshReply{
				ExpireAt:         time.Now().Unix() + 7200,
				ServerTagsFilter: &FilterNode{Key: "team", Cmp: "eq", Val: "eng"},
			}, nil)
		})
		client.OnUnsubscribe(func(e UnsubscribeEvent) { unsubscribeCh <- e })
	})
	client := newTestConnectedClientV2(t, node, "user1")
	rw := testReplyWriterWrapper()
	require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "ch", Delta: string(DeltaTypeFossil),
	}, &protocol.Command{Id: 1}, time.Now(), rw.rw))
	require.Len(t, rw.replies, 1)
	require.True(t, rw.replies[0].Subscribe.Delta)

	client.mu.RLock()
	chCtx := client.channels["ch"]
	client.mu.RUnlock()

	node.mu.Lock()
	node.nowTimeGetter = func() time.Time { return time.Now().Add(time.Hour) }
	node.mu.Unlock()
	refreshed := make(chan bool, 1)
	client.checkSubscriptionExpiration("ch", chCtx, 0, func(ok bool) { refreshed <- ok })
	require.True(t, <-refreshed)

	select {
	case e := <-unsubscribeCh:
		require.Equal(t, UnsubscribeCodeInsufficient, e.Code)
		require.Equal(t, "ch", e.Channel)
	case <-time.After(time.Second):
		require.Fail(t, "delta subscription not resubscribed after the server tags filter was set")
	}
}

// Publications from SubscribeReply were sent with raw data to a JSON client with
// fossil delta, which expects the data of such a subscription as a JSON string,
// as recovered and live publications are sent.
func TestClientSubscribeReplyPublicationsWithDelta(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		protocol ProtocolType
		delta    bool
		wantData string
	}{
		{name: "json_delta", protocol: ProtocolTypeJSON, delta: true, wantData: `"{\"state\":\"full\"}"`},
		{name: "json_no_delta", protocol: ProtocolTypeJSON, wantData: `{"state":"full"}`},
		{name: "protobuf_delta", protocol: ProtocolTypeProtobuf, delta: true, wantData: `{"state":"full"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := defaultNodeNoHandlers()
			defer func() { _ = node.Shutdown(context.Background()) }()
			node.OnConnect(func(c *Client) {
				c.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
					cb(SubscribeReply{
						Options:      SubscribeOptions{AllowedDeltaTypes: []DeltaType{DeltaTypeFossil}},
						Publications: []*Publication{{Data: []byte(`{"state":"full"}`)}},
					}, nil)
				})
			})
			transport := newTestTransport(func() {})
			transport.setProtocolType(tt.protocol)
			transport.setProtocolVersion(ProtocolVersion2)
			client := newTestConnectedClientWithTransport(t, context.Background(), node, transport, "u")
			req := &protocol.SubscribeRequest{Channel: "ch"}
			if tt.delta {
				req.Delta = string(DeltaTypeFossil)
			}
			rw := testReplyWriterWrapper()
			require.NoError(t, client.handleSubscribe(req, &protocol.Command{Id: 1}, time.Now(), rw.rw))
			res := extractSubscribeResult(rw.replies)
			require.Equal(t, tt.delta, res.Delta)
			require.Len(t, res.Publications, 1)
			require.False(t, res.Publications[0].Delta)
			require.Equal(t, tt.wantData, string(res.Publications[0].Data))
		})
	}
}

func TestClientSubscribeUnknownDelta(t *testing.T) {
	t.Parallel()
	n := deltaTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()

	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)
	transport.sink = make(chan []byte, 100)
	transport.setProtocolType(ProtocolTypeJSON)
	transport.setProtocolVersion(ProtocolVersion2)
	client := newTestConnectedClientWithTransport(t, ctx, n, transport, "42")
	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test_channel",
		Delta:   "invalid",
	}, &protocol.Command{Id: 1}, time.Now(), rwWrapper.rw)
	require.Equal(t, DisconnectBadRequest, err)
}

func testUnexpectedOffsetEpochProtocolV2(t *testing.T, offset uint64, epoch string) {
	t.Parallel()
	broker := NewTestBroker()
	node := nodeWithBroker(broker)
	defer func() { _ = node.Shutdown(context.Background()) }()

	done := make(chan struct{})

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, callback SubscribeCallback) {
			callback(SubscribeReply{Options: SubscribeOptions{EnableRecovery: true}}, nil)
		})
		client.OnUnsubscribe(func(event UnsubscribeEvent) {
			require.Equal(t, UnsubscribeCodeInsufficient, event.Code)
			close(done)
		})
	})

	client := newTestClientV2(t, node, "42")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test",
		Recover: true,
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)

	err = node.handlePublication("test", StreamPosition{offset, epoch}, &Publication{
		Offset: offset,
		Data:   []byte(`{}`),
	}, nil, nil)
	require.NoError(t, err)

	select {
	case <-time.After(time.Second):
		require.Fail(t, "timeout waiting for channel close")
	case <-done:
	}
}

func TestClientUnexpectedOffsetEpochClientV2(t *testing.T) {
	// Helper testUnexpectedOffsetEpochProtocolV2 calls t.Parallel() itself.
	// Only wrong_offset triggers insufficient state. The "wrong_epoch" case
	// (channel epoch="" + pub epoch="xyz") now adopts the epoch instead of
	// disconnecting — this supports subscribing via a lagging read replica
	// that doesn't have the meta row yet. See the empty-epoch adoption
	// logic in client.go and TestEmptyEpochAdoption_AllChannelTypes.
	testUnexpectedOffsetEpochProtocolV2(t, 2, "")
}

func TestClientSubscribeValidateErrors(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	node.config.ClientChannelLimit = 1
	node.config.ChannelMaxLength = 10
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, callback SubscribeCallback) {
			callback(SubscribeReply{}, nil)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test2_very_long_channel_name",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, ErrorBadRequest, err)

	subscribeClientV2(t, client, "test1")

	rwWrapper = testReplyWriterWrapper()
	err = client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test2",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, ErrorLimitExceeded, err)

	rwWrapper = testReplyWriterWrapper()
	err = client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, DisconnectBadRequest, err)
}

func TestClientSubscribeNoChannelContext(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	transport := newTestTransport(func() {})
	transport.sink = make(chan []byte, 100)
	ctx := context.Background()
	newCtx := SetCredentials(ctx, &Credentials{UserID: "42"})
	client, _ := newClient(t, newCtx, node, transport)

	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()

	subCtx := client.subscribeCmd(&protocol.SubscribeRequest{
		Channel: "test",
	}, SubscribeReply{}, &protocol.Command{}, false, time.Now(), rwWrapper.rw)
	require.Equal(t, &DisconnectServerError, subCtx.disconnect)
}

func TestClientSubscribeReceivePublication(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	transport := newTestTransport(func() {})
	transport.sink = make(chan []byte, 100)
	ctx := context.Background()
	newCtx := SetCredentials(ctx, &Credentials{UserID: "42"})
	client, _ := newClient(t, newCtx, node, transport)

	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()

	client.channels["test"] = ChannelContext{}
	subCtx := client.subscribeCmd(&protocol.SubscribeRequest{
		Channel: "test",
	}, SubscribeReply{}, &protocol.Command{}, false, time.Now(), rwWrapper.rw)
	require.Nil(t, subCtx.disconnect)
	require.Nil(t, rwWrapper.replies[0].Error)

	done := make(chan struct{})
	go func() {
		for data := range transport.sink {
			if strings.Contains(string(data), "test message") {
				close(done)
			}
		}
	}()

	_, err := node.Publish("test", []byte(`{"text": "test message"}`))
	require.NoError(t, err)

	select {
	case <-time.After(time.Second):
		require.Fail(t, "timeout receiving publication")
	case <-done:
	}
}

// A publication without offset which comes after the subscribe reply was written
// reaches the client: it is published here while the reply is written, before
// the subscription's buffer is stopped.
func TestClientSubscribeReceivePublicationWithoutOffsetAfterReply(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"plain", "positioning"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			node := defaultTestNode()
			defer func() { _ = node.Shutdown(context.Background()) }()
			transport := newTestTransport(func() {})
			transport.sink = make(chan []byte, 100)
			newCtx := SetCredentials(context.Background(), &Credentials{UserID: "42"})
			client, _ := newClient(t, newCtx, node, transport)
			connectClientV2(t, client)

			rw := &replyWriter{write: func(rep *protocol.Reply) {
				_, err := node.Publish("test", []byte(`{"text": "after reply"}`))
				require.NoError(t, err)
			}}
			client.channels["test"] = ChannelContext{}
			subCtx := client.subscribeCmd(&protocol.SubscribeRequest{
				Channel: "test",
			}, SubscribeReply{Options: SubscribeOptions{EnablePositioning: name == "positioning"}}, &protocol.Command{}, false, time.Now(), rw)
			require.Nil(t, subCtx.disconnect)
			require.Nil(t, subCtx.err)

			timeout := time.After(time.Second)
			for {
				select {
				case data := <-transport.sink:
					if strings.Contains(string(data), "after reply") {
						return
					}
				case <-timeout:
					require.Fail(t, "publication published after the subscribe reply was lost")
				}
			}
		})
	}
}

func TestClientSubscribeReceivePublicationWithOffset(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	transport := newTestTransport(func() {})
	transport.sink = make(chan []byte, 100)
	ctx := context.Background()
	newCtx := SetCredentials(ctx, &Credentials{UserID: "42"})
	client, _ := newClient(t, newCtx, node, transport)

	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()

	client.channels["test"] = ChannelContext{}
	subCtx := client.subscribeCmd(&protocol.SubscribeRequest{
		Channel: "test",
	}, SubscribeReply{}, &protocol.Command{}, false, time.Now(), rwWrapper.rw)
	require.Nil(t, subCtx.disconnect)
	require.Nil(t, rwWrapper.replies[0].Error)

	done := make(chan struct{})
	go func() {
		var offset uint64 = 1
		for data := range transport.sink {
			if strings.Contains(string(data), "test message") {
				dec := json.NewDecoder(strings.NewReader(string(data)))
				for {
					var push struct {
						Push struct {
							Channel string
							Pub     struct {
								Data   struct{}
								Offset uint64
							}
						}
					}
					err := dec.Decode(&push)
					if err == io.EOF {
						break
					}
					require.NoError(t, err)
					if push.Push.Pub.Offset != offset {
						require.Fail(t, fmt.Sprintf("wrong offset: %d != %d", push.Push.Pub.Offset, offset))
					}
					offset++
					if offset > 3 {
						close(done)
					}
				}
			}
		}
	}()

	// Send 3 publications, expect client to receive them with
	// incremental sequence numbers.
	_, err := node.Publish("test", []byte(`{"text": "test message 1"}`), WithHistory(10, time.Minute))
	require.NoError(t, err)
	_, err = node.Publish("test", []byte(`{"text": "test message 2"}`), WithHistory(10, time.Minute))
	require.NoError(t, err)
	_, err = node.Publish("test", []byte(`{"text": "test message 3"}`), WithHistory(10, time.Minute))
	require.NoError(t, err)

	select {
	case <-time.After(time.Second):
		require.Fail(t, "timeout receiving publications")
	case <-done:
	}
}

func TestUserConnectionLimit(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	node.config.UserConnectionLimit = 1
	defer func() { _ = node.Shutdown(context.Background()) }()

	transport := newTestTransport(func() {})
	ctx := context.Background()
	newCtx := SetCredentials(ctx, &Credentials{UserID: "42"})

	client, _ := newClient(t, newCtx, node, transport)
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	anotherClient, _ := newClient(t, newCtx, node, transport)
	err := anotherClient.connectCmd(&protocol.ConnectRequest{}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, DisconnectConnectionLimit, err)
}

type testContextKey int

var keyTest testContextKey = 1

func TestConnectingReply(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		newCtx := context.WithValue(ctx, keyTest, "val")
		return ConnectReply{
			Context: newCtx,
			Data:    []byte("{}"),
			Credentials: &Credentials{
				UserID: "12",
			},
		}, nil
	})

	done := make(chan struct{})

	node.OnConnect(func(c *Client) {
		v, ok := c.Context().Value(keyTest).(string)
		require.True(t, ok)
		require.Equal(t, "val", v)
		require.Equal(t, "12", c.UserID())
		close(done)
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	select {
	case <-time.After(time.Second):
		require.Fail(t, "timeout waiting for channel close")
	case <-done:
	}
}

func TestClientStorage(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		return ConnectReply{
			Credentials: &Credentials{
				UserID: "12",
			},
			Storage: map[string]any{
				"test": 1,
			},
		}, nil
	})

	done := make(chan struct{})

	node.OnConnect(func(c *Client) {
		storage, release := c.AcquireStorage()
		defer release(storage)
		require.Equal(t, 1, storage["test"])
		storage["test"] = 2
		close(done)
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	select {
	case <-time.After(time.Second):
		require.Fail(t, "timeout waiting for channel close")
	case <-done:
	}

	storage, release := client.AcquireStorage()
	defer release(storage)
	require.Equal(t, 2, storage["test"])
}

func TestClientStorageNotNil(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		return ConnectReply{
			Credentials: &Credentials{
				UserID: "12",
			},
		}, nil
	})

	done := make(chan struct{})

	node.OnConnect(func(c *Client) {
		storage, release := c.AcquireStorage()
		defer release(storage)
		require.NotNil(t, storage)
		close(done)
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	select {
	case <-time.After(time.Second):
		require.Fail(t, "timeout waiting for channel close")
	case <-done:
	}
}

// TestServerSideSubscriptionsNilSubRequest checks that a connect request which
// has a nil entry for a server-side subscription channel is handled like one
// which has no entry for it.
func TestServerSideSubscriptionsNilSubRequest(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnecting(func(context.Context, ConnectEvent) (ConnectReply, error) {
		return ConnectReply{
			Credentials:   &Credentials{UserID: "42"},
			Subscriptions: map[string]SubscribeOptions{"server-side-1": {}},
		}, nil
	})
	transport := newTestTransport(func() {})
	transport.sink = make(chan []byte, 100)
	client, err := newClient(t, context.Background(), node, transport)
	require.NoError(t, err)

	cmd, err := protocol.NewJSONCommandDecoder([]byte(`{"id":1,"connect":{"subs":{"server-side-1":null}}}`)).Decode()
	require.NotNil(t, cmd, err)
	require.Contains(t, cmd.Connect.Subs, "server-side-1")

	rwWrapper := testReplyWriterWrapper()
	err = client.connectCmd(cmd.Connect, cmd, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Nil(t, rwWrapper.replies[0].Error)
	require.Contains(t, rwWrapper.replies[0].Connect.Subs, "server-side-1")
}

func TestServerSideSubscriptions(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		Name           string
		Unidirectional bool
		ProtoVersion   ProtocolVersion
	}{
		{"bidi-v2", false, ProtocolVersion2},
		{"uni-v2", true, ProtocolVersion2},
	}

	for _, tt := range testCases {
		t.Run(tt.Name, func(t *testing.T) {
			node := defaultTestNode()
			defer func() { _ = node.Shutdown(context.Background()) }()

			node.OnConnecting(func(context.Context, ConnectEvent) (ConnectReply, error) {
				return ConnectReply{
					WriteDelay:        50 * time.Millisecond,
					ReplyWithoutQueue: true,
					Subscriptions: map[string]SubscribeOptions{
						"server-side-1":  {},
						"$server-side-2": {},
					},
				}, nil
			})
			transport := newTestTransport(func() {})
			transport.setUnidirectional(tt.Unidirectional)
			transport.setProtocolVersion(tt.ProtoVersion)
			transport.sink = make(chan []byte, 100)
			ctx := context.Background()
			newCtx := SetCredentials(ctx, &Credentials{UserID: "42"})
			client, _ := newClient(t, newCtx, node, transport)
			if !tt.Unidirectional {
				connectClientV2(t, client)
			} else {
				client.Connect(ConnectRequest{
					Subs: map[string]SubscribeRequest{
						"server-side-1": {
							Recover: true,
							Epoch:   "test",
							Offset:  0,
						},
					},
				})
			}

			_ = client.Subscribe("server-side-3")
			_, err := node.Publish("server-side-1", []byte(`{"text": "test message 1"}`))
			require.NoError(t, err)
			_, err = node.Publish("$server-side-2", []byte(`{"text": "test message 2"}`))
			require.NoError(t, err)
			_, err = node.Publish("server-side-3", []byte(`{"text": "test message 3"}`))
			require.NoError(t, err)

			done := make(chan struct{})
			go func() {
				var i int
				for data := range transport.sink {
					if strings.Contains(string(data), "test message 1") {
						i++
					}
					if strings.Contains(string(data), "test message 2") {
						i++
					}
					if strings.Contains(string(data), "test message 3") {
						i++
					}
					if i == 3 {
						close(done)
						return
					}
				}
			}()

			select {
			case <-time.After(time.Second):
				require.Fail(t, "timeout receiving publication")
			case <-done:
			}
		})
	}
}

func TestServerSideSubscriptionServerInitiatedCacheRecovery(t *testing.T) {
	// A server-side subscription with EnableRecovery + RecoveryModeCache + Recover
	// must deliver the latest publication on connect even though the client does not
	// send any recover flag/position itself (e.g. a unidirectional client which does
	// not know channels at all). See https://github.com/centrifugal/centrifugo/issues/1156.
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	const channel = "server-side-cache"

	node.OnConnecting(func(context.Context, ConnectEvent) (ConnectReply, error) {
		return ConnectReply{
			Subscriptions: map[string]SubscribeOptions{
				channel: {
					EnableRecovery:   true,
					RecoveryMode:     RecoveryModeCache,
					AutoCacheRecover: true,
				},
			},
		}, nil
	})

	// Populate channel history with the latest publication before client connects.
	_, err := node.Publish(channel, []byte(`{"input": "latest"}`), WithHistory(1, time.Minute))
	require.NoError(t, err)

	transport := newTestTransport(func() {})
	ctx := SetCredentials(context.Background(), &Credentials{UserID: "42"})
	client, _ := newClient(t, ctx, node, transport)

	rwWrapper := testReplyWriterWrapper()
	// Note: no Subs in the connect request - the client does not request recovery.
	err = client.connectCmd(&protocol.ConnectRequest{}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)

	result := extractConnectReply(rwWrapper.replies)
	require.Contains(t, result.Subs, channel)
	subResult := result.Subs[channel]
	require.True(t, subResult.Recoverable)
	require.True(t, subResult.Recovered, "server-side subscription must be recovered without client recover request")
	require.True(t, subResult.WasRecovering, "forced recovery must report was_recovering so the recovered=>was_recovering invariant holds")
	require.Len(t, subResult.Publications, 1)
	require.Equal(t, `{"input": "latest"}`, string(subResult.Publications[0].Data))
}

func TestServerSideSubscriptionForcedCacheRecoveryEmpty(t *testing.T) {
	// Forced recovery on an empty cache must not deliver publications and must report
	// recovered=false (but still was_recovering=true).
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	const channel = "server-side-cache-empty"

	node.OnConnecting(func(context.Context, ConnectEvent) (ConnectReply, error) {
		return ConnectReply{
			Subscriptions: map[string]SubscribeOptions{
				channel: {
					EnableRecovery:   true,
					RecoveryMode:     RecoveryModeCache,
					AutoCacheRecover: true,
				},
			},
		}, nil
	})

	transport := newTestTransport(func() {})
	ctx := SetCredentials(context.Background(), &Credentials{UserID: "42"})
	client, _ := newClient(t, ctx, node, transport)

	rwWrapper := testReplyWriterWrapper()
	err := client.connectCmd(&protocol.ConnectRequest{}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)

	result := extractConnectReply(rwWrapper.replies)
	require.Contains(t, result.Subs, channel)
	subResult := result.Subs[channel]
	require.True(t, subResult.Recoverable)
	require.False(t, subResult.Recovered)
	require.True(t, subResult.WasRecovering)
	require.Empty(t, subResult.Publications)
}

func TestClientSubscribeForcedRecoveryIgnoredInStream(t *testing.T) {
	// Forced recovery (SubscribeOptions.Recover) only applies in cache recovery mode. In
	// stream recovery mode it must be ignored when the client supplies no position: forcing
	// recovery there can't preserve continuity and would break the "recovered=false implies no
	// publications" contract. So no recovery is attempted and no history is delivered – the
	// subscription just starts positioned at the current stream top.
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	const channel = "test-stream"

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options: SubscribeOptions{
					EnableRecovery:    true,
					RecoveryMode:      RecoveryModeStream,
					EnablePositioning: true,
					AutoCacheRecover:  true,
				},
			}, nil)
		})
	})

	for i := 0; i < 3; i++ {
		_, err := node.Publish(channel, []byte(`{"input": "msg"}`), WithHistory(10, time.Minute))
		require.NoError(t, err)
	}

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	// Note: no Recover flag and no position in the subscribe request.
	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: channel,
	}, &protocol.Command{Id: 1}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)

	result := rwWrapper.replies[0].Subscribe
	require.NotNil(t, result)
	require.True(t, result.Recoverable, "positioning is still enabled")
	require.False(t, result.WasRecovering, "forced recovery must be ignored in stream mode")
	require.False(t, result.Recovered)
	require.Empty(t, result.Publications, "no history must be delivered for forced recovery in stream mode")
	require.Equal(t, uint64(3), result.Offset, "subscription starts at the current stream top")
}

func TestClientSubscribeStreamClientRecoveryStillWorks(t *testing.T) {
	// Gating forced recovery to cache mode must not affect normal client-initiated stream
	// recovery: a client that supplies a position still recovers missed publications.
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	const channel = "test-stream-client-recovery"

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options: SubscribeOptions{
					EnableRecovery:    true,
					RecoveryMode:      RecoveryModeStream,
					EnablePositioning: true,
				},
			}, nil)
		})
	})

	res1, err := node.Publish(channel, []byte(`{"n": 1}`), WithHistory(10, time.Minute))
	require.NoError(t, err)
	_, err = node.Publish(channel, []byte(`{"n": 2}`), WithHistory(10, time.Minute))
	require.NoError(t, err)
	_, err = node.Publish(channel, []byte(`{"n": 3}`), WithHistory(10, time.Minute))
	require.NoError(t, err)

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	err = client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: channel,
		Recover: true,
		Offset:  res1.Offset,
		Epoch:   res1.Epoch,
	}, &protocol.Command{Id: 1}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)

	result := rwWrapper.replies[0].Subscribe
	require.NotNil(t, result)
	require.True(t, result.WasRecovering)
	require.True(t, result.Recovered, "client-initiated stream recovery from a position must still work")
	require.Len(t, result.Publications, 2)
	require.Equal(t, `{"n": 2}`, string(result.Publications[0].Data))
	require.Equal(t, `{"n": 3}`, string(result.Publications[1].Data))
}

func TestClientSubscribeForcedCacheRecovery(t *testing.T) {
	// A client-side subscription with EnableRecovery + RecoveryModeCache + Recover must
	// deliver the latest publication even though the client did not set the recover flag
	// (i.e. did not provide an empty `since`). See
	// https://github.com/centrifugal/centrifugo/issues/1156.
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	const channel = "test"

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options: SubscribeOptions{
					EnableRecovery:    true,
					RecoveryMode:      RecoveryModeCache,
					EnablePositioning: true,
					AutoCacheRecover:  true,
				},
			}, nil)
		})
	})

	_, err := node.Publish(channel, []byte(`{"input": "latest"}`), WithHistory(1, time.Minute))
	require.NoError(t, err)

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	// Note: no Recover flag in the subscribe request.
	err = client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: channel,
	}, &protocol.Command{Id: 1}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)

	require.True(t, len(rwWrapper.replies) > 0)
	result := rwWrapper.replies[0].Subscribe
	require.NotNil(t, result)
	require.True(t, result.Recoverable)
	require.True(t, result.Recovered, "subscription must be recovered without client recover request")
	require.True(t, result.WasRecovering, "forced recovery must report was_recovering")
	require.Len(t, result.Publications, 1)
	require.Equal(t, `{"input": "latest"}`, string(result.Publications[0].Data))
}

func TestClientRefresh(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnecting(func(context.Context, ConnectEvent) (ConnectReply, error) {
		return ConnectReply{}, nil
	})
	transport := newTestTransport(func() {})
	transport.setUnidirectional(true)
	transport.sink = make(chan []byte, 100)
	ctx := context.Background()

	expireAt1 := time.Now().Unix() + 100
	expireAt2 := time.Now().Unix() + 200
	newCtx := SetCredentials(ctx, &Credentials{UserID: "42", ExpireAt: expireAt1})
	client, _ := newClient(t, newCtx, node, transport)

	client.Connect(ConnectRequest{})

	require.Equal(t, expireAt1, client.exp)
	err := client.Refresh()
	require.NoError(t, err)
	require.Zero(t, client.exp)

	done := make(chan struct{})
	go func() {
		for data := range transport.sink {
			if strings.Contains(string(data), `"refresh"`) {
				close(done)
				return
			}
		}
	}()

	select {
	case <-time.After(time.Second):
		require.Fail(t, "timeout waiting for done channel closed")
	case <-done:
	}

	done = make(chan struct{})
	go func() {
		for data := range transport.sink {
			if strings.Contains(string(data), `"refresh"`) && strings.Contains(string(data), `"ttl":`) && strings.Contains(string(data), `"expires":true`) {
				close(done)
				return
			}
		}
	}()

	err = client.Refresh(WithRefreshExpireAt(expireAt2), WithRefreshInfo([]byte("info")))
	require.NoError(t, err)
	require.Equal(t, expireAt2, client.exp)
	require.Equal(t, []byte("info"), client.info)

	select {
	case <-time.After(time.Second):
		require.Fail(t, "timeout waiting for done channel closed 1")
	case <-done:
	}

	done = make(chan struct{})
	go func() {
		for data := range transport.sink {
			if strings.Contains(string(data), `"refresh"`) && strings.Contains(string(data), `"ttl":`) && strings.Contains(string(data), `"expires":true`) {
				close(done)
				return
			}
		}
	}()

	err = node.Refresh("42", WithRefreshExpireAt(expireAt2), WithRefreshInfo([]byte("info")))
	require.NoError(t, err)
	require.Equal(t, expireAt2, client.exp)
	require.Equal(t, []byte("info"), client.info)

	select {
	case <-time.After(time.Second):
		require.Fail(t, "timeout waiting for done channel closed")
	case <-done:
	}

	done = make(chan struct{})
	go func() {
		for data := range transport.sink {
			if strings.Contains(string(data), `"code":3005`) {
				// DisconnectExpired sent.
				close(done)
				return
			}
		}
	}()

	err = client.Refresh(WithRefreshExpired(true))
	require.NoError(t, err)

	select {
	case <-time.After(time.Second):
		require.Fail(t, "timeout waiting for done channel closed")
	case <-done:
	}
}

func TestClientRefreshExpireAtInThePast(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnecting(func(context.Context, ConnectEvent) (ConnectReply, error) {
		return ConnectReply{}, nil
	})
	transport := newTestTransport(func() {})
	transport.setUnidirectional(true)
	transport.sink = make(chan []byte, 100)
	ctx := context.Background()

	expireAt1 := time.Now().Unix() + 100
	expireAt2 := time.Now().Unix() - 200
	newCtx := SetCredentials(ctx, &Credentials{UserID: "42", ExpireAt: expireAt1})
	client, _ := newClient(t, newCtx, node, transport)

	client.Connect(ConnectRequest{})

	require.Equal(t, expireAt1, client.exp)

	done := make(chan struct{})
	go func() {
		for data := range transport.sink {
			if strings.Contains(string(data), `"code":3005`) {
				close(done)
				return
			}
		}
	}()

	err := client.Refresh(WithRefreshExpireAt(expireAt2))
	require.NoError(t, err)

	select {
	case <-time.After(time.Second):
		require.Fail(t, "timeout waiting for done channel closed")
	case <-done:
	}
}

func TestClient_IsSubscribed(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	transport := newTestTransport(func() {})
	ctx := context.Background()
	newCtx := SetCredentials(ctx, &Credentials{UserID: "42"})

	client, _ := newClient(t, newCtx, node, transport)
	connectClientV2(t, client)

	require.False(t, client.IsSubscribed("test"))
	subscribeClientV2(t, client, "test")
	require.True(t, client.IsSubscribed("test"))
}

func TestClientSubscribeLast(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{EnableRecovery: true}}, nil)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	result := subscribeClientV2(t, client, "test")
	require.Equal(t, uint64(0), result.Offset)

	for i := 0; i < 10; i++ {
		_, _ = node.Publish("test", []byte("{}"), WithHistory(10, time.Minute))
	}

	client = newTestClient(t, node, "42")
	connectClientV2(t, client)
	result = subscribeClientV2(t, client, "test")
	require.Equal(t, uint64(10), result.Offset, fmt.Sprintf("expected: 10, got %d", result.Offset))
}

func newTestClient(t testing.TB, node *Node, userID string) *Client {
	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)
	return newTestClientCustomTransport(t, ctx, node, transport, userID)
}

func newTestClientCustomTransport(t testing.TB, ctx context.Context, node *Node, transport Transport, userID string) *Client {
	newCtx := SetCredentials(ctx, &Credentials{UserID: userID})
	client, err := newClient(t, newCtx, node, transport)
	require.NoError(t, err)
	return client
}

func newTestClientV2(t testing.TB, node *Node, userID string) *Client {
	return newTestClientV2Protocol(t, node, userID, ProtocolTypeJSON)
}

func newTestClientV2Protocol(t testing.TB, node *Node, userID string, protocol ProtocolType) *Client {
	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)
	transport.setProtocolVersion(ProtocolVersion2)
	transport.setProtocolType(protocol)
	newCtx := SetCredentials(ctx, &Credentials{UserID: userID})
	client, err := newClient(t, newCtx, node, transport)
	require.NoError(t, err)
	return client
}

func TestFossilRecoveredPubs(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client := newTestClientV2Protocol(t, node, "42", ProtocolTypeProtobuf)

	pubs := client.makeRecoveredPubsDeltaFossil([]*protocol.Publication{})
	require.Len(t, pubs, 0)

	pubs = client.makeRecoveredPubsDeltaFossil([]*protocol.Publication{
		{
			Offset: 1,
			Data:   []byte("test"),
		},
	})
	require.Len(t, pubs, 1)
	require.False(t, pubs[0].Delta)

	pubs = client.makeRecoveredPubsDeltaFossil([]*protocol.Publication{
		{
			Offset: 1,
			Data:   []byte("This is a message to test Fossil: I just subscribed to channel"),
		},
		{
			Offset: 2,
			Data:   []byte("This is a message to test Fossil: Hi from Java"),
		},
		{
			Offset: 3,
			Data:   []byte("This is a message to test Fossil: I just subscribed to channel"),
		},
	})
	require.Len(t, pubs, 3)
	require.False(t, pubs[0].Delta)
	require.True(t, pubs[1].Delta)
	require.True(t, pubs[2].Delta)

	data := pubs[0].Data
	require.Equal(t, []byte("This is a message to test Fossil: I just subscribed to channel"), []byte(data))

	data1, err := fdelta.Apply(data, pubs[1].Data)
	require.NoError(t, err)
	require.Equal(t, []byte("This is a message to test Fossil: Hi from Java"), data1)

	data2, err := fdelta.Apply(data1, pubs[2].Data)
	require.NoError(t, err)
	require.Equal(t, []byte("This is a message to test Fossil: I just subscribed to channel"), data2)
}

// A JSON client gets delta data as a JSON string, which can only carry valid
// UTF-8: a fossil delta for a change inside a multi-byte character, which splits
// the character, must be aligned to character boundaries in recovery too.
func TestFossilRecoveredPubsJSONSplitCharacter(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client := newTestClientV2Protocol(t, node, "42", ProtocolTypeJSON)

	// é is C3 A9 and è is C3 A8: the delta between these payloads copies C3 and
	// inserts A8.
	body := strings.Repeat("shared-body-", 12)
	payloads := [][]byte{
		[]byte(`{"text":"` + body + `é"}`),
		[]byte(`{"text":"` + body + `è"}`),
	}

	for _, tc := range []struct {
		name  string
		build func([]*protocol.Publication) []*protocol.Publication
	}{
		{name: "stream", build: client.makeRecoveredPubsDeltaFossil},
		{name: "map", build: client.makeRecoveredMapPubsDeltaFossil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recovered := make([]*protocol.Publication, 0, len(payloads))
			for i, p := range payloads {
				recovered = append(recovered, &protocol.Publication{Offset: uint64(i + 1), Key: "k", Data: p})
			}
			pubs := tc.build(recovered)
			require.Len(t, pubs, 2)
			require.True(t, pubs[1].Delta)

			// Reconstruct like an SDK: unescape the JSON string, then apply deltas.
			var base []byte
			for i, pub := range pubs {
				var s string
				require.NoError(t, json.Unmarshal(pub.Data, &s))
				if pub.Delta {
					applied, err := fdelta.Apply(base, []byte(s))
					require.NoError(t, err, "publication %d", i+1)
					base = applied
				} else {
					base = []byte(s)
				}
				require.Equal(t, payloads[i], base, "publication %d", i+1)
			}
		})
	}
}

// readSinkPublication drains the transport sink until it finds a pushed
// publication with the given offset, decoding each frame as a bare Protobuf
// Reply (matches how the client writer encodes single pushes).
func readSinkPublication(t *testing.T, sink chan []byte, offset uint64) *protocol.Publication {
	t.Helper()
	timeout := time.After(2 * time.Second)
	for {
		select {
		case data := <-sink:
			reply := &protocol.Reply{}
			if err := reply.UnmarshalCF(data); err != nil {
				continue
			}
			if reply.Push != nil && reply.Push.Pub != nil && reply.Push.Pub.Offset == offset {
				return reply.Push.Pub
			}
		case <-timeout:
			t.Fatalf("timeout waiting for pushed publication at offset %d", offset)
			return nil
		}
	}
}

// TestClientSubscribeDeltaRecoveryToLiveBoundary is an end-to-end guard for the
// recovery→live delta base handoff. It reconstructs the delta chain delivered by
// stream recovery exactly as an SDK would, then verifies that the FIRST live
// publication's delta applies cleanly against that reconstructed base — i.e. the
// data the client holds at the last recovered offset equals the base the broker
// uses (prevPub) for the next live publication. If that invariant ever breaks,
// the live delta would reconstruct into garbage and this test fails.
func TestClientSubscribeDeltaRecoveryToLiveBoundary(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{
				EnableRecovery:    true,
				EnablePositioning: true,
				RecoveryMode:      RecoveryModeStream,
				AllowedDeltaTypes: []DeltaType{DeltaTypeFossil},
			}}, nil)
		})
	})

	const ch = "delta_recovery_live_boundary"
	// Each payload = a distinct 5-byte prefix + a long shared body. The shared
	// body guarantees fossil emits a real (small) delta rather than falling back
	// to full, so the delta-application path is genuinely exercised. The live
	// payload deliberately shares its prefix + body with payloads[0], NOT with its
	// true base payloads[2]: so if a regression ever fed the live delta the wrong
	// base, fossil would copy the wrong prefix bytes and its checksum would reject
	// the apply — see the base-divergence check verified alongside this test.
	body := strings.Repeat("shared-body-", 12) // ~144 bytes, identical across versions.
	payloads := [][]byte{
		[]byte("AAAA-" + body),
		[]byte("CCCC-" + body),
		[]byte("BBBB-" + body),
	}
	for _, p := range payloads {
		_, err := node.Publish(ch, p, WithHistory(10, time.Minute))
		require.NoError(t, err)
	}
	hr, err := node.History(ch)
	require.NoError(t, err)
	require.Equal(t, uint64(3), hr.Offset)
	epoch := hr.Epoch

	// Protobuf client so payload bytes are compared raw (no JSON escaping layer).
	ctx, cancelFn := context.WithCancel(context.Background())
	defer cancelFn()
	transport := newTestTransport(cancelFn)
	transport.sink = make(chan []byte, 100)
	transport.setProtocolType(ProtocolTypeProtobuf)
	transport.setProtocolVersion(ProtocolVersion2)
	client := newTestConnectedClientWithTransport(t, ctx, node, transport, "42")

	// Subscribe with recovery from the very beginning + fossil delta.
	rw := testReplyWriterWrapper()
	require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: ch,
		Recover: true,
		Offset:  0,
		Epoch:   "",
		Delta:   string(DeltaTypeFossil),
	}, &protocol.Command{Id: 1}, time.Now(), rw.rw))
	res := rw.replies[0].Subscribe
	require.NotNil(t, res)
	require.True(t, res.Recovered, "expected successful stream recovery")
	require.Len(t, res.Publications, 3)

	// Reconstruct the recovered delta chain like an SDK would; every version must
	// match the original payload. The last reconstructed value is the base the
	// first live publication's delta must apply against.
	recPubs := res.Publications
	require.False(t, recPubs[0].Delta, "first recovered pub must be full to seed the base")
	require.True(t, recPubs[1].Delta && recPubs[2].Delta,
		"recovered pubs after the first must be real deltas (test would be vacuous otherwise)")
	base := append([]byte(nil), recPubs[0].Data...)
	require.Equal(t, payloads[0], base)
	for i := 1; i < len(recPubs); i++ {
		applied, aerr := fdelta.Apply(base, recPubs[i].Data)
		require.NoError(t, aerr, "recovered delta %d failed to apply", i)
		base = applied
		require.Equal(t, payloads[i], base, "recovered version %d mismatch", i)
	}
	// base == payloads[2] == the data the client holds at offset 3.

	// Broadcast the next live publication (offset 4) exactly as the broker would:
	// its delta base is prevPub = the stream publication at offset 3 (payloads[2]).
	livePayload := []byte("AAAA-" + body + "-live")
	require.NoError(t, node.hub.broadcastPublication(
		ch,
		StreamPosition{Offset: 4, Epoch: epoch},
		&Publication{Offset: 4, Data: livePayload},
		&Publication{Offset: 3, Data: payloads[2]}, // prevPub — the handoff base.
		nil,
		ChannelBatchConfig{},
	))

	// Read the live publication off the wire and apply its delta against the base
	// reconstructed from recovery. Correct boundary → exactly the live payload.
	livePub := readSinkPublication(t, transport.sink, 4)
	require.True(t, livePub.Delta,
		"live pub must be a real delta (test would be vacuous otherwise)")
	liveResult, aerr := fdelta.Apply(base, livePub.Data)
	require.NoError(t, aerr, "first live delta failed to apply against the recovery base")
	require.Equal(t, livePayload, liveResult,
		"live publication after recovery did not reconstruct against the recovered base")
}

// TestClientSubscribeDeltaRecoveryNoPublications checks that a successful stream
// recovery with no publications to recover does not make the next live publication
// a delta: the client got no base in this subscription, so it must get full data.
func TestClientSubscribeDeltaRecoveryNoPublications(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{
				EnableRecovery:    true,
				EnablePositioning: true,
				RecoveryMode:      RecoveryModeStream,
				AllowedDeltaTypes: []DeltaType{DeltaTypeFossil},
			}}, nil)
		})
	})

	const ch = "delta_recovery_no_publications"
	body := strings.Repeat("shared-body-", 12)
	prevPayload := []byte("AAAA-" + body)
	_, err := node.Publish(ch, prevPayload, WithHistory(10, time.Minute))
	require.NoError(t, err)
	hr, err := node.History(ch)
	require.NoError(t, err)
	require.Equal(t, uint64(1), hr.Offset)

	ctx, cancelFn := context.WithCancel(context.Background())
	defer cancelFn()
	transport := newTestTransport(cancelFn)
	transport.sink = make(chan []byte, 100)
	transport.setProtocolType(ProtocolTypeProtobuf)
	transport.setProtocolVersion(ProtocolVersion2)
	client := newTestConnectedClientWithTransport(t, ctx, node, transport, "42")

	// Recover from the stream top: there is nothing to recover.
	rw := testReplyWriterWrapper()
	require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: ch,
		Recover: true,
		Offset:  hr.Offset,
		Epoch:   hr.Epoch,
		Delta:   string(DeltaTypeFossil),
	}, &protocol.Command{Id: 1}, time.Now(), rw.rw))
	res := rw.replies[0].Subscribe
	require.NotNil(t, res)
	require.True(t, res.Recovered, "expected successful stream recovery")
	require.True(t, res.Delta)
	require.Empty(t, res.Publications)

	// The next live publication has a real delta against the previous one, but the
	// client never received that base in this subscription.
	livePayload := []byte("AAAA-" + body + "-live")
	require.NoError(t, node.hub.broadcastPublication(
		ch,
		StreamPosition{Offset: 2, Epoch: hr.Epoch},
		&Publication{Offset: 2, Data: livePayload},
		&Publication{Offset: 1, Data: prevPayload},
		nil,
		ChannelBatchConfig{},
	))
	livePub := readSinkPublication(t, transport.sink, 2)
	require.False(t, livePub.Delta, "first publication after recovering nothing must have full data")
	require.Equal(t, livePayload, []byte(livePub.Data))

	// That full publication is the base: the following one is a delta again.
	nextPayload := []byte("BBBB-" + body + "-live")
	require.NoError(t, node.hub.broadcastPublication(
		ch,
		StreamPosition{Offset: 3, Epoch: hr.Epoch},
		&Publication{Offset: 3, Data: nextPayload},
		&Publication{Offset: 2, Data: livePayload},
		nil,
		ChannelBatchConfig{},
	))
	nextPub := readSinkPublication(t, transport.sink, 3)
	require.True(t, nextPub.Delta, "publication after the base must be a delta")
	applied, err := fdelta.Apply(livePayload, nextPub.Data)
	require.NoError(t, err)
	require.Equal(t, nextPayload, applied)
}

func TestFossilRecoveredMapPubs(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client := newTestClientV2Protocol(t, node, "42", ProtocolTypeProtobuf)

	// Empty input returns nil.
	pubs := client.makeRecoveredMapPubsDeltaFossil([]*protocol.Publication{})
	require.Nil(t, pubs)

	// Single publication — returned as full data.
	pubs = client.makeRecoveredMapPubsDeltaFossil([]*protocol.Publication{
		{Offset: 1, Key: "a", Data: []byte("hello")},
	})
	require.Len(t, pubs, 1)
	require.False(t, pubs[0].Delta)
	require.Equal(t, "a", pubs[0].Key)
	require.Equal(t, []byte("hello"), []byte(pubs[0].Data))

	// Interleaved keys: each key gets independent per-key delta.
	pubs = client.makeRecoveredMapPubsDeltaFossil([]*protocol.Publication{
		{Offset: 1, Key: "a", Data: []byte("This is a message for key A: first version")},
		{Offset: 2, Key: "b", Data: []byte("This is a message for key B: first version")},
		{Offset: 3, Key: "a", Data: []byte("This is a message for key A: second version")},
		{Offset: 4, Key: "b", Data: []byte("This is a message for key B: second version")},
	})
	require.Len(t, pubs, 4)
	require.False(t, pubs[0].Delta) // a: first occurrence, full
	require.False(t, pubs[1].Delta) // b: first occurrence, full
	require.True(t, pubs[2].Delta)  // a: delta from pubs[0]
	require.True(t, pubs[3].Delta)  // b: delta from pubs[1]
	require.Equal(t, "a", pubs[0].Key)
	require.Equal(t, "b", pubs[1].Key)
	require.Equal(t, "a", pubs[2].Key)
	require.Equal(t, "b", pubs[3].Key)

	// Verify delta for key "a" applies correctly against first "a" value.
	dataA1, err := fdelta.Apply(pubs[0].Data, pubs[2].Data)
	require.NoError(t, err)
	require.Equal(t, []byte("This is a message for key A: second version"), dataA1)

	// Verify delta for key "b" applies correctly against first "b" value.
	dataB1, err := fdelta.Apply(pubs[1].Data, pubs[3].Data)
	require.NoError(t, err)
	require.Equal(t, []byte("This is a message for key B: second version"), dataB1)

	// Removal resets per-key tracking: next set for same key is full.
	pubs = client.makeRecoveredMapPubsDeltaFossil([]*protocol.Publication{
		{Offset: 1, Key: "x", Data: []byte("This is a message for key X: initial")},
		{Offset: 2, Key: "x", Removed: true},
		{Offset: 3, Key: "x", Data: []byte("This is a message for key X: after removal")},
	})
	require.Len(t, pubs, 3)
	require.False(t, pubs[0].Delta)  // first occurrence
	require.False(t, pubs[1].Delta)  // removal — no delta
	require.True(t, pubs[1].Removed) // removed flag preserved
	require.False(t, pubs[2].Delta)  // after removal — full, not delta
	require.Equal(t, []byte("This is a message for key X: after removal"), []byte(pubs[2].Data))

	// Score field is preserved.
	pubs = client.makeRecoveredMapPubsDeltaFossil([]*protocol.Publication{
		{Offset: 1, Key: "s", Score: 42, Data: []byte("This is a message for key S: first")},
		{Offset: 2, Key: "s", Score: 99, Data: []byte("This is a message for key S: second")},
	})
	require.Len(t, pubs, 2)
	require.Equal(t, int64(42), pubs[0].Score)
	require.Equal(t, int64(99), pubs[1].Score)
}

func TestClientUnsubscribeClientSide(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")

	unsubscribed := make(chan struct{})

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, callback SubscribeCallback) {
			callback(SubscribeReply{}, nil)
		})
		client.OnUnsubscribe(func(e UnsubscribeEvent) {
			require.Equal(t, UnsubscribeCodeClient, e.Code)
			require.Nil(t, e.Disconnect)
			close(unsubscribed)
		})
	})

	connectClientV2(t, client)
	subscribeClientV2(t, client, "test")

	rwWrapper := testReplyWriterWrapper()
	params := &protocol.UnsubscribeRequest{Channel: ""}
	err := client.handleUnsubscribe(params, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, DisconnectBadRequest, err)

	rwWrapper = testReplyWriterWrapper()
	params = &protocol.UnsubscribeRequest{Channel: "test"}
	err = client.handleUnsubscribe(params, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)

	require.Equal(t, 0, len(client.Channels()))
	require.Equal(t, 1, node.Hub().NumClients())
	require.Equal(t, 0, node.Hub().NumChannels())

	select {
	case <-unsubscribed:
	case <-time.After(time.Second):
		t.Fatal("unsubscribe handler not called")
	}
}

func TestClientUnsubscribeServerSide(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client := newTestClient(t, node, "42")

	unsubscribed := make(chan struct{})

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, callback SubscribeCallback) {
			callback(SubscribeReply{}, nil)
		})
		client.OnUnsubscribe(func(e UnsubscribeEvent) {
			require.Equal(t, UnsubscribeCodeServer, e.Code)
			require.Nil(t, e.Disconnect)
			close(unsubscribed)
		})
	})

	connectClientV2(t, client)
	subscribeClientV2(t, client, "test")
	require.Equal(t, 1, len(client.Channels()))

	client.Unsubscribe("test")
	require.Equal(t, 0, len(client.Channels()))
	require.Equal(t, 1, node.Hub().NumClients())
	require.Equal(t, 0, node.Hub().NumChannels())

	select {
	case <-unsubscribed:
	case <-time.After(time.Second):
		t.Fatal("unsubscribe handler not called")
	}
}

func TestClientAliveHandler(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.config.ClientPresenceUpdateInterval = time.Millisecond

	transport := newTestTransport(func() {})
	ctx := context.Background()
	newCtx := SetCredentials(ctx, &Credentials{UserID: "42"})
	client, _ := newClient(t, newCtx, node, transport)

	done := make(chan struct{})
	closed := false
	disconnected := make(chan struct{})
	numCalls := 0

	node.OnConnect(func(client *Client) {
		client.OnAlive(func() {
			numCalls++
			if numCalls >= 50 && !closed {
				close(done)
				closed = true
				client.Disconnect(DisconnectForceNoReconnect)
			}
		})

		client.OnDisconnect(func(_ DisconnectEvent) {
			close(disconnected)
		})

	})

	connectClientV2(t, client)
	client.triggerConnect()
	client.scheduleOnConnectTimers()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("alive handler not called")
	}
	select {
	case <-disconnected:
	case <-time.After(time.Second):
		t.Fatal("disconnect handler not called")
	}
}

type sliceReplyWriter struct {
	replies []*protocol.Reply
	rw      *replyWriter
}

func testReplyWriterWrapper() *sliceReplyWriter {
	replies := make([]*protocol.Reply, 0)
	wrapper := &sliceReplyWriter{
		replies: replies,
	}
	wrapper.rw = &replyWriter{
		write: func(rep *protocol.Reply) {
			d, _ := rep.MarshalCF()
			var r protocol.Reply
			_ = r.UnmarshalCF(d)
			wrapper.replies = append(wrapper.replies, &r)
		},
	}
	return wrapper
}

func TestClientRefreshNotAvailable(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client := newTestClient(t, node, "42")
	connectClientV2(t, client)
	rwWrapper := testReplyWriterWrapper()

	cmd := &protocol.RefreshRequest{}
	err := client.handleRefresh(cmd, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, ErrorNotAvailable, err)
}

func TestClientRefreshEmptyToken(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnecting(func(ctx context.Context, event ConnectEvent) (ConnectReply, error) {
		return ConnectReply{ClientSideRefresh: true}, nil
	})

	node.OnConnect(func(client *Client) {
		client.OnRefresh(func(event RefreshEvent, callback RefreshCallback) {
			callback(RefreshReply{
				ExpireAt: time.Now().Unix() + 300,
			}, nil)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)
	rwWrapper := testReplyWriterWrapper()

	cmd := &protocol.RefreshRequest{Token: ""}
	err := client.handleRefresh(cmd, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, DisconnectBadRequest, err)
}

func TestClientRefreshUnexpected(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnecting(func(ctx context.Context, event ConnectEvent) (ConnectReply, error) {
		return ConnectReply{ClientSideRefresh: false}, nil // we do not want client side refresh here.
	})

	node.OnConnect(func(client *Client) {
		client.OnRefresh(func(event RefreshEvent, callback RefreshCallback) {
			callback(RefreshReply{
				ExpireAt: time.Now().Unix() + 300,
			}, nil)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)
	rwWrapper := testReplyWriterWrapper()

	cmd := &protocol.RefreshRequest{Token: "xxx"}
	err := client.handleRefresh(cmd, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, DisconnectBadRequest, err)
}

func TestClientPublishNotAvailable(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client := newTestClient(t, node, "42")
	connectClientV2(t, client)
	rwWrapper := testReplyWriterWrapper()

	cmd := &protocol.PublishRequest{
		Channel: "test",
		Data:    []byte(`{}`),
	}
	err := client.handlePublish(cmd, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, ErrorNotAvailable, err)
}

type testBrokerEventHandler struct {
	// Publication must register callback func to handle Publications received.
	HandlePublicationFunc func(ch string, pub *Publication, sp StreamPosition, delta bool, prevPub *Publication) error
	// Control must register callback func to handle Control data received.
	HandleControlFunc func([]byte) error
}

func (b *testBrokerEventHandler) HandlePublication(ch string, pub *Publication, sp StreamPosition, delta bool, prevPub *Publication) error {
	if b.HandlePublicationFunc != nil {
		return b.HandlePublicationFunc(ch, pub, sp, delta, prevPub)
	}
	return nil
}

func (b *testBrokerEventHandler) HandleControl(data []byte) error {
	if b.HandleControlFunc != nil {
		return b.HandleControlFunc(data)
	}
	return nil
}

type testClientMessage struct {
	Input     string `json:"input"`
	Timestamp int64  `json:"timestamp"`
}

func TestClientPublishHandler(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{}, nil)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	node.broker.(*MemoryBroker).eventHandler = &testBrokerEventHandler{
		HandlePublicationFunc: func(ch string, pub *Publication, sp StreamPosition, delta bool, prevPub *Publication) error {
			var msg testClientMessage
			err := json.Unmarshal(pub.Data, &msg)
			require.NoError(t, err)
			if msg.Input == "with timestamp" {
				require.True(t, msg.Timestamp > 0)
			} else {
				require.Zero(t, msg.Timestamp)
			}
			return nil
		},
	}

	subscribeClientV2(t, client, "test")

	client.eventHub.publishHandler = func(e PublishEvent, cb PublishCallback) {
		var msg testClientMessage
		err := json.Unmarshal(e.Data, &msg)
		require.NoError(t, err)
		if msg.Input == "with disconnect" {
			cb(PublishReply{}, DisconnectBadRequest)
			return
		}
		if msg.Input == "with error" {
			cb(PublishReply{}, ErrorBadRequest)
			return
		}
		if msg.Input == "with timestamp" {
			msg.Timestamp = time.Now().Unix()
			data, _ := json.Marshal(msg)
			res, err := node.Publish(e.Channel, data)
			require.NoError(t, err)
			cb(PublishReply{
				Result: &res,
			}, nil)
			return
		}
		cb(PublishReply{}, nil)
	}

	rwWrapper := testReplyWriterWrapper()
	err := client.handlePublish(&protocol.PublishRequest{
		Channel: "test",
		Data:    []byte(`{"input": "no time"}`),
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Nil(t, rwWrapper.replies[0].Error)

	rwWrapper = testReplyWriterWrapper()
	err = client.handlePublish(&protocol.PublishRequest{
		Channel: "test",
		Data:    []byte(`{"input": "with timestamp"}`),
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Nil(t, rwWrapper.replies[0].Error)

	rwWrapper = testReplyWriterWrapper()
	err = client.handlePublish(&protocol.PublishRequest{
		Channel: "test",
		Data:    []byte(`{"input": "with error"}`),
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Equal(t, ErrorBadRequest.Code, rwWrapper.replies[0].Error.Code)

	rwWrapper = testReplyWriterWrapper()
	err = client.handlePublish(&protocol.PublishRequest{
		Channel: "test",
		Data:    []byte(`{"input": "with disconnect"}`),
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	select {
	case <-client.Context().Done():
	case <-time.After(time.Second):
		require.Fail(t, "client not closed")
	}
}

func TestClientPublishError(t *testing.T) {
	t.Parallel()
	broker := NewTestBroker()
	broker.errorOnPublish = true
	node := nodeWithBroker(broker)
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnect(func(client *Client) {
		client.OnPublish(func(event PublishEvent, cb PublishCallback) {
			require.Equal(t, "test", event.Channel)
			require.NotNil(t, event.ClientInfo)
			cb(PublishReply{}, nil)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	err := client.handlePublish(&protocol.PublishRequest{
		Channel: "test",
		Data:    []byte(`{"input": "no time"}`),
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Equal(t, ErrorInternal.toProto(), rwWrapper.replies[0].Error)
}

func TestClientPing(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client := newTestClient(t, node, "42")

	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	err := client.handlePing(&protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Error(t, ErrorNotAvailable, err)
}

func TestClientPresence(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")

	client.OnSubscribe(func(event SubscribeEvent, cb SubscribeCallback) {
		cb(SubscribeReply{Options: SubscribeOptions{EmitPresence: true}}, nil)
	})

	client.OnPresence(func(e PresenceEvent, cb PresenceCallback) {
		cb(PresenceReply{}, nil)
	})
	client.OnPresenceStats(func(e PresenceStatsEvent, cb PresenceStatsCallback) {
		cb(PresenceStatsReply{}, nil)
	})

	connectClientV2(t, client)
	subscribeClientV2(t, client, "test")

	rwWrapper := testReplyWriterWrapper()
	err := client.handlePresence(&protocol.PresenceRequest{
		Channel: "",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, DisconnectBadRequest, err)

	rwWrapper = testReplyWriterWrapper()
	err = client.handlePresence(&protocol.PresenceRequest{
		Channel: "test",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Len(t, rwWrapper.replies, 1)
	require.Nil(t, rwWrapper.replies[0].Error)

	result := rwWrapper.replies[0].Presence
	require.Equal(t, 1, len(result.Presence))
	require.Equal(t, "42", result.Presence[client.ID()].GetUser())

	rwWrapper = testReplyWriterWrapper()
	err = client.handlePresenceStats(&protocol.PresenceStatsRequest{
		Channel: "",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, DisconnectBadRequest, err)

	rwWrapper = testReplyWriterWrapper()
	err = client.handlePresenceStats(&protocol.PresenceStatsRequest{
		Channel: "test",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Len(t, rwWrapper.replies, 1)
	require.Nil(t, rwWrapper.replies[0].Error)
}

// A refresh replacing the connection info while the presence tick and a
// subscribe read it (for the race detector).
func TestClientPresenceInfoRefresh(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client := newTestClient(t, node, "42")
	connectClientV2(t, client)
	require.NoError(t, client.Subscribe("tick", WithEmitPresence(true)))
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 200 {
			_ = node.Refresh("42", WithRefreshExpireAt(time.Now().Unix()+100), WithRefreshInfo([]byte("new")))
		}
	}()
	for range 50 {
		client.updatePresence()
		_ = client.Subscribe("stream", WithEmitPresence(true))
		client.Unsubscribe("stream")
	}
	<-done
	client.updatePresence()
	res, err := node.Presence("tick", PresenceOptions{})
	require.NoError(t, err)
	require.Len(t, res.Items, 1)
	require.Equal(t, []byte("new"), res.Items[0].Info.ConnInfo)
}

func TestClientPresenceTakeover(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")

	client.OnSubscribe(func(event SubscribeEvent, cb SubscribeCallback) {
		cb(SubscribeReply{Options: SubscribeOptions{EmitPresence: true}}, nil)
	})

	client.OnPresence(func(e PresenceEvent, cb PresenceCallback) {
		res, err := node.Presence(e.Channel, PresenceOptions{})
		require.NoError(t, err)
		cb(PresenceReply{
			Result: &res,
		}, nil)
	})
	client.OnPresenceStats(func(e PresenceStatsEvent, cb PresenceStatsCallback) {
		res, err := node.PresenceStats(e.Channel)
		require.NoError(t, err)
		cb(PresenceStatsReply{
			Result: &res,
		}, nil)
	})

	connectClientV2(t, client)
	subscribeClientV2(t, client, "test")

	rwWrapper := testReplyWriterWrapper()
	err := client.handlePresence(&protocol.PresenceRequest{
		Channel: "test",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Len(t, rwWrapper.replies, 1)
	require.Nil(t, rwWrapper.replies[0].Error)
	result := rwWrapper.replies[0].Presence
	require.Equal(t, 1, len(result.Presence))
	require.Equal(t, "42", result.Presence[client.ID()].GetUser())

	rwWrapper = testReplyWriterWrapper()
	err = client.handlePresenceStats(&protocol.PresenceStatsRequest{
		Channel: "test",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Len(t, rwWrapper.replies, 1)
	require.Nil(t, rwWrapper.replies[0].Error)
}

func TestClientPresenceError(t *testing.T) {
	t.Parallel()
	presenceManager := NewTestPresenceManager()
	presenceManager.errorOnPresence = true
	node := nodeWithPresenceManager(presenceManager)
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnect(func(client *Client) {
		client.OnPresence(func(event PresenceEvent, cb PresenceCallback) {
			require.Equal(t, "test", event.Channel)
			cb(PresenceReply{}, nil)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	err := client.handlePresence(&protocol.PresenceRequest{
		Channel: "test",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Equal(t, ErrorInternal.toProto(), rwWrapper.replies[0].Error)
}

func TestClientPresenceNotAvailable(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")

	connectClientV2(t, client)
	subscribeClientV2(t, client, "test")

	rwWrapper := testReplyWriterWrapper()
	err := client.handlePresence(&protocol.PresenceRequest{
		Channel: "test",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, ErrorNotAvailable, err)
}

func TestClientSubscribeNotAvailable(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")

	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, ErrorNotAvailable, err)
}

func TestClientPresenceStatsNotAvailable(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")

	connectClientV2(t, client)
	subscribeClientV2(t, client, "test")

	rwWrapper := testReplyWriterWrapper()
	err := client.handlePresenceStats(&protocol.PresenceStatsRequest{
		Channel: "test",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, ErrorNotAvailable, err)
}

func TestClientPresenceStatsError(t *testing.T) {
	t.Parallel()
	presenceManager := NewTestPresenceManager()
	presenceManager.errorOnPresenceStats = true
	node := nodeWithPresenceManager(presenceManager)
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnect(func(client *Client) {
		client.OnPresenceStats(func(event PresenceStatsEvent, cb PresenceStatsCallback) {
			require.Equal(t, "test", event.Channel)
			cb(PresenceStatsReply{}, nil)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	err := client.handlePresenceStats(&protocol.PresenceStatsRequest{
		Channel: "test",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Equal(t, ErrorInternal.toProto(), rwWrapper.replies[0].Error)
}

func TestClientHistoryNoFilter(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")

	client.OnHistory(func(e HistoryEvent, cb HistoryCallback) {
		require.Nil(t, e.Filter.Since)
		require.Equal(t, 0, e.Filter.Limit)
		cb(HistoryReply{}, nil)
	})

	for i := 0; i < 10; i++ {
		_, _ = node.Publish("test", []byte(`{}`), WithHistory(10, time.Minute))
	}

	connectClientV2(t, client)
	subscribeClientV2(t, client, "test")

	rwWrapper := testReplyWriterWrapper()
	err := client.handleHistory(&protocol.HistoryRequest{
		Channel: "",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, DisconnectBadRequest, err)

	rwWrapper = testReplyWriterWrapper()
	err = client.handleHistory(&protocol.HistoryRequest{
		Channel: "test",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Len(t, rwWrapper.replies, 1)
	require.Nil(t, rwWrapper.replies[0].Error)
	result := rwWrapper.replies[0].History
	require.Equal(t, 0, len(result.Publications))
	require.Equal(t, uint64(10), result.Offset)
	require.NotZero(t, result.Epoch)
}

func TestClientHistoryWithLimit(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")

	client.OnHistory(func(e HistoryEvent, cb HistoryCallback) {
		require.Nil(t, e.Filter.Since)
		require.Equal(t, 3, e.Filter.Limit)
		cb(HistoryReply{}, nil)
	})

	for i := 0; i < 10; i++ {
		_, _ = node.Publish("test", []byte(`{}`), WithHistory(10, time.Minute))
	}

	connectClientV2(t, client)
	subscribeClientV2(t, client, "test")

	rwWrapper := testReplyWriterWrapper()
	err := client.handleHistory(&protocol.HistoryRequest{
		Channel: "test",
		Limit:   3,
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Len(t, rwWrapper.replies, 1)
	require.Nil(t, rwWrapper.replies[0].Error)
	result := rwWrapper.replies[0].History
	require.Equal(t, 3, len(result.Publications))
	require.Equal(t, uint64(10), result.Offset)
	require.NotZero(t, result.Epoch)
}

func TestClientHistoryWithSinceAndLimit(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")

	client.OnHistory(func(e HistoryEvent, cb HistoryCallback) {
		require.NotNil(t, e.Filter.Since)
		require.Equal(t, 2, e.Filter.Limit)
		cb(HistoryReply{}, nil)
	})

	var pubRes PublishResult
	for i := 0; i < 10; i++ {
		pubRes, _ = node.Publish("test", []byte(`{}`), WithHistory(10, time.Minute))
	}

	connectClientV2(t, client)
	subscribeClientV2(t, client, "test")

	rwWrapper := testReplyWriterWrapper()
	err := client.handleHistory(&protocol.HistoryRequest{
		Channel: "test",
		Limit:   2,
		Since: &protocol.StreamPosition{
			Offset: 2,
			Epoch:  pubRes.Epoch,
		},
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Len(t, rwWrapper.replies, 1)
	require.Nil(t, rwWrapper.replies[0].Error)
	result := rwWrapper.replies[0].History
	require.Equal(t, 2, len(result.Publications))
	require.Equal(t, uint64(4), result.Publications[1].Offset)
	require.Equal(t, uint64(10), result.Offset)
	require.NotZero(t, result.Epoch)
}

func TestClientHistoryTakeover(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	node.config.HistoryMaxPublicationLimit = 2
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")

	client.OnHistory(func(e HistoryEvent, cb HistoryCallback) {
		require.Nil(t, e.Filter.Since)
		require.Equal(t, 2, e.Filter.Limit)
		// Change limit here, so 3 publications returned.
		res, err := node.History(e.Channel, WithLimit(e.Filter.Limit+1), WithSince(e.Filter.Since))
		require.NoError(t, err)
		cb(HistoryReply{
			Result: &res,
		}, nil)
	})

	for i := 0; i < 10; i++ {
		_, _ = node.Publish("test", []byte(`{}`), WithHistory(10, time.Minute))
	}

	connectClientV2(t, client)
	subscribeClientV2(t, client, "test")

	rwWrapper := testReplyWriterWrapper()
	err := client.handleHistory(&protocol.HistoryRequest{
		Channel: "test",
		Limit:   3,
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Len(t, rwWrapper.replies, 1)
	require.Nil(t, rwWrapper.replies[0].Error)
	result := rwWrapper.replies[0].History
	require.Equal(t, 3, len(result.Publications))
	require.Equal(t, uint64(10), result.Offset)
	require.NotZero(t, result.Epoch)
}

// HistoryReply.MaxPublicationLimit caps the limit the client asked for
// instead of Config.HistoryMaxPublicationLimit, raising or lowering it.
func TestClientHistoryReplyMaxPublicationLimit(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name         string
		configLimit  int
		replyLimit   int
		requested    int32
		numPublished int
	}{
		{"config limit", 2, 0, 8, 2},
		{"reply limit raises it", 2, 6, 8, 6},
		{"reply limit above the request", 2, 20, 8, 8},
		{"reply limit for all publications", 2, 6, -1, 6},
		{"reply limit lowers it", 0, 3, 8, 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			node := defaultTestNode()
			node.config.HistoryMaxPublicationLimit = tt.configLimit
			defer func() { _ = node.Shutdown(context.Background()) }()

			client := newTestClient(t, node, "42")
			client.OnHistory(func(e HistoryEvent, cb HistoryCallback) {
				cb(HistoryReply{MaxPublicationLimit: tt.replyLimit}, nil)
			})
			for range 10 {
				_, err := node.Publish("test", []byte(`{}`), WithHistory(10, time.Minute))
				require.NoError(t, err)
			}
			connectClientV2(t, client)
			subscribeClientV2(t, client, "test")

			rw := testReplyWriterWrapper()
			require.NoError(t, client.handleHistory(&protocol.HistoryRequest{Channel: "test", Limit: tt.requested}, &protocol.Command{}, time.Now(), rw.rw))
			require.Len(t, rw.replies, 1)
			require.Nil(t, rw.replies[0].Error)
			require.Len(t, rw.replies[0].History.Publications, tt.numPublished)
		})
	}
}

func TestClientHistoryUnrecoverablePositionEpoch(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")

	client.OnHistory(func(e HistoryEvent, cb HistoryCallback) {
		require.NotNil(t, e.Filter.Since)
		require.Equal(t, 2, e.Filter.Limit)
		result, err := node.History(e.Channel, WithLimit(e.Filter.Limit), WithSince(e.Filter.Since), WithReverse(e.Filter.Reverse))
		if err != nil {
			cb(HistoryReply{}, err)
			return
		}
		cb(HistoryReply{Result: &result}, nil)
	})

	for i := 0; i < 10; i++ {
		_, _ = node.Publish("test", []byte(`{}`), WithHistory(10, time.Minute))
	}

	connectClientV2(t, client)
	subscribeClientV2(t, client, "test")

	rwWrapper := testReplyWriterWrapper()
	err := client.handleHistory(&protocol.HistoryRequest{
		Channel: "test",
		Limit:   2,
		Since: &protocol.StreamPosition{
			Offset: 2,
			Epoch:  "wrong_one",
		},
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Equal(t, ErrorUnrecoverablePosition.Code, rwWrapper.replies[0].Error.Code)
}

func TestClientHistoryBrokerError(t *testing.T) {
	t.Parallel()
	broker := NewTestBroker()
	broker.errorOnHistory = true
	node := nodeWithBroker(broker)
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnect(func(client *Client) {
		client.OnHistory(func(event HistoryEvent, cb HistoryCallback) {
			require.Equal(t, "test", event.Channel)
			cb(HistoryReply{}, nil)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	err := client.handleHistory(&protocol.HistoryRequest{
		Channel: "test",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Equal(t, ErrorInternal.toProto(), rwWrapper.replies[0].Error)
}

func TestClientHistoryNotAvailable(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")

	connectClientV2(t, client)
	subscribeClientV2(t, client, "test")

	rwWrapper := testReplyWriterWrapper()
	err := client.handleHistory(&protocol.HistoryRequest{
		Channel: "test",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, ErrorNotAvailable, err)
}

func TestClientCloseUnauthenticated(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.config.ClientStaleCloseDelay = time.Millisecond

	client := newTestClient(t, node, "42")
	select {
	case <-client.Context().Done():
	case <-time.After(time.Second):
		require.Fail(t, "client not closed")
	}
	client.mu.Lock()
	require.True(t, client.status == statusClosed)
	client.mu.Unlock()
}

func TestExtractUnidirectionalDisconnect(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")
	d := client.extractUnidirectionalDisconnect(errors.New("test"))
	require.Equal(t, DisconnectServerError, d)
	d = client.extractUnidirectionalDisconnect(ErrorLimitExceeded)
	require.Equal(t, DisconnectServerError, d)
	d = client.extractUnidirectionalDisconnect(DisconnectChannelLimit)
	require.Equal(t, DisconnectChannelLimit, d)
	d = client.extractUnidirectionalDisconnect(DisconnectServerError)
	require.Equal(t, DisconnectServerError, d)
	d = client.extractUnidirectionalDisconnect(ErrorExpired)
	require.Equal(t, DisconnectExpired, d)

	// Test additional mapping through the Config.
	node.config.UnidirectionalCodeToDisconnect = map[uint32]Disconnect{
		400: DisconnectBadRequest,
	}
	d = client.extractUnidirectionalDisconnect(&Error{Code: 400})
	require.Equal(t, DisconnectBadRequest, d)
}

func TestClientHandleEmptyData(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")
	proceed := HandleReadFrame(client, bytes.NewReader([]byte(nil)), 1<<20)
	require.False(t, proceed)
	select {
	case <-client.Context().Done():
	case <-time.After(time.Second):
		require.Fail(t, "client not closed")
	}
	proceed = HandleReadFrame(client, bytes.NewReader([]byte("test")), 1<<20)
	require.False(t, proceed)
	disconnect, proceed := client.dispatchCommand(&protocol.Command{}, 0)
	require.Nil(t, disconnect)
	require.False(t, proceed)
}

func TestClientHandleBrokenData(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")
	proceed := HandleReadFrame(client, bytes.NewReader([]byte(`nd3487yt734y38&**&**`)), 1<<20)
	require.False(t, proceed)
	select {
	case <-client.Context().Done():
	case <-time.After(time.Second):
		require.Fail(t, "client not closed")
	}
}

func TestClientHandleCommandNotAuthenticated(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")
	cmd := &protocol.Command{Id: 1, Subscribe: &protocol.SubscribeRequest{
		Channel: "test",
	}}
	data, err := json.Marshal(cmd)
	require.NoError(t, err)
	proceed := HandleReadFrame(client, bytes.NewReader(data), 1<<20)
	require.False(t, proceed)
	select {
	case <-client.Context().Done():
	case <-time.After(time.Second):
		require.Fail(t, "client not closed")
	}
}

func TestClientHandleUnknownMethod(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)
	cmd := &protocol.Command{Id: 1}
	disconnect, proceed := client.dispatchCommand(cmd, 0)
	require.Equal(t, DisconnectBadRequest.Code, disconnect.Code)
	require.False(t, proceed)
}

func TestClientOnAlive(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	node.config.ClientPresenceUpdateInterval = time.Second
	defer func() { _ = node.Shutdown(context.Background()) }()

	done := make(chan struct{})
	var closeOnce sync.Once

	node.OnConnect(func(client *Client) {
		client.OnAlive(func() {
			closeOnce.Do(func() {
				close(done)
			})
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		require.Fail(t, "timeout waiting done close")
	}
}

func TestClientHandleCommandWithoutID(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")
	cmd := &protocol.Command{}
	data, err := json.Marshal(cmd)
	require.NoError(t, err)
	proceed := HandleReadFrame(client, bytes.NewReader(data), 1<<20)
	require.False(t, proceed)
	select {
	case <-client.Context().Done():
	case <-time.After(time.Second):
		require.Fail(t, "client not closed")
	}
}

func TestErrorDisconnectContext(t *testing.T) {
	t.Parallel()
	ctx := errorDisconnectContext(nil, &DisconnectForceReconnect)
	require.Nil(t, ctx.err)
	require.Equal(t, DisconnectForceReconnect.Code, ctx.disconnect.Code)
	ctx = errorDisconnectContext(ErrorLimitExceeded, nil)
	require.Nil(t, ctx.disconnect)
	require.Equal(t, ErrorLimitExceeded, ctx.err)
}

func TestToClientError(t *testing.T) {
	t.Parallel()
	require.Equal(t, ErrorInternal, toClientErr(errors.New("boom")))
	require.Equal(t, ErrorLimitExceeded, toClientErr(ErrorLimitExceeded))
}

func TestClientAlreadyAuthenticated(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	cmd := &protocol.Command{Id: 2, Connect: &protocol.ConnectRequest{}}
	data, err := json.Marshal(cmd)
	require.NoError(t, err)
	proceed := HandleReadFrame(client, bytes.NewReader(data), 1<<20)
	require.False(t, proceed)
	select {
	case <-client.Context().Done():
	case <-time.After(time.Second):
		require.Fail(t, "client not closed")
	}
}

func TestClientCloseExpired(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)
	newCtx := SetCredentials(ctx, &Credentials{UserID: "42", ExpireAt: time.Now().Unix() + 2})
	client, _ := newClient(t, newCtx, node, transport)
	connectClientV2(t, client)
	client.scheduleOnConnectTimers()
	client.mu.RLock()
	require.False(t, client.status == statusClosed)
	client.mu.RUnlock()
	// ExpireAt=+2s, but under -race -count=N scheduler stretch can push the
	// close past 5s; use a wider deadline so we measure the right invariant
	// (eventual close) without flaking on timing.
	select {
	case <-client.Context().Done():
	case <-time.After(15 * time.Second):
		require.Fail(t, "client not closed")
	}
	client.mu.RLock()
	defer client.mu.RUnlock()
	require.True(t, client.status == statusClosed)
}

func TestClientInfo(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)
	newCtx := SetCredentials(ctx, &Credentials{UserID: "42", Info: []byte("info")})
	client, _ := newClient(t, newCtx, node, transport)
	connectClientV2(t, client)
	require.Equal(t, []byte("info"), client.Info())
	require.NotZero(t, client.ConnectedAtMS())
	_, ok := client.LatestPingPongLatency()
	require.False(t, ok)
}

func TestClientConnectExpiredError(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	transport := newTestTransport(func() {})
	ctx := context.Background()
	newCtx := SetCredentials(ctx, &Credentials{UserID: "42", ExpireAt: time.Now().Unix() - 2})
	client, _ := newClient(t, newCtx, node, transport)

	rwWrapper := testReplyWriterWrapper()
	err := client.connectCmd(&protocol.ConnectRequest{}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, ErrorExpired, err)
	require.False(t, client.authenticated)
}

func TestClientPresenceUpdate(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options: SubscribeOptions{EmitPresence: true},
			}, nil)
		})
	})

	client := newTestClient(t, node, "42")

	connectClientV2(t, client)
	subscribeClientV2(t, client, "test")

	client.mu.RLock()
	chCtx, ok := client.channels["test"]
	client.mu.RUnlock()
	require.True(t, ok)

	require.NoError(t, client.updateChannelPresence("test", chCtx))
}

func TestClientSubExpired(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.config.ClientExpiredSubCloseDelay = 0
	node.config.ClientPresenceUpdateInterval = 10 * time.Millisecond

	doneCh := make(chan struct{})

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options: SubscribeOptions{
					ExpireAt:     time.Now().Unix() + 1,
					EmitPresence: true,
				},
			}, nil)
		})

		client.OnUnsubscribe(func(event UnsubscribeEvent) {
			if event.Code == UnsubscribeCodeExpired {
				close(doneCh)
			}
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)
	subscribeClientV2(t, client, "test")

	select {
	case <-doneCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for disconnect due to expired subscription")
	}
}

func TestClientSend(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")

	connectClientV2(t, client)

	err := client.Send([]byte(`{}`))
	require.NoError(t, err)

	err = client.close(DisconnectForceNoReconnect)
	require.NoError(t, err)

	err = client.Send([]byte(`{}`))
	require.Error(t, err)
	require.Equal(t, io.EOF, err)
}

func TestClientClose(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	err := client.close(DisconnectShutdown)
	require.NoError(t, err)
	require.True(t, client.transport.(*testTransport).closed)
	require.Equal(t, DisconnectShutdown, client.transport.(*testTransport).disconnect)
}

func TestClientHandleRPCNotAvailable(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()

	err := client.handleRPC(&protocol.RPCRequest{
		Method: "xxx",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, ErrorNotAvailable, err)
}

func TestClientHandleRPC(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")

	var rpcHandlerCalled bool

	node.OnConnect(func(client *Client) {
		client.OnRPC(func(event RPCEvent, cb RPCCallback) {
			rpcHandlerCalled = true
			expectedData := []byte("{}")
			require.Equal(t, expectedData, event.Data)
			cb(RPCReply{}, nil)
		})
	})

	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()

	err := client.handleRPC(&protocol.RPCRequest{
		Data: []byte("{}"),
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Nil(t, rwWrapper.replies[0].Error)
	require.True(t, rpcHandlerCalled)
}

func TestClientHandleSendNoHandlerSet(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client := newTestClient(t, node, "42")
	connectClientV2(t, client)
	err := client.handleSend(&protocol.SendRequest{
		Data: []byte(`{"data":"hello"}`),
	}, &protocol.Command{}, time.Now())
	require.Error(t, ErrorNotAvailable, err)
}

func TestClientHandleSend(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")

	var messageHandlerCalled bool

	client.OnMessage(func(event MessageEvent) {
		messageHandlerCalled = true
		expectedData := []byte(`{"data":"hello"}`)
		require.Equal(t, expectedData, event.Data)
	})
	connectClientV2(t, client)

	err := client.handleSend(&protocol.SendRequest{
		Data: []byte(`{"data":"hello"}`),
	}, &protocol.Command{}, time.Now())
	require.NoError(t, err)
	require.True(t, messageHandlerCalled)
}

func TestClientHandlePublishNotAllowed(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")

	node.OnConnect(func(client *Client) {
		client.OnPublish(func(_ PublishEvent, cb PublishCallback) {
			cb(PublishReply{}, ErrorPermissionDenied)
		})
	})

	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()

	err := client.handlePublish(&protocol.PublishRequest{
		Data:    []byte(`{"hello": 1}`),
		Channel: "test",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Equal(t, ErrorPermissionDenied.Code, rwWrapper.replies[0].Error.Code)
}

func TestClientHandlePublish(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")

	node.OnConnect(func(client *Client) {
		client.OnPublish(func(event PublishEvent, cb PublishCallback) {
			expectedData := []byte(`{"hello":1}`)
			require.Equal(t, expectedData, event.Data)
			require.Equal(t, "test", event.Channel)
			cb(PublishReply{}, nil)
		})
	})

	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	err := client.handlePublish(&protocol.PublishRequest{
		Data:    []byte(`{"hello":1}`),
		Channel: "",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, DisconnectBadRequest, err)

	rwWrapper = testReplyWriterWrapper()
	err = client.handlePublish(&protocol.PublishRequest{
		Data:    []byte(`{"hello":1}`),
		Channel: "test",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Nil(t, rwWrapper.replies[0].Error)
}

func TestClientSideRefresh(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	transport := newTestTransport(func() {})
	ctx := context.Background()
	newCtx := SetCredentials(ctx, &Credentials{
		UserID:   "42",
		ExpireAt: time.Now().Unix() + 60,
	})
	client, _ := newClient(t, newCtx, node, transport)

	node.OnConnecting(func(ctx context.Context, event ConnectEvent) (ConnectReply, error) {
		return ConnectReply{
			ClientSideRefresh: true,
		}, nil
	})

	expireAt := time.Now().Unix() + 60

	node.OnConnect(func(client *Client) {
		client.OnRefresh(func(e RefreshEvent, cb RefreshCallback) {
			require.Equal(t, "test", e.Token)
			cb(RefreshReply{
				ExpireAt: expireAt,
			}, nil)
		})
	})

	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()

	err := client.handleRefresh(&protocol.RefreshRequest{
		Token: "test",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Nil(t, rwWrapper.replies[0].Error)
}

func TestServerSideRefresh(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)

	startExpireAt := time.Now().Unix() + 1
	newCtx := SetCredentials(ctx, &Credentials{
		UserID:   "42",
		ExpireAt: startExpireAt,
	})
	client, _ := newClient(t, newCtx, node, transport)

	node.OnConnecting(func(ctx context.Context, event ConnectEvent) (ConnectReply, error) {
		return ConnectReply{
			ClientSideRefresh: false,
		}, nil
	})

	expireAt := time.Now().Unix() + 60

	done := make(chan struct{})

	node.OnConnect(func(client *Client) {
		client.OnRefresh(func(e RefreshEvent, cb RefreshCallback) {
			require.Equal(t, "", e.Token)
			require.False(t, e.ClientSideRefresh)
			cb(RefreshReply{
				ExpireAt: expireAt,
				Info:     []byte("{}"),
			}, nil)
			close(done)
		})
	})

	connectClientV2(t, client)

	// ExpireAt is +1s — refresh handler should fire shortly after expiry.
	// Use a wider deadline so -race -count=N scheduler stretch doesn't flake.
	select {
	case <-time.After(15 * time.Second):
		require.Fail(t, "timeout waiting for work done")
	case <-done:
	}

	require.True(t, client.nextExpire > startExpireAt)
	require.Equal(t, client.info, []byte("{}"))
}

func TestServerSideRefreshDisconnect(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)

	startExpireAt := time.Now().Unix() + 1
	newCtx := SetCredentials(ctx, &Credentials{
		UserID:   "42",
		ExpireAt: startExpireAt,
	})
	client, _ := newClient(t, newCtx, node, transport)

	node.OnConnecting(func(ctx context.Context, event ConnectEvent) (ConnectReply, error) {
		return ConnectReply{
			ClientSideRefresh: false,
		}, nil
	})

	done := make(chan struct{})
	disconnected := make(chan struct{})

	node.OnConnect(func(client *Client) {
		client.OnRefresh(func(e RefreshEvent, cb RefreshCallback) {
			require.Equal(t, "", e.Token)
			require.False(t, e.ClientSideRefresh)
			cb(RefreshReply{}, DisconnectExpired)
			close(done)
		})
		client.OnDisconnect(func(event DisconnectEvent) {
			require.Equal(t, DisconnectExpired.Code, event.Code)
			close(disconnected)
		})
	})

	connectClientV2(t, client)

	select {
	case <-time.After(5 * time.Second):
		require.Fail(t, "timeout waiting for work done")
	case <-done:
	}

	select {
	case <-time.After(5 * time.Second):
		require.Fail(t, "timeout waiting for client close")
	case <-disconnected:
	}
}

func TestServerSideRefreshCustomError(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)

	startExpireAt := time.Now().Unix() + 1
	newCtx := SetCredentials(ctx, &Credentials{
		UserID:   "42",
		ExpireAt: startExpireAt,
	})
	client, _ := newClient(t, newCtx, node, transport)

	node.OnConnecting(func(ctx context.Context, event ConnectEvent) (ConnectReply, error) {
		return ConnectReply{
			ClientSideRefresh: false,
		}, nil
	})

	done := make(chan struct{})
	disconnected := make(chan struct{})

	node.OnConnect(func(client *Client) {
		client.OnRefresh(func(e RefreshEvent, cb RefreshCallback) {
			require.Equal(t, "", e.Token)
			require.False(t, e.ClientSideRefresh)
			cb(RefreshReply{}, errors.New("boom"))
			close(done)
		})
		client.OnDisconnect(func(event DisconnectEvent) {
			require.Equal(t, DisconnectServerError.Code, event.Code)
			close(disconnected)
		})
	})

	connectClientV2(t, client)

	select {
	case <-time.After(5 * time.Second):
		require.Fail(t, "timeout waiting for work done")
	case <-done:
	}

	select {
	case <-time.After(5 * time.Second):
		require.Fail(t, "timeout waiting for client close")
	case <-disconnected:
	}
}

func TestClientSideSubRefresh(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	transport := newTestTransport(func() {})
	ctx := context.Background()
	newCtx := SetCredentials(ctx, &Credentials{
		UserID:   "42",
		ExpireAt: time.Now().Unix() + 60,
	})
	client, _ := newClient(t, newCtx, node, transport)

	node.OnConnecting(func(ctx context.Context, event ConnectEvent) (ConnectReply, error) {
		return ConnectReply{
			ClientSideRefresh: true,
		}, nil
	})

	expireAt := time.Now().Unix() + 60

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(_ SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options: SubscribeOptions{
					ExpireAt: time.Now().Unix() + 10,
				},
				ClientSideRefresh: true,
			}, nil)
		})
	})

	connectClientV2(t, client)
	subscribeClientV2(t, client, "test")

	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubRefresh(&protocol.SubRefreshRequest{
		Channel: "test",
		Token:   "test_token",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, ErrorNotAvailable, err)

	client.OnSubRefresh(func(e SubRefreshEvent, cb SubRefreshCallback) {
		require.Equal(t, "test_token", e.Token)
		cb(SubRefreshReply{
			ExpireAt: expireAt,
		}, nil)
	})

	rwWrapper = testReplyWriterWrapper()
	err = client.handleSubRefresh(&protocol.SubRefreshRequest{
		Channel: "test",
		Token:   "",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, ErrorBadRequest, err)

	rwWrapper = testReplyWriterWrapper()
	err = client.handleSubRefresh(&protocol.SubRefreshRequest{
		Channel: "test1",
		Token:   "test_token",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, ErrorPermissionDenied, err)

	rwWrapper = testReplyWriterWrapper()
	err = client.handleSubRefresh(&protocol.SubRefreshRequest{
		Channel: "",
		Token:   "test_token",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, DisconnectBadRequest, err)

	rwWrapper = testReplyWriterWrapper()
	err = client.handleSubRefresh(&protocol.SubRefreshRequest{
		Channel: "test",
		Token:   "test_token",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Nil(t, rwWrapper.replies[0].Error)
}

func TestClientSideSubRefreshExpired(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name  string
		reply SubRefreshReply
	}{
		{name: "expired_flag", reply: SubRefreshReply{Expired: true}},
		{name: "expire_at_in_past", reply: SubRefreshReply{ExpireAt: time.Now().Unix() - 60}},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			node := defaultNodeNoHandlers()
			defer func() { _ = node.Shutdown(context.Background()) }()

			transport := newTestTransport(func() {})
			ctx := context.Background()
			newCtx := SetCredentials(ctx, &Credentials{
				UserID:   "42",
				ExpireAt: time.Now().Unix() + 60,
			})
			client, _ := newClient(t, newCtx, node, transport)

			node.OnConnecting(func(ctx context.Context, event ConnectEvent) (ConnectReply, error) {
				return ConnectReply{
					ClientSideRefresh: true,
				}, nil
			})

			disconnected := make(chan uint32, 1)
			node.OnConnect(func(client *Client) {
				client.OnSubscribe(func(_ SubscribeEvent, cb SubscribeCallback) {
					cb(SubscribeReply{
						Options: SubscribeOptions{
							ExpireAt: time.Now().Unix() + 10,
						},
						ClientSideRefresh: true,
					}, nil)
				})
				client.OnSubRefresh(func(_ SubRefreshEvent, cb SubRefreshCallback) {
					cb(tc.reply, nil)
				})
				client.OnDisconnect(func(event DisconnectEvent) {
					disconnected <- event.Code
				})
			})

			connectClientV2(t, client)
			subscribeClientV2(t, client, "test")

			rwWrapper := testReplyWriterWrapper()
			err := client.handleSubRefresh(&protocol.SubRefreshRequest{
				Channel: "test",
				Token:   "expired_token",
			}, &protocol.Command{}, time.Now(), rwWrapper.rw)
			require.NoError(t, err)
			// Disconnected with a reconnect code, no reply.
			require.Empty(t, rwWrapper.replies)

			select {
			case <-time.After(5 * time.Second):
				require.Fail(t, "timeout waiting for client close")
			case code := <-disconnected:
				require.Equal(t, DisconnectSubExpired.Code, code)
			}
		})
	}
}

func TestClientSideSubRefreshUnexpected(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	transport := newTestTransport(func() {})
	ctx := context.Background()
	newCtx := SetCredentials(ctx, &Credentials{
		UserID:   "42",
		ExpireAt: time.Now().Unix() + 60,
	})
	client, _ := newClient(t, newCtx, node, transport)

	node.OnConnecting(func(ctx context.Context, event ConnectEvent) (ConnectReply, error) {
		return ConnectReply{
			ClientSideRefresh: true,
		}, nil
	})

	expireAt := time.Now().Unix() + 60

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(_ SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				ClientSideRefresh: false,
			}, nil)
		})

		client.OnSubRefresh(func(e SubRefreshEvent, cb SubRefreshCallback) {
			require.Equal(t, "test_token", e.Token)
			cb(SubRefreshReply{
				ExpireAt: expireAt,
			}, nil)
		})
	})

	connectClientV2(t, client)
	subscribeClientV2(t, client, "test")

	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubRefresh(&protocol.SubRefreshRequest{
		Channel: "test",
		Token:   "test_token",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.Equal(t, DisconnectBadRequest, err)
}

func TestCloseNoRace(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	done := make(chan struct{})

	node.OnConnect(func(client *Client) {
		client.Disconnect(DisconnectForceNoReconnect)
		time.Sleep(time.Second)
		client.OnDisconnect(func(_ DisconnectEvent) {
			close(done)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	select {
	case <-time.After(time.Second):
		require.Fail(t, "timeout waiting for work done")
	case <-done:
	}
}

func TestClientCheckSubscriptionExpiration(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")

	var nowTime time.Time
	node.mu.Lock()
	node.nowTimeGetter = func() time.Time {
		return nowTime
	}
	node.mu.Unlock()

	chanCtx := ChannelContext{expireAt: 100}

	// not expired.
	nowTime = time.Unix(100, 0)
	client.checkSubscriptionExpiration("channel", chanCtx, 50*time.Second, func(b bool) {
		require.True(t, b)
	})

	// simple refresh unavailable.
	nowTime = time.Unix(200, 0)
	client.checkSubscriptionExpiration("channel", chanCtx, 50*time.Second, func(b bool) {
		require.False(t, b)
	})

	// refreshed but expired.
	client.eventHub.subRefreshHandler = func(event SubRefreshEvent, cb SubRefreshCallback) {
		require.Equal(t, "channel", event.Channel)
		cb(SubRefreshReply{Expired: true}, nil)
	}
	nowTime = time.Unix(200, 0)
	client.checkSubscriptionExpiration("channel", chanCtx, 50*time.Second, func(b bool) {
		require.False(t, b)
	})

	// refreshed but not really.
	client.eventHub.subRefreshHandler = func(event SubRefreshEvent, cb SubRefreshCallback) {
		require.Equal(t, "channel", event.Channel)
		cb(SubRefreshReply{ExpireAt: 150}, nil)
	}
	nowTime = time.Unix(200, 0)
	client.checkSubscriptionExpiration("channel", chanCtx, 50*time.Second, func(b bool) {
		require.False(t, b)
	})

	// refreshed but unknown channel.
	client.eventHub.subRefreshHandler = func(event SubRefreshEvent, cb SubRefreshCallback) {
		require.Equal(t, "channel", event.Channel)
		cb(SubRefreshReply{
			ExpireAt: 250,
			Info:     []byte("info"),
		}, nil)
	}
	nowTime = time.Unix(200, 0)
	client.checkSubscriptionExpiration("channel", chanCtx, 50*time.Second, func(b bool) {
		require.True(t, b)
	})
	require.NotContains(t, client.channels, "channel")

	// refreshed.
	client.channels["channel"] = ChannelContext{}
	client.eventHub.subRefreshHandler = func(event SubRefreshEvent, cb SubRefreshCallback) {
		require.Equal(t, "channel", event.Channel)
		cb(SubRefreshReply{
			ExpireAt: 250,
			Info:     []byte("info"),
		}, nil)
	}
	nowTime = time.Unix(200, 0)
	client.checkSubscriptionExpiration("channel", chanCtx, 50*time.Second, func(b bool) {
		require.True(t, b)
	})
	require.Contains(t, client.channels, "channel")
	require.EqualValues(t, 250, client.channels["channel"].expireAt)
	require.Equal(t, []byte("info"), client.channels["channel"].info)

	// Error from handler.
	client.eventHub.subRefreshHandler = func(event SubRefreshEvent, cb SubRefreshCallback) {
		cb(SubRefreshReply{}, DisconnectExpired)
	}
	nowTime = time.Unix(200, 0)
	client.checkSubscriptionExpiration("channel", chanCtx, 50*time.Second, func(b bool) {
		require.False(t, b)
	})
}

func TestClientCheckPosition(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")

	node.mu.Lock()
	node.nowTimeGetter = func() time.Time {
		return time.Unix(200, 0)
	}
	node.mu.Unlock()

	// no flagPositioning.
	got := client.checkPosition(300*time.Second, "channel", ChannelContext{})
	require.True(t, got)

	// not initial, not time to check.
	got = client.checkPosition(300*time.Second, "channel", ChannelContext{positionCheckTime: 50, flags: flagPositioning})
	require.True(t, got)

	// not subscribed.
	got = client.checkPosition(100*time.Second, "channel", ChannelContext{
		positionCheckTime: 50, flags: flagPositioning, metaTTLSeconds: 10,
	})
	require.True(t, got)

	// closed client.
	client.mu.Lock()
	client.status = statusClosed
	client.mu.Unlock()
	got = client.checkPosition(100*time.Second, "channel", ChannelContext{
		positionCheckTime: 50, flags: flagPositioning, metaTTLSeconds: 10,
	})
	require.True(t, got)
}

func TestErrLogLevel(t *testing.T) {
	t.Parallel()
	require.Equal(t, LogLevelInfo, errLogLevel(ErrorNotAvailable))
	require.Equal(t, LogLevelError, errLogLevel(errors.New("boom")))
}

func errLogLevel(err error) LogLevel {
	logLevel := LogLevelInfo
	if !errors.Is(err, ErrorNotAvailable) {
		logLevel = LogLevelError
	}
	return logLevel
}

func TestClientTransportWriteError(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		Name               string
		Error              error
		ExpectedDisconnect Disconnect
	}{
		{"disconnect", DisconnectSlow, DisconnectSlow},
		{"other", errors.New("boom"), DisconnectWriteError},
	}

	for _, tt := range testCases {
		t.Run(tt.Name, func(t *testing.T) {
			node := defaultTestNode()
			defer func() { _ = node.Shutdown(context.Background()) }()
			ctx, cancel := context.WithCancel(context.Background())
			transport := newTestTransport(cancel)
			transport.sink = make(chan []byte, 100)
			transport.writeErr = tt.Error
			transport.writeErrorContent = "test trigger message"

			doneUnsubscribe := make(chan struct{})
			doneDisconnect := make(chan struct{})

			node.OnConnect(func(client *Client) {
				client.OnUnsubscribe(func(event UnsubscribeEvent) {
					require.Equal(t, UnsubscribeCodeDisconnect, event.Code)
					require.Equal(t, tt.ExpectedDisconnect.Code, event.Disconnect.Code)
					close(doneUnsubscribe)
				})

				client.OnDisconnect(func(event DisconnectEvent) {
					require.Equal(t, tt.ExpectedDisconnect.Code, event.Code)
					close(doneDisconnect)
				})
			})

			newCtx := SetCredentials(ctx, &Credentials{UserID: "42"})
			client, _ := newClient(t, newCtx, node, transport)

			connectClientV2(t, client)

			rwWrapper := testReplyWriterWrapper()
			client.channels["test"] = ChannelContext{}
			subCtx := client.subscribeCmd(&protocol.SubscribeRequest{
				Channel: "test",
			}, SubscribeReply{}, &protocol.Command{}, false, time.Time{}, rwWrapper.rw)
			require.Nil(t, subCtx.disconnect)
			require.Nil(t, subCtx.err)
			require.Nil(t, rwWrapper.replies[0].Error)

			require.Equal(t, 1, node.Hub().NumSubscribers("test"))

			_, err := node.Publish("test", []byte(`{"text": "test trigger message"}`))
			require.NoError(t, err)

			select {
			case <-time.After(time.Second):
				require.Fail(t, "client not unsubscribed")
			case <-doneUnsubscribe:
				select {
				case <-time.After(time.Second):
					require.Fail(t, "client not closed")
				case <-doneDisconnect:
				}
			}
		})
	}
}

func TestFlagExists(t *testing.T) {
	t.Parallel()
	flags := PushFlagDisconnect
	require.True(t, hasFlag(flags, PushFlagDisconnect))
}

func TestFlagNotExists(t *testing.T) {
	t.Parallel()
	var flags uint64
	require.False(t, hasFlag(flags, PushFlagDisconnect))
}

func TestConcurrentSameChannelSubscribe(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	var wg sync.WaitGroup
	concurrency := 10
	wg.Add(concurrency)

	onSubscribe := make(chan struct{})

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			go func() {
				cb(SubscribeReply{
					Options: SubscribeOptions{
						EnableRecovery: true,
					},
				}, nil)
				close(onSubscribe)
			}()
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	var subscribeErrors []string
	var mu sync.Mutex

	for i := 0; i < concurrency; i++ {
		go func() {
			defer wg.Done()
			rwWrapper := testReplyWriterWrapper()
			err := client.handleSubscribe(&protocol.SubscribeRequest{
				Channel: "test1",
				Recover: true,
				Offset:  0,
			}, &protocol.Command{}, time.Now(), rwWrapper.rw)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				subscribeErrors = append(subscribeErrors, err.Error())
			} else {
				subscribeErrors = append(subscribeErrors, "nil")
			}
		}()
	}

	wg.Wait()

	<-onSubscribe

	var n int
	for _, e := range subscribeErrors {
		if e == "105: already subscribed" {
			n++
		}
	}
	require.Equal(t, concurrency-1, n)
}

type slowHistoryBroker struct {
	startPublishingCh chan struct{}
	stopPublishingCh  chan struct{}
	*MemoryBroker
	err error
}

func (b *slowHistoryBroker) setError(err error) {
	b.err = err
}

func (b *slowHistoryBroker) History(ctx context.Context, ch string, opts HistoryOptions) ([]*Publication, StreamPosition, error) {
	close(b.startPublishingCh)
	res, sp, err := b.MemoryBroker.History(ctx, ch, opts)
	<-b.stopPublishingCh
	if b.err != nil {
		return nil, StreamPosition{}, b.err
	}
	return res, sp, err
}

func TestSubscribeWithBufferedPublications(t *testing.T) {
	t.Parallel()
	node, err := New(Config{
		LogLevel:   LogLevelTrace,
		LogHandler: func(entry LogEntry) {},
	})
	if err != nil {
		panic(err)
	}
	startPublishingCh := make(chan struct{})
	stopPublishingCh := make(chan struct{})
	broker, err := NewMemoryBroker(node, MemoryBrokerConfig{})
	require.NoError(t, err)
	node.SetBroker(&slowHistoryBroker{startPublishingCh: startPublishingCh, stopPublishingCh: stopPublishingCh, MemoryBroker: broker})
	err = node.Run()
	require.NoError(t, err)
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options: SubscribeOptions{
					EnableRecovery: true,
				},
			}, nil)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	go func() {
		<-startPublishingCh
		for i := 0; i < 5; i++ {
			_, err := node.Publish("test1", []byte(`{}`), WithHistory(100, 60*time.Second))
			require.NoError(t, err)
		}
		close(stopPublishingCh)
	}()
	err = client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test1",
		Recover: true,
		Offset:  0,
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Equal(t, 1, len(rwWrapper.replies))
	require.Nil(t, rwWrapper.replies[0].Error)
	res := extractSubscribeResult(rwWrapper.replies)
	require.Equal(t, uint64(0), res.Offset)
	require.True(t, res.Recovered)
	require.Len(t, res.Publications, 5)
	require.Equal(t, 1, len(client.Channels()))
}

func TestClientChannelsWhileSubscribing(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	waitCh := make(chan struct{})
	doneCh := make(chan struct{})

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			go func() {
				<-waitCh
				cb(SubscribeReply{
					Options: SubscribeOptions{},
				}, nil)
				close(doneCh)
			}()
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test1",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Equal(t, 0, len(client.Channels()))
	require.False(t, client.IsSubscribed("test1"))
	close(waitCh)
	<-doneCh
	require.Equal(t, 1, len(client.Channels()))
}

func TestClientChannelsCleanupOnSubscribeError(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{}, ErrorInternal)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test1",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Len(t, client.channels, 0)
}

func TestClientChannelsCleanupOnSubscribeDisconnect(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{}, DisconnectChannelLimit)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test1",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Len(t, client.channels, 0)
}

func TestClientSubscribingChannelsCleanupOnClientClose(t *testing.T) {
	t.Parallel()
	node, err := New(Config{
		LogLevel:   LogLevelTrace,
		LogHandler: func(entry LogEntry) {},
	})
	if err != nil {
		panic(err)
	}
	startPublishingCh := make(chan struct{})
	stopPublishingCh := make(chan struct{})
	disconnectedCh := make(chan struct{})
	broker, err := NewMemoryBroker(node, MemoryBrokerConfig{})
	require.NoError(t, err)
	node.SetBroker(&slowHistoryBroker{startPublishingCh: startPublishingCh, stopPublishingCh: stopPublishingCh, MemoryBroker: broker})
	err = node.Run()
	require.NoError(t, err)
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			go func() {
				cb(SubscribeReply{
					Options: SubscribeOptions{
						EnableRecovery: true,
					},
				}, nil)
			}()
		})

		client.OnDisconnect(func(event DisconnectEvent) {
			close(disconnectedCh)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	err = client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test1",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)

	<-startPublishingCh
	close(stopPublishingCh)
	client.Disconnect()
	<-disconnectedCh
	require.Len(t, node.Hub().Channels(), 0, node.Hub().Channels())
}

func TestClientSubscribingChannelsCleanupOnHistoryError(t *testing.T) {
	t.Parallel()
	node, err := New(Config{
		LogLevel:   LogLevelTrace,
		LogHandler: func(entry LogEntry) {},
	})
	if err != nil {
		panic(err)
	}
	startPublishingCh := make(chan struct{})
	stopPublishingCh := make(chan struct{})
	broker, err := NewMemoryBroker(node, MemoryBrokerConfig{})
	require.NoError(t, err)
	slowBroker := &slowHistoryBroker{startPublishingCh: startPublishingCh, stopPublishingCh: stopPublishingCh, MemoryBroker: broker}
	slowBroker.setError(ErrorNotAvailable)
	node.SetBroker(slowBroker)
	err = node.Run()
	require.NoError(t, err)
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options: SubscribeOptions{
					EnableRecovery: true,
				},
			}, nil)
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	close(stopPublishingCh)

	rwWrapper := testReplyWriterWrapper()
	err = client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test1",
	}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Len(t, node.Hub().Channels(), 0, node.Hub().Channels())
}

func TestClientOnStateSnapshot(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnect(func(client *Client) {
		client.OnStateSnapshot(func() (any, error) {
			return 1, nil
		})
	})

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)

	result, err := client.StateSnapshot()
	require.NoError(t, err)
	num, ok := result.(int)
	require.True(t, ok)
	require.Equal(t, 1, num)
}

func connectClientV2(t testing.TB, client *Client) {
	rwWrapper := testReplyWriterWrapper()
	err := client.connectCmd(&protocol.ConnectRequest{}, &protocol.Command{}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Nil(t, rwWrapper.replies[0].Error)
	require.True(t, client.authenticated)
	client.triggerConnect()
	client.scheduleOnConnectTimers()
}

func newReplyDecoder(enc protocol.Type, data []byte) protocol.ReplyDecoder {
	if enc == protocol.TypeJSON {
		return protocol.NewJSONReplyDecoder(data)
	}
	return protocol.NewProtobufReplyDecoder(data)
}

func decodeReply(t *testing.T, protoType protocol.Type, data []byte) *protocol.Reply {
	decoder := newReplyDecoder(protoType, data)
	reply, err := decoder.Decode()
	require.NoError(t, err)
	return reply
}

func TestClientV2ReplyConstruction(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	clientV2 := newTestClientV2(t, node, "42")

	data, err := clientV2.getRefreshPushReply(&protocol.Refresh{})
	require.NoError(t, err)
	require.NotNil(t, decodeReply(t, protocol.TypeJSON, data).Push.Refresh)

	data, err = clientV2.getUnsubscribePushReply("test", unsubscribeServer)
	require.NoError(t, err)
	require.NotNil(t, decodeReply(t, protocol.TypeJSON, data).Push.Unsubscribe)

	data, err = clientV2.getSendPushReply([]byte("{}"))
	require.NoError(t, err)
	require.NotNil(t, decodeReply(t, protocol.TypeJSON, data).Push.Message)

	data, err = clientV2.getSubscribePushReply("test", &protocol.SubscribeResult{})
	require.NoError(t, err)
	require.NotNil(t, decodeReply(t, protocol.TypeJSON, data).Push.Subscribe)

	data, err = clientV2.getDisconnectPushReply(DisconnectForceNoReconnect)
	require.NoError(t, err)
	require.NotNil(t, decodeReply(t, protocol.TypeJSON, data).Push.Disconnect)

	reply, err := clientV2.getConnectPushReply(&protocol.ConnectResult{})
	require.NoError(t, err)
	require.NotNil(t, reply.Push.Connect)

	reply, err = clientV2.getRPCCommandReply(&protocol.RPCResult{})
	require.NoError(t, err)
	require.NotNil(t, reply.Rpc)

	reply, err = clientV2.getSubscribeCommandReply(&protocol.SubscribeResult{})
	require.NoError(t, err)
	require.NotNil(t, reply.Subscribe)

	reply, err = clientV2.getHistoryCommandReply(&protocol.HistoryResult{})
	require.NoError(t, err)
	require.NotNil(t, reply.History)

	reply, err = clientV2.getPresenceStatsCommandReply(&protocol.PresenceStatsResult{})
	require.NoError(t, err)
	require.NotNil(t, reply.PresenceStats)

	reply, err = clientV2.getPresenceCommandReply(&protocol.PresenceResult{})
	require.NoError(t, err)
	require.NotNil(t, reply.Presence)

	reply, err = clientV2.getPublishCommandReply(&protocol.PublishResult{})
	require.NoError(t, err)
	require.NotNil(t, reply.Publish)

	reply, err = clientV2.getUnsubscribeCommandReply(&protocol.UnsubscribeResult{})
	require.NoError(t, err)
	require.NotNil(t, reply.Unsubscribe)

	reply, err = clientV2.getSubRefreshCommandReply(&protocol.SubRefreshResult{})
	require.NoError(t, err)
	require.NotNil(t, reply.SubRefresh)

	reply, err = clientV2.getRefreshCommandReply(&protocol.RefreshResult{})
	require.NoError(t, err)
	require.NotNil(t, reply.Refresh)

	reply, err = clientV2.getConnectCommandReply(&protocol.ConnectResult{})
	require.NoError(t, err)
	require.NotNil(t, reply.Connect)
}

func TestClient_HandleCommandV2_UnnecessaryPong(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	clientV2 := newTestClientV2(t, node, "42")

	ok := clientV2.HandleCommand(&protocol.Command{
		Connect: &protocol.ConnectRequest{},
	}, 0)
	// Interpreted as PONG in ProtocolVersion2. But it's unnecessary as ping not issued yet.
	require.False(t, ok)
}

func TestClient_HandleCommandV2_Pong(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	clientV2 := newTestClientV2(t, node, "42")

	clientV2.startWriter(0, 0, 0, 0, false)
	clientV2.sendPing()
	ok := clientV2.HandleCommand(&protocol.Command{
		Connect: &protocol.ConnectRequest{},
	}, 0)
	// Interpreted as PONG in ProtocolVersion2.
	require.True(t, ok)
	require.NotZero(t, clientV2.lastSeen)
}

func TestClient_HandleCommandV2_NonAuthenticated(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	clientV2 := newTestClientV2(t, node, "42")

	ok := clientV2.HandleCommand(&protocol.Command{
		Id:        1,
		Subscribe: &protocol.SubscribeRequest{},
	}, 0)
	require.False(t, ok)
}

func TestClientLevelPing(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	done := make(chan struct{})
	// Short ping/pong durations so the test finishes quickly. First ping fires
	// in [PingInterval/2, PingInterval], then PongTimeout starts before
	// DisconnectNoPong. The test purpose (disconnect after ping+pong window
	// when no pong arrives) is duration-agnostic.
	pingInterval := 1 * time.Second
	pongTimeout := 500 * time.Millisecond
	node.OnConnecting(func(context.Context, ConnectEvent) (ConnectReply, error) {
		return ConnectReply{
			PingPongConfig: &PingPongConfig{
				PingInterval: pingInterval,
				PongTimeout:  pongTimeout,
			},
		}, nil
	})
	node.OnConnect(func(client *Client) {
		client.OnDisconnect(func(event DisconnectEvent) {
			require.Equal(t, DisconnectNoPong.Code, event.Disconnect.Code)
			close(done)
		})
	})
	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)
	transport.setProtocolVersion(ProtocolVersion2)
	transport.setPing(0, 0)
	client := newTestClientCustomTransport(t, ctx, node, transport, "42")
	connectClientV2(t, client)
	select {
	case <-done:
	case <-time.After(pingInterval + pongTimeout + time.Second):
		t.Fatal("no disconnect in timeout")
	}
}

func TestNoClientLevelPing(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	done := make(chan struct{})
	node.OnConnect(func(client *Client) {
		client.OnDisconnect(func(event DisconnectEvent) {
			require.NotEqual(t, DisconnectNoPong.Code, event.Disconnect.Code)
			close(done)
		})
	})
	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)
	transport.setProtocolVersion(ProtocolVersion2)
	transport.setPing(-1, 0)
	client := newTestClientCustomTransport(t, ctx, node, transport, "42")
	connectClientV2(t, client)
	// Wait must exceed defaultPingInterval+defaultPongTimeout so a regression
	// where the -1 disable falls through to defaults would still produce a
	// disconnect within the window. Test-init shrinks the defaults to a few
	// hundred ms (see config_test.go); production keeps 25s/10s.
	select {
	case <-done:
		t.Fatal("should not disconnect when ping is disabled")
	case <-time.After(defaultPingInterval + defaultPongTimeout + 200*time.Millisecond):
	}
}

func TestClient_HandleCommandV2(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnecting(func(ctx context.Context, event ConnectEvent) (ConnectReply, error) {
		return ConnectReply{
			ClientSideRefresh: true,
		}, nil
	})

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, callback SubscribeCallback) {
			callback(SubscribeReply{
				ClientSideRefresh: true,
			}, nil)
		})
		client.OnRPC(func(event RPCEvent, callback RPCCallback) {
			callback(RPCReply{}, nil)
		})
		client.OnPublish(func(event PublishEvent, callback PublishCallback) {
			callback(PublishReply{}, nil)
		})
		client.OnMessage(func(event MessageEvent) {

		})
		client.OnPresence(func(event PresenceEvent, callback PresenceCallback) {
			callback(PresenceReply{}, nil)
		})
		client.OnPresenceStats(func(event PresenceStatsEvent, callback PresenceStatsCallback) {
			callback(PresenceStatsReply{}, nil)
		})
		client.OnHistory(func(event HistoryEvent, callback HistoryCallback) {
			callback(HistoryReply{}, nil)
		})
		client.OnRefresh(func(event RefreshEvent, callback RefreshCallback) {
			callback(RefreshReply{}, nil)
		})
		client.OnSubRefresh(func(event SubRefreshEvent, callback SubRefreshCallback) {
			callback(SubRefreshReply{}, nil)
		})
	})

	clientV2 := newTestClientV2(t, node, "42")

	ok := clientV2.HandleCommand(&protocol.Command{
		Id:      1,
		Connect: &protocol.ConnectRequest{},
	}, 0)
	require.True(t, ok)

	ok = clientV2.HandleCommand(&protocol.Command{
		Id: 2,
		Subscribe: &protocol.SubscribeRequest{
			Channel: "test",
		},
	}, 0)
	require.True(t, ok)

	ok = clientV2.HandleCommand(&protocol.Command{
		Id: 3,
		Unsubscribe: &protocol.UnsubscribeRequest{
			Channel: "test",
		},
	}, 0)
	require.True(t, ok)

	ok = clientV2.HandleCommand(&protocol.Command{
		Id: 2,
		Subscribe: &protocol.SubscribeRequest{
			Channel: "test",
		},
	}, 0)
	require.True(t, ok)

	ok = clientV2.HandleCommand(&protocol.Command{
		Id:  4,
		Rpc: &protocol.RPCRequest{},
	}, 0)
	require.True(t, ok)

	ok = clientV2.HandleCommand(&protocol.Command{
		Id: 5,
		Publish: &protocol.PublishRequest{
			Channel: "test",
			Data:    []byte("{}"),
		},
	}, 0)
	require.True(t, ok)

	ok = clientV2.HandleCommand(&protocol.Command{
		Send: &protocol.SendRequest{
			Data: []byte("test"),
		},
	}, 0)
	require.True(t, ok)

	ok = clientV2.HandleCommand(&protocol.Command{
		Id: 6,
		Presence: &protocol.PresenceRequest{
			Channel: "test",
		},
	}, 0)
	require.True(t, ok)

	ok = clientV2.HandleCommand(&protocol.Command{
		Id: 7,
		PresenceStats: &protocol.PresenceStatsRequest{
			Channel: "test",
		},
	}, 0)
	require.True(t, ok)

	ok = clientV2.HandleCommand(&protocol.Command{
		Id: 8,
		History: &protocol.HistoryRequest{
			Channel: "test",
		},
	}, 0)
	require.True(t, ok)

	ok = clientV2.HandleCommand(&protocol.Command{
		Id: 9,
		Refresh: &protocol.RefreshRequest{
			Token: "test",
		},
	}, 0)
	require.True(t, ok)

	ok = clientV2.HandleCommand(&protocol.Command{
		Id: 10,
		SubRefresh: &protocol.SubRefreshRequest{
			Channel: "test",
			Token:   "test",
		},
	}, 0)
	require.True(t, ok)

	// Only with id set - should result into a disconnect.
	ok = clientV2.HandleCommand(&protocol.Command{
		Id: 5,
	}, 0)
	require.False(t, ok)
}

// Not looking at subscribe result - just execute subscribe command.
func asyncSubscribeClient(t testing.TB, client *Client, ch string) {
	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: ch,
	}, &protocol.Command{Id: 1}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
}

// Not looking at unsubscribe result - just execute subscribe command.
func asyncUnsubscribeClient(t testing.TB, client *Client, ch string) {
	rwWrapper := testReplyWriterWrapper()
	err := client.handleUnsubscribe(&protocol.UnsubscribeRequest{
		Channel: ch,
	}, &protocol.Command{Id: 1}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
}

func TestClientUnsubscribeDuringSubscribe(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	subscribedCh := make(chan struct{}, 1)
	unsubscribedCh := make(chan struct{}, 1)
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			go func() {
				defer func() {
					subscribedCh <- struct{}{}
				}()
				time.Sleep(200 * time.Millisecond)
				cb(SubscribeReply{}, nil)
			}()
		})
		client.OnUnsubscribe(func(e UnsubscribeEvent) {
			<-subscribedCh
			unsubscribedCh <- struct{}{}
		})
	})
	defer func() { _ = node.Shutdown(context.Background()) }()
	client := newTestClient(t, node, "42")
	connectClientV2(t, client)
	asyncSubscribeClient(t, client, "test")
	asyncUnsubscribeClient(t, client, "test")
	client.mu.Lock()
	_, ok := client.channels["test"]
	client.mu.Unlock()
	require.False(t, ok)
	waitWithTimeout(t, unsubscribedCh)
}

func TestClientUnsubscribeDuringSubscribeWithError(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	subscribedCh := make(chan struct{}, 1)
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			go func() {
				defer func() {
					subscribedCh <- struct{}{}
				}()
				time.Sleep(200 * time.Millisecond)
				cb(SubscribeReply{}, ErrorInternal)
			}()
		})
		client.OnUnsubscribe(func(e UnsubscribeEvent) {
			t.Fatal("unexpected unsubscribe")
		})
	})
	defer func() { _ = node.Shutdown(context.Background()) }()
	client := newTestClient(t, node, "42")
	connectClientV2(t, client)
	asyncSubscribeClient(t, client, "test")
	asyncUnsubscribeClient(t, client, "test")
	client.mu.Lock()
	_, ok := client.channels["test"]
	client.mu.Unlock()
	require.False(t, ok)
	waitWithTimeout(t, subscribedCh)
	err := client.close(DisconnectForceNoReconnect)
	require.NoError(t, err)
}

func TestClientUnsubscribeDuringSubscribeCorrectChannels(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	subscribedCh := make(chan struct{})
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			go func() {
				time.Sleep(1000 * time.Millisecond)
				cb(SubscribeReply{}, nil)
				close(subscribedCh)
			}()
		})
		client.OnUnsubscribe(func(e UnsubscribeEvent) {
		})
	})
	defer func() { _ = node.Shutdown(context.Background()) }()
	client := newTestClient(t, node, "42")
	connectClientV2(t, client)
	asyncSubscribeClient(t, client, "test")
	asyncUnsubscribeClient(t, client, "test")
	client.mu.Lock()
	_, ok := client.channels["test"]
	client.mu.Unlock()
	require.False(t, ok)
	<-subscribedCh
	require.Equal(t, 0, node.Hub().NumChannels())
	err := client.close(DisconnectForceNoReconnect)
	require.NoError(t, err)
}

func TestClientConnectNoErrorToDisconnect(t *testing.T) {
	t.Parallel()
	errBoom := errors.New("boom")

	testCases := []struct {
		Name           string
		Err            error
		CommandReadErr error
	}{
		{"nil", nil, nil},
		{"error", errBoom, nil},
		{"cmd_read_error", nil, errBoom},
	}

	for _, tt := range testCases {
		t.Run(tt.Name, func(t *testing.T) {
			node := defaultTestNode()
			defer func() { _ = node.Shutdown(context.Background()) }()

			node.OnCommandRead(func(client *Client, event CommandReadEvent) error {
				require.NotNil(t, event.Command.Connect)
				return tt.CommandReadErr
			})

			node.OnConnecting(func(context.Context, ConnectEvent) (ConnectReply, error) {
				return ConnectReply{}, tt.Err
			})
			transport := newTestTransport(func() {})
			transport.setUnidirectional(true)
			transport.sink = make(chan []byte, 100)
			ctx := context.Background()
			newCtx := SetCredentials(ctx, &Credentials{UserID: "42"})
			client, _ := newClient(t, newCtx, node, transport)
			err := client.ConnectNoErrorToDisconnect(ConnectRequest{})
			if tt.Err != nil {
				require.Equal(t, tt.Err, err)
			} else if tt.CommandReadErr != nil {
				require.Equal(t, tt.CommandReadErr, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestClientConnect(t *testing.T) {
	t.Parallel()
	errBoom := errors.New("boom")

	testCases := []struct {
		Name           string
		Err            error
		CommandReadErr error
	}{
		{"nil", nil, nil},
		{"error", errBoom, nil},
		{"cmd_read_error", nil, errBoom},
	}

	for _, tt := range testCases {
		t.Run(tt.Name, func(t *testing.T) {
			node := defaultTestNode()
			defer func() { _ = node.Shutdown(context.Background()) }()

			node.OnCommandRead(func(client *Client, event CommandReadEvent) error {
				require.NotNil(t, event.Command.Connect)
				return tt.CommandReadErr
			})

			node.OnConnecting(func(context.Context, ConnectEvent) (ConnectReply, error) {
				return ConnectReply{}, tt.Err
			})

			transport := newTestTransport(func() {})
			transport.setUnidirectional(true)
			transport.sink = make(chan []byte, 100)
			ctx := context.Background()
			newCtx := SetCredentials(ctx, &Credentials{UserID: "42"})
			client, _ := newClient(t, newCtx, node, transport)
			client.Connect(ConnectRequest{})
			if tt.Err != nil || tt.CommandReadErr != nil {
				msg := <-transport.sink
				require.True(t, strings.HasPrefix(string(msg), `{"disconnect"`))
			} else {
				msg := <-transport.sink
				require.True(t, strings.HasPrefix(string(msg), `{"connect"`))
			}
		})
	}
}

func TestRedactCommand(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		input    *protocol.Command
		expected *protocol.Command
	}{
		{
			name: "Redact Connect Token",
			input: &protocol.Command{
				Connect: &protocol.ConnectRequest{Token: "original-token"},
			},
			expected: &protocol.Command{
				Connect: &protocol.ConnectRequest{Token: redacted},
			},
		},
		{
			name: "Redact Connect Headers",
			input: &protocol.Command{
				Connect: &protocol.ConnectRequest{Headers: map[string]string{
					"Authorization": "Bearer XXX",
				}},
			},
			expected: &protocol.Command{
				Connect: &protocol.ConnectRequest{Headers: map[string]string{
					"Authorization": redacted,
				}},
			},
		},
		{
			name: "Redact Subscribe Token",
			input: &protocol.Command{
				Subscribe: &protocol.SubscribeRequest{Token: "original-token"},
			},
			expected: &protocol.Command{
				Subscribe: &protocol.SubscribeRequest{Token: redacted},
			},
		},
		{
			name: "Redact Refresh Token",
			input: &protocol.Command{
				Refresh: &protocol.RefreshRequest{Token: "original-token"},
			},
			expected: &protocol.Command{
				Refresh: &protocol.RefreshRequest{Token: redacted},
			},
		},
		{
			name: "Redact SubRefresh Token",
			input: &protocol.Command{
				SubRefresh: &protocol.SubRefreshRequest{Token: "original-token"},
			},
			expected: &protocol.Command{
				SubRefresh: &protocol.SubRefreshRequest{Token: redacted},
			},
		},
		{
			name: "No Tokens to Redact",
			input: &protocol.Command{
				Presence: &protocol.PresenceRequest{}, // Commands without token fields
			},
			expected: &protocol.Command{
				Presence: &protocol.PresenceRequest{},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := redactCommand(tt.input)
			require.Equal(t, tt.expected, result, "Tokens should be correctly redacted")
		})
	}
}

func TestWrappedDisconnect(t *testing.T) {
	t.Parallel()
	t.Run("Pointer to Disconnect no wrap", func(t *testing.T) {
		originalDisconnect := &Disconnect{
			Code:   1001,
			Reason: "Test disconnect",
		}

		d, ok := disconnectFromError(originalDisconnect)
		require.True(t, ok)
		require.Equal(t, uint32(1001), d.Code, "disconnect code should match")
		require.Equal(t, "Test disconnect", d.Reason, "disconnect reason should match")
	})

	t.Run("Value of Disconnect no wrap", func(t *testing.T) {
		originalDisconnect := Disconnect{
			Code:   1001,
			Reason: "Test disconnect",
		}
		d, ok := disconnectFromError(originalDisconnect)
		require.True(t, ok)
		require.Equal(t, uint32(1001), d.Code, "disconnect code should match")
		require.Equal(t, "Test disconnect", d.Reason, "disconnect reason should match")
	})

	t.Run("Pointer to Disconnect", func(t *testing.T) {
		originalDisconnect := &Disconnect{
			Code:   1001,
			Reason: "Test disconnect",
		}
		wrappedErr := fmt.Errorf("wrapped error: %w", originalDisconnect)
		d, ok := disconnectFromError(wrappedErr)
		require.True(t, ok)
		require.Equal(t, uint32(1001), d.Code, "disconnect code should match")
		require.Equal(t, "Test disconnect", d.Reason, "disconnect reason should match")
	})

	t.Run("Value of Disconnect", func(t *testing.T) {
		originalDisconnect := Disconnect{
			Code:   1001,
			Reason: "Test disconnect",
		}
		wrappedErr := fmt.Errorf("wrapped error: %w", originalDisconnect)
		d, ok := disconnectFromError(wrappedErr)
		require.True(t, ok)
		require.Equal(t, uint32(1001), d.Code, "disconnect code should match")
		require.Equal(t, "Test disconnect", d.Reason, "disconnect reason should match")
	})
}

func benchNodeNoHandlers() *Node {
	n, err := New(Config{
		LogLevel:   LogLevelError,
		LogHandler: func(entry LogEntry) {},
	})
	if err != nil {
		panic(err)
	}
	err = n.Run()
	if err != nil {
		panic(err)
	}
	return n
}

func BenchmarkClientRPC(b *testing.B) {
	node := benchNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	node.OnConnect(func(client *Client) {
		client.OnRPC(func(event RPCEvent, callback RPCCallback) {
			callback(RPCReply{
				Data: []byte(`{}`),
			}, nil)
		})
	})
	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)
	transport.setProtocolVersion(ProtocolVersion2)
	transport.setPing(-1, 0)
	sink := make(chan []byte, 100)
	transport.setSink(sink)
	transport.setProtocolType(ProtocolTypeProtobuf)
	client := newTestClientCustomTransport(b, ctx, node, transport, "42")
	connectClientV2(b, client)
	<-sink
	rpcCmd := &protocol.Command{
		Id: 2,
		Rpc: &protocol.RPCRequest{
			Data: []byte(`{"key":"valuevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevaluevalue"}`),
		},
	}
	frame, err := protocol.NewProtobufCommandEncoder().Encode(rpcCmd)
	require.NoError(b, err)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		decoder := protocol.GetStreamCommandDecoderLimited(protocol.TypeProtobuf, bytes.NewReader(frame), 1<<20)
		cmd, cmdProtocolSize, err := decoder.Decode()
		require.NoError(b, err)
		client.HandleCommand(cmd, cmdProtocolSize)
		<-sink
		protocol.PutStreamCommandDecoder(protocol.TypeProtobuf, decoder)
	}
}

func TestMaxTTLSeconds(t *testing.T) {
	t.Parallel()
	// Test that maxTTLSeconds is correctly set to 1 year
	expectedMaxTTL := 365 * 24 * 3600
	require.Equal(t, expectedMaxTTL, maxTTLSeconds)
}

func TestClientExpireTTLCapping(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")

	// Mock refresh handler that returns a very large ExpireAt
	refreshHandlerCalled := false
	client.eventHub.refreshHandler = func(event RefreshEvent, cb RefreshCallback) {
		refreshHandlerCalled = true
		// Return an expireAt far in the future (beyond maxTTLSeconds)
		futureTime := time.Now().Unix() + maxTTLSeconds + 1000000
		cb(RefreshReply{ExpireAt: futureTime}, nil)
	}

	// Set client expiration to trigger refresh
	client.mu.Lock()
	client.exp = time.Now().Unix() - 1 // expired
	client.mu.Unlock()

	client.expire()

	require.True(t, refreshHandlerCalled)

	// Verify that expiration was capped to maxTTLSeconds
	client.mu.RLock()
	actualExp := client.exp
	nowUnix := time.Now().Unix()
	client.mu.RUnlock()

	require.True(t, actualExp <= nowUnix+maxTTLSeconds)
	require.True(t, actualExp > nowUnix) // Should still be in the future
}

func TestConnectTTLCapping(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	// Create credentials with very large ExpireAt
	futureTime := time.Now().Unix() + maxTTLSeconds + 1000000
	credentials := &Credentials{
		UserID:   "42",
		ExpireAt: futureTime,
	}

	// Set credentials in context.
	ctx := SetCredentials(context.Background(), credentials)
	transport := newTestTransport(func() {})
	client, _ := newClient(t, ctx, node, transport)

	rwWrapper := testReplyWriterWrapper()
	connectReq := &protocol.ConnectRequest{}
	cmd := &protocol.Command{Id: 1, Connect: connectReq}

	err := client.connectCmd(connectReq, cmd, time.Now(), rwWrapper.rw)
	require.NoError(t, err)

	// Verify that client expiration was capped
	client.mu.RLock()
	actualExp := client.exp
	nowUnix := time.Now().Unix()
	client.mu.RUnlock()

	require.True(t, actualExp <= nowUnix+maxTTLSeconds)
	require.True(t, actualExp > nowUnix) // Should still be in the future
}

func TestTagsFilter_SubscribeValidation(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		return ConnectReply{
			Credentials: &Credentials{
				UserID: "user",
			},
		}, nil
	})

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options: SubscribeOptions{
					AllowTagsFilter: e.Channel == "allowed",
				},
			}, nil)
		})
	})

	transport := newTestTransport(func() {})
	client := newTestClientCustomTransport(t, context.Background(), node, transport, "user")
	connectClientV2(t, client)

	tests := []struct {
		name        string
		channel     string
		filter      *protocol.FilterNode
		expectError bool
	}{
		{
			name:    "no filter allowed channel",
			channel: "allowed",
			filter:  nil,
		},
		{
			name:    "valid filter allowed channel",
			channel: "allowed",
			filter: &protocol.FilterNode{
				Cmp: filter.CompareEQ,
				Key: "env",
				Val: "prod",
			},
		},
		{
			name:    "filter not allowed channel",
			channel: "not_allowed",
			filter: &protocol.FilterNode{
				Cmp: filter.CompareEQ,
				Key: "env",
				Val: "prod",
			},
			expectError: true, // Should return error for filters on not allowed channels
		},
		{
			name:    "complex valid filter",
			channel: "allowed",
			filter: &protocol.FilterNode{
				Op: filter.OpAnd,
				Nodes: []*protocol.FilterNode{
					{
						Cmp: filter.CompareEQ,
						Key: "env",
						Val: "prod",
					},
					{
						Cmp:  filter.CompareIn,
						Key:  "region",
						Vals: []string{"us", "eu"},
					},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create a fresh client for each test to avoid "already subscribed" errors
			tr := newTestTransport(func() {})
			testClient := newTestClientCustomTransport(t, context.Background(), node, tr, "user"+tt.name)
			connectClientV2(t, testClient)

			rwWrapper := testReplyWriterWrapper()
			err := testClient.handleSubscribe(&protocol.SubscribeRequest{
				Channel: tt.channel,
				Tf:      tt.filter,
			}, &protocol.Command{Id: 1}, time.Now(), rwWrapper.rw)

			if tt.expectError {
				// Error may be in the reply rather than as Go error
				if err == nil && len(rwWrapper.replies) > 0 {
					require.NotNil(t, rwWrapper.replies[0].Error, "Expected error in reply for invalid filter")
				} else {
					require.Error(t, err, "Expected Go error for invalid filter")
				}
			} else {
				require.NoError(t, err)
				if len(rwWrapper.replies) > 0 {
					require.Nil(t, rwWrapper.replies[0].Error)
				}
			}
		})
	}
}

func TestTagsFilter_EndToEndFiltering(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		return ConnectReply{
			Credentials: &Credentials{
				UserID: "user",
			},
		}, nil
	})

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options: SubscribeOptions{
					AllowTagsFilter: true,
				},
			}, nil)
		})
	})

	transport := newTestTransport(func() {})
	transport.sink = make(chan []byte, 100)
	ctx := context.Background()
	newCtx := SetCredentials(ctx, &Credentials{UserID: "user"})
	client, _ := newClient(t, newCtx, node, transport)

	connectClientV2(t, client)

	// Subscribe with a filter that should match only prod environment
	tf := &protocol.FilterNode{
		Cmp: filter.CompareEQ,
		Key: "env",
		Val: "prod",
	}

	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "test",
		Tf:      tf,
	}, &protocol.Command{Id: 1}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Contains(t, client.channels, "test")

	t.Log("Tag filtering subscription succeeded - testing message delivery")

	messageReceived := make(chan struct{})
	go func() {
		for data := range transport.sink {
			if strings.Contains(string(data), "test message") {
				return
			}
			if strings.Contains(string(data), "prod message") {
				close(messageReceived)
				return
			}
		}
	}()

	_, err = node.Publish("test", []byte(`{"text": "test message"}`), WithTags(map[string]string{"env": "test"}))
	require.NoError(t, err)

	_, err = node.Publish("test", []byte(`{"text": "prod message"}`), WithTags(map[string]string{"env": "prod"}))
	require.NoError(t, err)

	select {
	case <-time.After(time.Second):
		t.Log("No message received - tag filtering may be working")
	case <-messageReceived:
		t.Log("Message received - basic subscription working")
	}
}

func TestTagsFilter_RecoverCache(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		return ConnectReply{
			Credentials: &Credentials{
				UserID: "user",
			},
		}, nil
	})

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options: SubscribeOptions{
					AllowTagsFilter:   true,
					EnableRecovery:    true,
					RecoveryMode:      RecoveryModeCache,
					EnablePositioning: true,
				},
			}, nil)
		})
	})

	channel := "test"

	// Publish messages with different tags to history
	_, err := node.Publish(channel, []byte(`{"input": "msg1"}`), WithTags(map[string]string{"env": "prod"}), WithHistory(10, time.Minute))
	require.NoError(t, err)
	_, err = node.Publish(channel, []byte(`{"input": "msg2"}`), WithTags(map[string]string{"env": "staging"}), WithHistory(10, time.Minute))
	require.NoError(t, err)
	_, err = node.Publish(channel, []byte(`{"input": "msg3"}`), WithTags(map[string]string{"env": "prod"}), WithHistory(10, time.Minute))
	require.NoError(t, err)
	_, err = node.Publish(channel, []byte(`{"input": "msg4"}`), WithTags(map[string]string{"env": "staging"}), WithHistory(10, time.Minute))
	require.NoError(t, err)

	transport := newTestTransport(func() {})
	client := newTestClientCustomTransport(t, context.Background(), node, transport, "user")
	connectClientV2(t, client)

	// Subscribe with cache recovery and filter for env=prod only.
	tf := &protocol.FilterNode{
		Cmp: filter.CompareEQ,
		Key: "env",
		Val: "prod",
	}

	rwWrapper := testReplyWriterWrapper()
	err = client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: channel,
		Tf:      tf,
		Recover: true,
	}, &protocol.Command{Id: 1}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Contains(t, client.channels, channel)

	require.True(t, len(rwWrapper.replies) > 0, "Should have subscription reply")
	require.NotNil(t, rwWrapper.replies[0].Subscribe, "Should have subscribe result")

	subscribeResult := rwWrapper.replies[0].Subscribe
	require.True(t, subscribeResult.Recovered)
	recoveredPubs := subscribeResult.Publications
	require.Equal(t, 1, len(recoveredPubs), "Should recover exactly 1 prod message")
	require.NotNil(t, recoveredPubs[0].Tags, "Publication should have tags")
	require.Equal(t, "prod", recoveredPubs[0].Tags["env"], "Recovered publication should match filter (env=prod)")
	require.Equal(t, `{"input": "msg3"}`, string(recoveredPubs[0].Data), "Should recover the latest prod message (msg3)")
}

func TestTagsFilter_RecoverStream(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		return ConnectReply{
			Credentials: &Credentials{
				UserID: "user",
			},
		}, nil
	})

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options: SubscribeOptions{
					AllowTagsFilter:   true,
					EnableRecovery:    true,
					RecoveryMode:      RecoveryModeStream,
					EnablePositioning: true,
				},
			}, nil)
		})
	})

	channel := "test"

	// Publish multiple messages with different tags to build history
	_, err := node.Publish(channel, []byte(`{"input": "msg1"}`), WithTags(map[string]string{"env": "prod", "type": "log"}), WithHistory(10, time.Minute))
	require.NoError(t, err)
	_, err = node.Publish(channel, []byte(`{"input": "msg2"}`), WithTags(map[string]string{"env": "staging", "type": "log"}), WithHistory(10, time.Minute))
	require.NoError(t, err)
	_, err = node.Publish(channel, []byte(`{"input": "msg3"}`), WithTags(map[string]string{"env": "prod", "type": "error"}), WithHistory(10, time.Minute))
	require.NoError(t, err)
	_, err = node.Publish(channel, []byte(`{"input": "msg4"}`), WithTags(map[string]string{"env": "test", "type": "log"}), WithHistory(10, time.Minute))
	require.NoError(t, err)
	_, err = node.Publish(channel, []byte(`{"input": "msg5"}`), WithTags(map[string]string{"env": "prod", "type": "warn"}), WithHistory(10, time.Minute))
	require.NoError(t, err)

	transport := newTestTransport(func() {})
	client := newTestClientCustomTransport(t, context.Background(), node, transport, "user")
	connectClientV2(t, client)

	// Subscribe with stream recovery and filter for env=prod only
	tf := &protocol.FilterNode{
		Cmp: filter.CompareEQ,
		Key: "env",
		Val: "prod",
	}

	rwWrapper := testReplyWriterWrapper()
	err = client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: channel,
		Tf:      tf,
		Recover: true, // Request recovery from the beginning
	}, &protocol.Command{Id: 1}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Contains(t, client.channels, channel)

	require.True(t, len(rwWrapper.replies) > 0, "Should have subscription reply")
	require.NotNil(t, rwWrapper.replies[0].Subscribe, "Should have subscribe result")

	subscribeResult := rwWrapper.replies[0].Subscribe
	recoveredPubs := subscribeResult.Publications

	// Should recover exactly 3 prod messages (msg1, msg3, msg5), not all 5
	require.Equal(t, 3, len(recoveredPubs), "Should recover exactly 3 prod messages")

	expectedData := []string{`{"input": "msg1"}`, `{"input": "msg3"}`, `{"input": "msg5"}`}

	// Verify all recovered publications match the filter
	for i, pub := range recoveredPubs {
		require.NotNil(t, pub.Tags, "Publication %d should have tags", i)
		require.Equal(t, "prod", pub.Tags["env"], "Publication %d should match filter (env=prod)", i)
		t.Log(string(pub.Data))
		require.Equal(t, expectedData[i], string(pub.Data), "Recovered message should be in correct order")
	}
}

func TestClient_RecoverCache(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		return ConnectReply{
			Credentials: &Credentials{
				UserID: "user",
			},
		}, nil
	})

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options: SubscribeOptions{
					AllowTagsFilter:   true,
					EnableRecovery:    true,
					RecoveryMode:      RecoveryModeCache,
					EnablePositioning: true,
				},
			}, nil)
		})
	})

	channel := "test"

	// Publish messages with different tags to history
	_, err := node.Publish(channel, []byte(`{"input": "msg1"}`), WithHistory(10, time.Minute))
	require.NoError(t, err)
	_, err = node.Publish(channel, []byte(`{"input": "msg2"}`), WithHistory(10, time.Minute))
	require.NoError(t, err)

	transport := newTestTransport(func() {})
	client := newTestClientCustomTransport(t, context.Background(), node, transport, "user")
	connectClientV2(t, client)

	rwWrapper := testReplyWriterWrapper()
	err = client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: channel,
		Recover: true,
	}, &protocol.Command{Id: 1}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Contains(t, client.channels, channel)

	require.True(t, len(rwWrapper.replies) > 0, "Should have subscription reply")
	require.NotNil(t, rwWrapper.replies[0].Subscribe, "Should have subscribe result")

	subscribeResult := rwWrapper.replies[0].Subscribe
	require.True(t, subscribeResult.Recovered)
	recoveredPubs := subscribeResult.Publications
	require.Equal(t, 1, len(recoveredPubs), "Should recover exactly 1 prod message")
	require.Equal(t, `{"input": "msg2"}`, string(recoveredPubs[0].Data), "Should recover the latest message)")
}

// TestClientHandleInsufficientStateDisconnect verifies that when the channel is
// server-side, handleInsufficientState routes through the disconnect path
// (which closes the connection) rather than the async unsubscribe path.
func TestClientHandleInsufficientStateDisconnect(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	disconnected := make(chan Disconnect, 1)
	node.OnConnect(func(c *Client) {
		c.OnDisconnect(func(e DisconnectEvent) {
			disconnected <- e.Disconnect
		})
	})

	client := newTestConnectedClientV2(t, node, "u-disc")
	client.handleInsufficientState("test", 0, true)
	select {
	case d := <-disconnected:
		require.Equal(t, DisconnectInsufficientState.Code, d.Code)
	case <-time.After(2 * time.Second):
		t.Fatal("expected disconnect")
	}
}

// TestClientInsufficientStateTargetsItsSubscription verifies that an
// insufficient state found for one subscription does not unsubscribe a newer
// subscription to the same channel that replaced it before the async
// unsubscribe ran.
func TestClientInsufficientStateTargetsItsSubscription(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	transport := newTestTransport(func() {})
	ctx := SetCredentials(context.Background(), &Credentials{UserID: "42"})
	client, _ := newClient(t, ctx, node, transport)
	connectClientV2(t, client)

	subscribeClientV2(t, client, "test")
	client.mu.RLock()
	oldGen := client.channels["test"].subGen
	client.mu.RUnlock()

	client.Unsubscribe("test")
	require.Eventually(t, func() bool { return !client.IsSubscribed("test") }, 2*time.Second, 10*time.Millisecond)
	subscribeClientV2(t, client, "test")
	client.mu.RLock()
	newGen := client.channels["test"].subGen
	client.mu.RUnlock()
	require.NotEqual(t, oldGen, newGen)

	// The insufficient state was found for the old subscription: the new one stays.
	client.handleInsufficientState("test", oldGen, false)
	require.True(t, client.IsSubscribed("test"))

	// For the current subscription it unsubscribes.
	client.handleInsufficientState("test", newGen, false)
	require.False(t, client.IsSubscribed("test"))
}

// TestClientUnsubscribeOnClosedClient verifies that calling Unsubscribe on a
// closed client is a no-op rather than panicking or producing an error.
func TestClientUnsubscribeOnClosedClient(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client := newTestClient(t, node, "u-unsub-closed")
	connectClientV2(t, client)
	require.NoError(t, client.close(DisconnectForceNoReconnect))

	// Should not panic, should not produce log entries about errors.
	client.Unsubscribe("not-a-channel")
}

// TestClientDisconnectMultipleArgPanics verifies the panic-on-misuse contract.
func TestClientDisconnectMultipleArgPanics(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client := newTestClient(t, node, "u-panic")
	connectClientV2(t, client)
	require.PanicsWithValue(t, "Client.Disconnect called with more than 1 argument", func() {
		client.Disconnect(DisconnectShutdown, DisconnectForceNoReconnect)
	})
}

// TestClientUnsubscribeMultipleArgPanics verifies the panic-on-misuse contract.
func TestClientUnsubscribeMultipleArgPanics(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client := newTestClient(t, node, "u-panic-unsub")
	connectClientV2(t, client)
	require.PanicsWithValue(t, "Client.Unsubscribe called with more than 1 unsubscribe argument", func() {
		client.Unsubscribe("ch", unsubscribeServer, unsubscribeServer)
	})
}

// TestClientOnMapPublishOnMapRemoveOnUntrackSetters covers the simple setter wiring
// — they're trivial but exposed and uncovered.
func TestClientOnMapPublishOnMapRemoveOnUntrackSetters(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client := newTestClient(t, node, "u")

	client.OnMapPublish(func(MapPublishEvent, MapPublishCallback) {})
	require.NotNil(t, client.eventHub.mapPublishHandler)

	client.OnMapRemove(func(MapRemoveEvent, MapRemoveCallback) {})
	require.NotNil(t, client.eventHub.mapRemoveHandler)

	client.OnUntrack(func(UntrackEvent) {})
	require.NotNil(t, client.eventHub.untrackHandler)
}

// slowJoinPresence delays a presence add which may publish a join while
// passing removals (and leaves) through unmodified — used to
// deterministically expose join-vs-leave wire-order races.
type slowJoinPresence struct {
	*MemoryPresenceManager
	joinDelay time.Duration
}

func (p *slowJoinPresence) AddPresence(ctx context.Context, ch string, info *ClientInfo, opts AddPresenceOptions) (AddPresenceResult, error) {
	if opts.EmitJoin {
		time.Sleep(p.joinDelay)
	}
	return p.MemoryPresenceManager.AddPresence(ctx, ch, info, opts)
}

// TestSubscribe_JoinLeaveWireOrderOnQuickDisconnect asserts that an observer
// client sees join-then-leave (not the reverse) when a subscribing client
// disconnects immediately after a successful subscribe.
//
// Bug: the regular subscribe path fires publishJoinAndPresence in a goroutine
// (client.go around line 1933), while the synchronous unsubscribe-on-close
// path calls publishLeave directly. The two race in the broker. If
// PublishJoin is even slightly slow (network broker, busy host), the
// synchronous Leave reaches the wire ahead of Join — observers see
// [leave, join], which corrupts any member-state tracking that derives
// from join/leave events. The same architectural issue exists in
// setupMapPresenceAndJoin (used by map subscribe AND shared poll
// subscribe), so map subscribers are exposed to the same wire-order bug.
//
// The test uses a custom broker that delays PublishJoin by 30ms while
// leaving PublishLeave untouched — turning the race into a deterministic
// failure on master.
func TestSubscribe_JoinLeaveWireOrderOnQuickDisconnect(t *testing.T) {
	t.Parallel()

	node, err := New(Config{
		LogLevel:   LogLevelError,
		LogHandler: func(entry LogEntry) {},
	})
	require.NoError(t, err)

	memPresence, err := NewMemoryPresenceManager(node, MemoryPresenceManagerConfig{})
	require.NoError(t, err)
	node.SetPresenceManager(&slowJoinPresence{
		MemoryPresenceManager: memPresence,
		joinDelay:             30 * time.Millisecond,
	})
	require.NoError(t, node.Run())
	addCleanup(t, func() { _ = node.Shutdown(context.Background()) })

	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		return ConnectReply{}, nil
	})
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options: SubscribeOptions{
					EmitJoinLeave: true,
					PushJoinLeave: true,
				},
			}, nil)
		})
	})

	// Observer B — receives join/leave for A.
	ctxB, cancelB := context.WithCancel(context.Background())
	defer cancelB()
	transportB := newTestTransport(cancelB)
	transportB.setProtocolVersion(ProtocolVersion2)
	transportB.setProtocolType(ProtocolTypeProtobuf)
	sinkB := make(chan []byte, 64)
	transportB.sink = sinkB
	ctxBWithCreds := SetCredentials(ctxB, &Credentials{UserID: "observer"})
	clientB, err := newClient(t, ctxBWithCreds, node, transportB)
	require.NoError(t, err)
	connectClientV2(t, clientB)
	subscribeClientV2(t, clientB, "shared:channel")

	// Drain B's startup frames.
	drainDeadline := time.Now().Add(50 * time.Millisecond)
	for time.Now().Before(drainDeadline) {
		select {
		case <-sinkB:
		case <-time.After(10 * time.Millisecond):
		}
	}

	// Subscriber A — joins then disconnects immediately.
	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()
	transportA := newTestTransport(cancelA)
	transportA.setProtocolVersion(ProtocolVersion2)
	transportA.setProtocolType(ProtocolTypeProtobuf)
	ctxAWithCreds := SetCredentials(ctxA, &Credentials{UserID: "joiner"})
	clientA, err := newClient(t, ctxAWithCreds, node, transportA)
	require.NoError(t, err)
	connectClientV2(t, clientA)
	subscribeClientV2(t, clientA, "shared:channel")

	// Disconnect A immediately. The async publishJoin goroutine spawned in
	// subscribe is delayed by the slow broker, but the synchronous
	// publishLeave in close → unsubscribe runs at full speed — so on the
	// buggy code path Leave reaches B before Join.
	_ = clientA.close(DisconnectForceNoReconnect)

	// Collect frames from B until both Join and Leave for A have arrived.
	var sawJoinAt, sawLeaveAt int
	idx := 0
	deadline := time.After(2 * time.Second)
	for sawJoinAt == 0 || sawLeaveAt == 0 {
		select {
		case data := <-sinkB:
			reply := &protocol.Reply{}
			if err := reply.UnmarshalCF(data); err != nil {
				continue
			}
			if reply.Push == nil {
				continue
			}
			idx++
			if reply.Push.Join != nil && reply.Push.Join.Info != nil && reply.Push.Join.Info.User == "joiner" {
				if sawJoinAt == 0 {
					sawJoinAt = idx
				}
			}
			if reply.Push.Leave != nil && reply.Push.Leave.Info != nil && reply.Push.Leave.Info.User == "joiner" {
				if sawLeaveAt == 0 {
					sawLeaveAt = idx
				}
			}
		case <-deadline:
			t.Fatalf("timeout waiting for join/leave (sawJoinAt=%d sawLeaveAt=%d)", sawJoinAt, sawLeaveAt)
		}
	}

	require.Less(t, sawJoinAt, sawLeaveAt,
		"wire order violation: observer saw Leave (idx=%d) before Join (idx=%d) for the same client — "+
			"publishJoinAndPresence runs in a goroutine while publishLeave on disconnect "+
			"runs synchronously, so a slow PublishJoin lets Leave reach the wire first.",
		sawLeaveAt, sawJoinAt)
}

// TestSubscribe_ReplyPrecedesSelfJoinOnJoinerWire is a sanity check for the
// synchronous-publishJoin fix: the joining client's subscribe reply must
// reach the wire BEFORE the self-join push.
//
// With the fix, publishJoinAndPresence runs synchronously in the subscribe
// callback's goroutine AFTER subscribeCmd has enqueued the reply. The two
// enqueues hit the same per-client messageWriter FIFO queue in that order,
// so the writer goroutine drains them in that order. This test asserts
// that contract holds even when PublishJoin is slow (here: a 30ms delay
// in the broker, exercising the worst case where the sync call actually
// blocks the cb goroutine for a noticeable amount of time).
//
// A regression — for example reintroducing `go` on the publishJoin call,
// or moving the publishJoin call to BEFORE the reply is enqueued — would
// invert this on at least some runs.
func TestSubscribe_ReplyPrecedesSelfJoinOnJoinerWire(t *testing.T) {
	t.Parallel()

	node, err := New(Config{
		LogLevel:   LogLevelError,
		LogHandler: func(entry LogEntry) {},
	})
	require.NoError(t, err)

	memPresence, err := NewMemoryPresenceManager(node, MemoryPresenceManagerConfig{})
	require.NoError(t, err)
	node.SetPresenceManager(&slowJoinPresence{
		MemoryPresenceManager: memPresence,
		joinDelay:             30 * time.Millisecond,
	})
	require.NoError(t, node.Run())
	addCleanup(t, func() { _ = node.Shutdown(context.Background()) })

	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		return ConnectReply{}, nil
	})
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options: SubscribeOptions{
					EmitJoinLeave: true,
					PushJoinLeave: true, // The joiner itself also receives the join push.
				},
			}, nil)
		})
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transport := newTestTransport(cancel)
	transport.setProtocolVersion(ProtocolVersion2)
	transport.setProtocolType(ProtocolTypeProtobuf)
	sink := make(chan []byte, 64)
	transport.sink = sink
	ctxWithCreds := SetCredentials(ctx, &Credentials{UserID: "joiner"})
	client, err := newClient(t, ctxWithCreds, node, transport)
	require.NoError(t, err)
	connectClientV2(t, client)

	// Drain connect-time frames so the test only observes subscribe-related ones.
	drainDeadline := time.Now().Add(50 * time.Millisecond)
	for time.Now().Before(drainDeadline) {
		select {
		case <-sink:
		case <-time.After(10 * time.Millisecond):
		}
	}

	subCmdID := uint32(42)
	rwWrapper := testReplyWriterWrapper()
	err = client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "ch",
	}, &protocol.Command{Id: subCmdID}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)

	// Read frames from the joiner's wire until both the subscribe reply
	// (matching cmd.Id) and the self-join push have been observed.
	var sawReplyAt, sawSelfJoinAt int
	idx := 0
	deadline := time.After(2 * time.Second)
	for sawReplyAt == 0 || sawSelfJoinAt == 0 {
		select {
		case data := <-sink:
			reply := &protocol.Reply{}
			if err := reply.UnmarshalCF(data); err != nil {
				continue
			}
			idx++
			// Subscribe command reply: Id matches the command's Id and is
			// not a Push frame. (The subscribe success reply has no Error
			// and carries the subscribe result.)
			if reply.Push == nil && reply.Id == subCmdID && sawReplyAt == 0 {
				sawReplyAt = idx
			}
			if reply.Push != nil && reply.Push.Join != nil &&
				reply.Push.Join.Info != nil &&
				reply.Push.Join.Info.User == "joiner" &&
				sawSelfJoinAt == 0 {
				sawSelfJoinAt = idx
			}
		case <-deadline:
			t.Fatalf("timeout waiting for reply/self-join (sawReplyAt=%d sawSelfJoinAt=%d)", sawReplyAt, sawSelfJoinAt)
		}
	}

	require.Less(t, sawReplyAt, sawSelfJoinAt,
		"wire order violation: joiner saw self-Join push (idx=%d) before its own subscribe reply (idx=%d). "+
			"The synchronous publishJoinAndPresence must run AFTER subscribeCmd has enqueued the reply, "+
			"so FIFO ordering of the messageWriter queue keeps reply-then-join on the wire.",
		sawSelfJoinAt, sawReplyAt)
}

// publishUntil publishes into ch with history every millisecond until stop is closed.
func publishUntil(node *Node, ch string, stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		default:
		}
		_, _ = node.Publish(ch, []byte(`{}`), WithHistory(10, time.Minute))
		time.Sleep(time.Millisecond)
	}
}

// A connect whose reply lists two recoverable channels of one hub shard while the first one
// receives publications. The first subscription locked its recovery buffer, a publication
// blocked on that buffer with the shard's read lock held, and the second subscription waited
// for the shard's write lock for ever (the test hook delays it by a second).
func TestClientConnectRecoverySubscriptionsSameHubShard(t *testing.T) {
	setIsInTest(t)

	ch1, ch2 := testChannelConnectRecoverySameShard1, testChannelConnectRecoverySameShard2
	require.Equal(t, index(ch1, numHubShards), index(ch2, numHubShards))

	node := defaultNodeNoHandlers()
	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		return ConnectReply{Subscriptions: map[string]SubscribeOptions{
			ch1: {EnableRecovery: true},
			ch2: {EnableRecovery: true},
		}}, nil
	})
	// Background goroutines are waited for on success: they must not outlive the
	// test (they read isInTest). After a deadlock they can't be.
	stop := make(chan struct{})
	stopOnce := sync.OnceFunc(func() { close(stop) })
	defer stopOnce()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		publishUntil(node, ch1, stop)
	}()

	client := newTestClient(t, node, "42")
	done := make(chan error, 1)
	go func() {
		done <- client.connectCmd(&protocol.ConnectRequest{}, &protocol.Command{}, time.Now(), testReplyWriterWrapper().rw)
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		// No node.Shutdown here: it does not return after the deadlock.
		require.Fail(t, "connect deadlocked")
	}
	stopOnce()
	wg.Wait()
	require.NoError(t, node.Shutdown(context.Background()))
}

// Client.Subscribe with recovery and join/leave while its channel receives publications and
// another channel of the same hub shard is subscribed and unsubscribed. The join was published
// with the recovery buffer locked (the test hook holds it there for a second): its read lock of
// the shard queued behind a writer, which queued behind a publication blocked on that buffer.
func TestClientSubscribeJoinRecoverySameHubShard(t *testing.T) {
	setIsInTest(t)

	ch := testChannelSubscribeJoinRecovery
	var other string
	for i := 0; ; i++ {
		if other = fmt.Sprintf("%s-%d", ch, i); index(other, numHubShards) == index(ch, numHubShards) {
			break
		}
	}

	node := defaultNodeNoHandlers()
	// Background goroutines are waited for on success: they must not outlive the
	// test (they read isInTest). After a deadlock they can't be.
	stop := make(chan struct{})
	stopOnce := sync.OnceFunc(func() { close(stop) })
	defer stopOnce()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		publishUntil(node, ch, stop)
	}()

	churn := newTestClient(t, node, "churn")
	connectClientV2(t, churn)
	go func() { // writers of the shard
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = churn.Subscribe(other)
			churn.Unsubscribe(other)
		}
	}()

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)
	done := make(chan error, 1)
	go func() {
		done <- client.Subscribe(ch, WithRecovery(true), WithEmitJoinLeave(true))
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		require.Fail(t, "subscribe deadlocked")
	}
	stopOnce()
	wg.Wait()
	require.NoError(t, node.Shutdown(context.Background()))
}

// recoveryOrderingPayload is the data of the publication with the given offset. It
// changes with the offset, so every fossil delta has something to patch.
func recoveryOrderingPayload(offset uint64) []byte {
	return []byte(fmt.Sprintf(`{"offset":%d,"pad":"%s"}`, offset, strings.Repeat("x", int(offset%7))))
}

// recoveryOrderingFrames decodes everything the transport received and returns the
// publications of ch in wire order: those of the subscribe result first, then those
// pushed after it. It fails the test if a publication of ch is pushed before the
// subscribe result, or if the client is unsubscribed or disconnected.
func recoveryOrderingFrames(t *testing.T, protoType ProtocolType, frames [][]byte, ch string, cmdID uint32) (*protocol.SubscribeResult, []*protocol.Publication) {
	var res *protocol.SubscribeResult
	var pubs []*protocol.Publication
	var replies []*protocol.Reply
	for _, frame := range frames {
		if protoType == ProtocolTypeProtobuf {
			// One reply per frame, without a length prefix.
			reply := &protocol.Reply{}
			require.NoError(t, reply.UnmarshalCF(frame))
			replies = append(replies, reply)
			continue
		}
		decoder := newReplyDecoder(protoType.toProto(), frame)
		for {
			reply, err := decoder.Decode()
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
			replies = append(replies, reply)
		}
	}
	for _, reply := range replies {
		var subRes *protocol.SubscribeResult
		switch {
		case cmdID > 0 && reply.Id == cmdID && reply.Subscribe != nil:
			subRes = reply.Subscribe
		case reply.Connect != nil && reply.Connect.Subs[ch] != nil:
			subRes = reply.Connect.Subs[ch]
		case reply.Push != nil && reply.Push.Channel == ch && reply.Push.Subscribe != nil:
			subRes = &protocol.SubscribeResult{
				Recoverable: reply.Push.Subscribe.Recoverable,
				Epoch:       reply.Push.Subscribe.Epoch,
				Offset:      reply.Push.Subscribe.Offset,
				Positioned:  reply.Push.Subscribe.Positioned,
			}
		case reply.Push != nil && reply.Push.Channel == ch && reply.Push.Pub != nil:
			require.NotNil(t, res, "publication %d pushed before the subscribe result", reply.Push.Pub.Offset)
			pubs = append(pubs, reply.Push.Pub)
		case reply.Push != nil && reply.Push.Channel == ch && reply.Push.Unsubscribe != nil:
			require.Fail(t, "client unsubscribed", "code %d", reply.Push.Unsubscribe.Code)
		case reply.Push != nil && reply.Push.Disconnect != nil:
			require.Fail(t, "client disconnected", "code %d", reply.Push.Disconnect.Code)
		}
		if subRes != nil {
			require.Nil(t, res, "second subscribe result")
			res = subRes
			pubs = append(pubs, subRes.Publications...)
		}
	}
	return res, pubs
}

// recoveryOrderingCase is a recovering subscription in TestClientRecoveryOrderingUnderPublications.
type recoveryOrderingCase struct {
	name string
	// mode is how the client subscribes: "client_side", "connect", "server_subscribe"
	// (Client.Subscribe) or "map" (a map subscription going LIVE with recovery).
	mode      string
	protoType ProtocolType
	delta     bool
	// batch enables channel batching, so live publications go through the
	// per-channel writer.
	batch bool
	// serverFilter sets a server tags filter which excludes every third publication.
	serverFilter bool
	// cache uses RecoveryModeCache: only the latest publication is recovered.
	cache bool
	// positioned subscribes with positioning and without recovery.
	positioned bool
}

func recoveryOrderingCases() []recoveryOrderingCase {
	var cases []recoveryOrderingCase
	for _, mode := range []string{"client_side", "connect", "server_subscribe", "map"} {
		for _, protoType := range []ProtocolType{ProtocolTypeJSON, ProtocolTypeProtobuf} {
			for _, delta := range []bool{false, true} {
				if delta && (mode == "server_subscribe" || mode == "map") {
					// Client.Subscribe doesn't negotiate delta; map deltas are per key.
					continue
				}
				cases = append(cases, recoveryOrderingCase{
					name:      fmt.Sprintf("%s_%s_delta_%v", mode, protoType, delta),
					mode:      mode,
					protoType: protoType,
					delta:     delta,
				})
			}
		}
	}
	return append(cases,
		recoveryOrderingCase{name: "client_side_batch", mode: "client_side", protoType: ProtocolTypeJSON, batch: true},
		recoveryOrderingCase{name: "client_side_batch_delta", mode: "client_side", protoType: ProtocolTypeProtobuf, batch: true, delta: true},
		recoveryOrderingCase{name: "connect_batch", mode: "connect", protoType: ProtocolTypeJSON, batch: true},
		recoveryOrderingCase{name: "client_side_server_filter", mode: "client_side", protoType: ProtocolTypeJSON, serverFilter: true},
		recoveryOrderingCase{name: "connect_server_filter", mode: "connect", protoType: ProtocolTypeProtobuf, serverFilter: true},
		recoveryOrderingCase{name: "client_side_cache", mode: "client_side", protoType: ProtocolTypeJSON, cache: true},
		recoveryOrderingCase{name: "client_side_cache_delta", mode: "client_side", protoType: ProtocolTypeJSON, cache: true, delta: true},
		recoveryOrderingCase{name: "connect_cache", mode: "connect", protoType: ProtocolTypeProtobuf, cache: true},
		recoveryOrderingCase{name: "client_side_positioned", mode: "client_side", protoType: ProtocolTypeJSON, positioned: true},
		recoveryOrderingCase{name: "client_side_positioned_delta", mode: "client_side", protoType: ProtocolTypeJSON, positioned: true, delta: true},
		recoveryOrderingCase{name: "connect_positioned", mode: "connect", protoType: ProtocolTypeProtobuf, positioned: true},
		recoveryOrderingCase{name: "server_subscribe_positioned", mode: "server_subscribe", protoType: ProtocolTypeJSON, positioned: true},
	)
}

// recoveryOrderingPassesFilter reports whether the publication with the given
// offset passes the server tags filter of the serverFilter cases.
func recoveryOrderingPassesFilter(offset uint64) bool {
	return offset%3 != 0
}

// A recovering subscription while its channel receives publications at a high rate:
// before its sync point (they go to the subscribe result), between the sync point and
// StopBuffering (the test hook publishes a burst there and keeps the subscription
// there for 100ms) and after it. The client must
// get the subscribe result first, then every publication since its position exactly
// once and in offset order, and, with fossil delta, patches that apply to the data it
// has.
func TestClientRecoveryOrderingUnderPublications(t *testing.T) {
	setIsInTest(t)

	for _, tc := range recoveryOrderingCases() {
		t.Run(tc.name, func(t *testing.T) {
			testRecoveryOrdering(t, tc)
		})
	}
}

func testRecoveryOrdering(t *testing.T, tc recoveryOrderingCase) {
	const numPrePublished = 10
	const recoverFrom = 3

	ch := testChannelRecoveryOrderingPrefix + "_" + tc.name
	opts := SubscribeOptions{EnableRecovery: true}
	if tc.positioned {
		opts = SubscribeOptions{EnablePositioning: true}
	}
	if tc.delta {
		opts.AllowedDeltaTypes = []DeltaType{DeltaTypeFossil}
	}
	if tc.cache {
		opts.RecoveryMode = RecoveryModeCache
	}
	if tc.serverFilter {
		opts.ServerTagsFilter = &FilterNode{Key: "n", Cmp: "eq", Val: "pass"}
	}
	if tc.mode == "map" {
		opts = SubscribeOptions{Type: SubscriptionTypeMap}
	}
	deltaType := ""
	if tc.delta {
		deltaType = string(DeltaTypeFossil)
	}

	config := Config{
		LogLevel:   LogLevelTrace,
		LogHandler: func(entry LogEntry) {},
		Map: MapConfig{
			GetMapChannelOptions: func(channel string) MapChannelOptions {
				return MapChannelOptions{Mode: MapModeRecoverable, KeyTTL: time.Minute, MinPageSize: 1}
			},
		},
	}
	if tc.batch {
		config.GetChannelBatchConfig = func(channel string) ChannelBatchConfig {
			return ChannelBatchConfig{MaxSize: 16, MaxDelay: time.Millisecond}
		}
	}
	node, err := New(config)
	require.NoError(t, err)
	// Once armed, the stream read of the subscribe is surrounded by publications:
	// one before it (in the history read and in the buffer, so it must come once)
	// and one after it (only in the buffer).
	var publish func() (StreamPosition, error)
	var epoch string
	var injectArmed atomic.Bool
	var injected atomic.Int32
	aroundRead := func(channel string, read func()) {
		if channel != ch || !injectArmed.CompareAndSwap(true, false) {
			read()
			return
		}
		if _, err := publish(); err != nil {
			t.Error(err)
		}
		read()
		if _, err := publish(); err != nil {
			t.Error(err)
		}
		// A late PUB/SUB delivery of a publication the client already has: before
		// the sync point it must not get into the result.
		late := &Publication{Offset: recoverFrom, Key: "k0", Data: []byte(`{"late":"before_sync_point"}`),
			Tags: map[string]string{"n": "pass"}}
		if err := node.hub.broadcastPublication(ch, StreamPosition{Offset: recoverFrom, Epoch: epoch}, late, nil, nil, ChannelBatchConfig{}); err != nil {
			t.Error(err)
		}
		injected.Add(1)
	}
	memBroker, err := NewMemoryBroker(node, MemoryBrokerConfig{})
	require.NoError(t, err)
	historyBroker := &faultyHistoryBroker{MemoryBroker: memBroker}
	historyBroker.history = func(channel string, opts HistoryOptions) (pubs []*Publication, sp StreamPosition, err error) {
		aroundRead(channel, func() { pubs, sp, err = memBroker.History(context.Background(), channel, opts) })
		return pubs, sp, err
	}
	node.SetBroker(historyBroker)
	if tc.mode == "map" {
		mapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
		require.NoError(t, err)
		node.SetMapBroker(&streamReadMapBroker{MemoryMapBroker: mapBroker, aroundRead: aroundRead})
	}
	require.NoError(t, node.Run())
	defer func() { _ = node.Shutdown(context.Background()) }()

	// Publications are serialized, so the offset of the next one is known in
	// advance and goes into its data.
	var lastOffset atomic.Uint64
	var publishMu sync.Mutex
	publish = func() (StreamPosition, error) {
		publishMu.Lock()
		defer publishMu.Unlock()
		offset := lastOffset.Load() + 1
		var sp StreamPosition
		if tc.mode == "map" {
			res, err := node.MapPublish(context.Background(), ch, "k"+strconv.Itoa(int(offset%10)),
				MapPublishOptions{Data: recoveryOrderingPayload(offset)})
			if err != nil {
				return sp, err
			}
			sp = res.Position
		} else {
			tag := "fail"
			if recoveryOrderingPassesFilter(offset) {
				tag = "pass"
			}
			res, err := node.Publish(ch, recoveryOrderingPayload(offset),
				WithHistory(100000, time.Minute), WithDelta(true), WithTags(map[string]string{"n": tag}))
			if err != nil {
				return sp, err
			}
			sp = res.StreamPosition
		}
		if sp.Offset != offset {
			return sp, fmt.Errorf("unexpected offset %d, want %d", sp.Offset, offset)
		}
		lastOffset.Store(sp.Offset)
		return sp, nil
	}
	for i := 0; i < numPrePublished; i++ {
		sp, err := publish()
		require.NoError(t, err)
		epoch = sp.Epoch
	}

	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		reply := ConnectReply{Credentials: &Credentials{UserID: "42"}}
		if tc.mode == "connect" {
			reply.Subscriptions = map[string]SubscribeOptions{ch: opts}
		}
		return reply, nil
	})
	node.OnConnect(func(c *Client) {
		c.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: opts}, nil)
		})
	})

	transport := newTestTransport(func() {})
	transport.setProtocolType(tc.protoType)
	transport.setProtocolVersion(ProtocolVersion2)
	sink := make(chan []byte, 1024)
	transport.sink = sink
	var framesMu sync.Mutex
	var frames [][]byte
	go func() {
		for frame := range sink {
			framesMu.Lock()
			frames = append(frames, frame)
			framesMu.Unlock()
		}
	}()
	client := newTestClientCustomTransport(t, context.Background(), node, transport, "42")

	// At the sync point a burst of publications is queued for sure, whatever the
	// publisher below manages meanwhile.
	const numAtSyncPoint = 20
	setTestAtSyncPoint(t, func(channel string) {
		if channel != ch {
			return
		}
		for i := 0; i < numAtSyncPoint; i++ {
			if _, err := publish(); err != nil {
				t.Error(err)
				return
			}
		}
		// A late PUB/SUB delivery of a publication from history: the client must
		// not get it, since it is at or below its position.
		late := &Publication{Offset: numPrePublished, Key: "k0", Data: []byte(`{"late":"duplicate"}`),
			Tags: map[string]string{"n": "pass"}}
		if err := node.hub.broadcastPublication(ch, StreamPosition{Offset: numPrePublished, Epoch: epoch}, late, nil, nil, ChannelBatchConfig{}); err != nil {
			t.Error(err)
		}
	})

	stop := make(chan struct{})
	published := make(chan struct{})
	go func() {
		defer close(published)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := publish(); err != nil {
				t.Error(err)
				return
			}
			time.Sleep(50 * time.Microsecond)
		}
	}()

	subReq := &protocol.SubscribeRequest{Recover: true, Offset: recoverFrom, Epoch: epoch, Delta: deltaType}
	if tc.positioned {
		subReq = &protocol.SubscribeRequest{Delta: deltaType}
	}
	var cmdID uint32
	if tc.mode != "connect" {
		connectClientV2(t, client)
	}
	injectArmed.Store(true)
	switch tc.mode {
	case "client_side":
		cmdID = 2
		subReq.Channel = ch
		require.NoError(t, client.handleSubscribe(subReq, &protocol.Command{Id: cmdID}, time.Now(), testReplyWriterWrapper().rw))
	case "map":
		cmdID = 2
		require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{
			Channel: ch, Type: int32(SubscriptionTypeMap), Phase: MapPhaseLive,
			Recover: true, Offset: recoverFrom, Epoch: epoch,
		}, &protocol.Command{Id: cmdID}, time.Now(), testReplyWriterWrapper().rw))
	case "connect":
		require.NoError(t, client.connectCmd(&protocol.ConnectRequest{
			Subs: map[string]*protocol.SubscribeRequest{ch: subReq},
		}, &protocol.Command{Id: 1}, time.Now(), testReplyWriterWrapper().rw))
	case "server_subscribe":
		if tc.positioned {
			require.NoError(t, client.Subscribe(ch, WithPositioning(true)))
		} else {
			require.NoError(t, client.Subscribe(ch, WithRecovery(true),
				WithRecoverSince(&StreamPosition{Offset: recoverFrom, Epoch: epoch})))
		}
	}
	require.Equal(t, int32(1), injected.Load(), "publications around the stream read")

	// Keep publishing after the subscription is in place.
	time.Sleep(100 * time.Millisecond)
	close(stop)
	<-published
	last := lastOffset.Load()
	require.GreaterOrEqual(t, last, uint64(numPrePublished+numAtSyncPoint))
	lastDelivered := last
	for tc.serverFilter && !recoveryOrderingPassesFilter(lastDelivered) {
		lastDelivered--
	}

	var res *protocol.SubscribeResult
	var pubs []*protocol.Publication
	require.Eventually(t, func() bool {
		framesMu.Lock()
		snapshot := slices.Clone(frames)
		framesMu.Unlock()
		res, pubs = recoveryOrderingFrames(t, tc.protoType, snapshot, ch, cmdID)
		return len(pubs) > 0 && pubs[len(pubs)-1].Offset >= lastDelivered
	}, 5*time.Second, 10*time.Millisecond)

	require.NotNil(t, res)
	first := uint64(recoverFrom + 1)
	switch {
	case tc.positioned:
		// No recovery: the result has the position at the sync point, including
		// the publications buffered till then, and the following ones come after.
		require.True(t, res.Positioned)
		require.Empty(t, res.Publications)
		require.Greater(t, res.Offset, uint64(numPrePublished))
		first = res.Offset + 1
	case tc.mode == "server_subscribe":
		// The subscribe push has no Recovered field: the recovered
		// publications follow it as separate pushes.
		require.Equal(t, uint64(recoverFrom), res.Offset)
	default:
		require.True(t, res.Recovered)
	}

	var want []uint64
	if tc.cache {
		// Recovery starts from the latest publication, the ones before it are
		// skipped. Without delta the result only has the latest one of those
		// buffered before the sync point too.
		if !tc.delta {
			require.LessOrEqual(t, len(res.Publications), 1)
		}
		first = pubs[0].Offset
		require.Greater(t, first, uint64(recoverFrom))
	}
	for offset := first; offset <= last; offset++ {
		if !tc.serverFilter || recoveryOrderingPassesFilter(offset) {
			want = append(want, offset)
		}
	}
	got := make([]uint64, 0, len(pubs))
	for _, pub := range pubs {
		got = append(got, pub.Offset)
	}
	require.Equal(t, want, got)

	var data []byte
	for _, pub := range pubs {
		pubData := pub.Data
		if tc.delta && tc.protoType == ProtocolTypeJSON {
			var s string
			require.NoError(t, json.Unmarshal(pubData, &s))
			pubData = []byte(s)
		}
		if pub.Delta {
			require.True(t, tc.delta)
			require.NotNil(t, data, "delta without a base at offset %d", pub.Offset)
			var err error
			pubData, err = fdelta.Apply(data, pubData)
			require.NoError(t, err, "offset %d", pub.Offset)
		}
		require.Equal(t, string(recoveryOrderingPayload(pub.Offset)), string(pubData), "offset %d", pub.Offset)
		data = pubData
	}
}

// Publications which come while a client subscribes with recovery are kept: until the
// sync point to merge them into the result, after it to write them after the result.
// If they don't fit into ClientQueueMaxSize, they are dropped, and the client is made
// to resubscribe with insufficient state instead of missing them silently: before the
// sync point the subscribe fails, after it the client is resubscribed (a server-side
// subscription is disconnected).
func TestClientRecoveryQueueOverflowInsufficientState(t *testing.T) {
	setIsInTest(t)

	for _, when := range []string{"before_sync_point", "after_sync_point"} {
		for _, mode := range []string{"client_side", "connect", "server_subscribe", "map"} {
			t.Run(when+"_"+mode, func(t *testing.T) {
				testRecoveryOverflow(t, mode, when)
			})
		}
	}
}

func testRecoveryOverflow(t *testing.T, mode string, when string) {
	ch := testChannelRecoveryOrderingPrefix + "_overflow_" + when + "_" + mode
	node, err := New(Config{
		LogLevel:           LogLevelTrace,
		LogHandler:         func(entry LogEntry) {},
		ClientQueueMaxSize: 1000,
		Map: MapConfig{
			GetMapChannelOptions: func(channel string) MapChannelOptions {
				return MapChannelOptions{Mode: MapModeRecoverable, KeyTTL: time.Minute, MinPageSize: 1}
			},
		},
	})
	require.NoError(t, err)

	data := []byte(`{"data":"` + strings.Repeat("x", 200) + `"}`)
	publish := func() (StreamPosition, error) {
		if mode == "map" {
			res, err := node.MapPublish(context.Background(), ch, "key", MapPublishOptions{Data: data})
			return res.Position, err
		}
		res, err := node.Publish(ch, data, WithHistory(1000, time.Minute))
		return res.StreamPosition, err
	}
	// Far more than 1000 bytes, and nothing after it: no later publication reveals
	// the gap, only the overflow can.
	burst := func() {
		for i := 0; i < 10; i++ {
			if _, err := publish(); err != nil {
				t.Error(err)
			}
		}
	}
	var armed atomic.Bool
	aroundRead := func(channel string, read func()) {
		read()
		if channel == ch && when == "before_sync_point" && armed.CompareAndSwap(true, false) {
			burst()
		}
	}
	memBroker, err := NewMemoryBroker(node, MemoryBrokerConfig{})
	require.NoError(t, err)
	broker := &faultyHistoryBroker{MemoryBroker: memBroker}
	broker.history = func(channel string, opts HistoryOptions) (pubs []*Publication, sp StreamPosition, err error) {
		aroundRead(channel, func() { pubs, sp, err = memBroker.History(context.Background(), channel, opts) })
		return pubs, sp, err
	}
	node.SetBroker(broker)
	mapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	node.SetMapBroker(&streamReadMapBroker{MemoryMapBroker: mapBroker, aroundRead: aroundRead})
	if when == "after_sync_point" {
		setTestAtSyncPoint(t, func(channel string) {
			if channel == ch {
				burst()
			}
		})
	}

	opts := SubscribeOptions{EnableRecovery: true}
	if mode == "map" {
		opts = SubscribeOptions{Type: SubscriptionTypeMap}
	}
	unsubscribed := make(chan uint32, 1)
	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		reply := ConnectReply{Credentials: &Credentials{UserID: "42"}}
		if mode == "connect" {
			reply.Subscriptions = map[string]SubscribeOptions{ch: opts}
		}
		return reply, nil
	})
	node.OnConnect(func(c *Client) {
		c.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: opts}, nil)
		})
		c.OnUnsubscribe(func(e UnsubscribeEvent) {
			select {
			case unsubscribed <- e.Code:
			default:
			}
		})
	})
	require.NoError(t, node.Run())
	defer func() { _ = node.Shutdown(context.Background()) }()

	sp, err := publish()
	require.NoError(t, err)

	transport := newTestTransport(func() {})
	client := newTestClientCustomTransport(t, context.Background(), node, transport, "42")
	if mode != "connect" {
		connectClientV2(t, client)
	}
	armed.Store(true)
	var subscribeErr error
	switch mode {
	case "client_side", "map":
		req := &protocol.SubscribeRequest{Channel: ch, Recover: true, Offset: sp.Offset, Epoch: sp.Epoch}
		if mode == "map" {
			req.Type = int32(SubscriptionTypeMap)
			req.Phase = MapPhaseLive
		}
		rw := testReplyWriterWrapper()
		require.NoError(t, client.handleSubscribe(req, &protocol.Command{Id: 2}, time.Now(), rw.rw))
		if when == "after_sync_point" {
			require.Len(t, rw.replies, 1)
			require.Nil(t, rw.replies[0].Error)
		}
	case "connect":
		subscribeErr = client.connectCmd(&protocol.ConnectRequest{
			Subs: map[string]*protocol.SubscribeRequest{ch: {Recover: true, Offset: sp.Offset, Epoch: sp.Epoch}},
		}, &protocol.Command{Id: 1}, time.Now(), testReplyWriterWrapper().rw)
		client.triggerConnect()
	case "server_subscribe":
		subscribeErr = client.Subscribe(ch, WithRecovery(true), WithRecoverSince(&sp))
	}

	switch {
	case when == "before_sync_point" && (mode == "connect" || mode == "server_subscribe"):
		// The subscribe fails with insufficient state, the caller gets it.
		var disconnect *Disconnect
		require.ErrorAs(t, subscribeErr, &disconnect)
		require.Equal(t, DisconnectInsufficientState.Code, disconnect.Code)
	case when == "before_sync_point", mode == "connect" || mode == "server_subscribe":
		require.NoError(t, subscribeErr)
		select {
		case <-transport.closeCh:
			require.Equal(t, DisconnectInsufficientState.Code, transport.disconnect.Code)
		case <-time.After(5 * time.Second):
			require.Fail(t, "client not disconnected after the overflow")
		}
	default:
		select {
		case code := <-unsubscribed:
			require.Equal(t, UnsubscribeCodeInsufficient, code)
		case <-time.After(5 * time.Second):
			require.Fail(t, "client not resubscribed after the overflow")
		}
		require.False(t, transport.closed)
	}
}

// ClientQueueMaxSize limits what a client holds, not what each of its subscriptions
// does: publications queued for two connect-time subscriptions, which each fit into
// the limit, overflow it together.
func TestClientRecoveryQueueLimitSharedBySubscriptions(t *testing.T) {
	setIsInTest(t)
	for _, together := range []bool{false, true} {
		t.Run(fmt.Sprintf("together_%v", together), func(t *testing.T) {
			testRecoveryQueueLimitShared(t, together)
		})
	}
}

func testRecoveryQueueLimitShared(t *testing.T, together bool) {
	prefix := testChannelRecoveryOrderingPrefix + "_shared_limit_" + strconv.FormatBool(together)
	channels := []string{prefix + "_a"}
	if together {
		channels = append(channels, prefix+"_b")
	}
	node, err := New(Config{
		LogLevel:           LogLevelTrace,
		LogHandler:         func(entry LogEntry) {},
		ClientQueueMaxSize: 2000,
	})
	require.NoError(t, err)

	// About 1300 bytes a publication, one queued for each channel: one fits into the
	// limit of the buffers, two don't. The write queue has its own limit, so one
	// written after the connect reply (about 400 bytes) must fit into it too, even
	// if the reply isn't written to the connection yet.
	data := []byte(`{"data":"` + strings.Repeat("x", 1200) + `"}`)
	setTestAtSyncPoint(t, func(channel string) {
		if !strings.HasPrefix(channel, prefix) {
			return
		}
		if _, err := node.Publish(channel, data, WithHistory(1000, time.Minute)); err != nil {
			t.Error(err)
		}
	})

	subs := make(map[string]SubscribeOptions, len(channels))
	for _, ch := range channels {
		subs[ch] = SubscribeOptions{EnableRecovery: true}
	}
	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		return ConnectReply{Credentials: &Credentials{UserID: "42"}, Subscriptions: subs}, nil
	})
	node.OnConnect(func(c *Client) {})
	require.NoError(t, node.Run())
	defer func() { _ = node.Shutdown(context.Background()) }()

	reqSubs := make(map[string]*protocol.SubscribeRequest, len(channels))
	for _, ch := range channels {
		res, err := node.Publish(ch, data, WithHistory(1000, time.Minute))
		require.NoError(t, err)
		reqSubs[ch] = &protocol.SubscribeRequest{Recover: true, Offset: res.Offset, Epoch: res.Epoch}
	}

	transport := newTestTransport(func() {})
	client := newTestClientCustomTransport(t, context.Background(), node, transport, "42")
	require.NoError(t, client.connectCmd(&protocol.ConnectRequest{Subs: reqSubs}, &protocol.Command{Id: 1}, time.Now(), testReplyWriterWrapper().rw))
	client.triggerConnect()

	if !together {
		select {
		case <-transport.closeCh:
			require.Fail(t, "client disconnected", "code %d", transport.disconnect.Code)
		case <-time.After(500 * time.Millisecond):
		}
		return
	}
	select {
	case <-transport.closeCh:
		require.Equal(t, DisconnectInsufficientState.Code, transport.disconnect.Code)
	case <-time.After(5 * time.Second):
		require.Fail(t, "client not disconnected after the overflow")
	}
}

// streamReadMapBroker runs aroundRead around each stream read of a map channel.
type streamReadMapBroker struct {
	*MemoryMapBroker
	aroundRead func(channel string, read func())
}

func (b *streamReadMapBroker) ReadStream(ctx context.Context, ch string, opts MapReadStreamOptions) (res MapStreamResult, err error) {
	b.aroundRead(ch, func() { res, err = b.MemoryMapBroker.ReadStream(ctx, ch, opts) })
	return res, err
}

// faultyHistoryBroker lets a test change what History returns, and make Subscribe fail.
type faultyHistoryBroker struct {
	*MemoryBroker
	history       func(ch string, opts HistoryOptions) ([]*Publication, StreamPosition, error)
	failSubscribe atomic.Bool
	onSubscribe   func()
}

func (b *faultyHistoryBroker) Subscribe(channels ...string) error {
	if b.onSubscribe != nil {
		b.onSubscribe()
	}
	if b.failSubscribe.Load() {
		return errors.New("subscribe failure")
	}
	return b.MemoryBroker.Subscribe(channels...)
}

func (b *faultyHistoryBroker) History(ctx context.Context, ch string, opts HistoryOptions) ([]*Publication, StreamPosition, error) {
	if b.history != nil {
		return b.history(ch, opts)
	}
	return b.MemoryBroker.History(ctx, ch, opts)
}

type failingPresenceManager struct {
	*MemoryPresenceManager
	fail atomic.Bool
}

func (m *failingPresenceManager) AddPresence(ctx context.Context, ch string, info *ClientInfo, opts AddPresenceOptions) (AddPresenceResult, error) {
	if m.fail.Load() {
		return AddPresenceResult{}, errors.New("presence failure")
	}
	return m.MemoryPresenceManager.AddPresence(ctx, ch, info, opts)
}

type failingSubscribeMapBroker struct {
	*MemoryMapBroker
	fail atomic.Bool
}

func (b *failingSubscribeMapBroker) Subscribe(channels ...string) error {
	if b.fail.Load() {
		return errors.New("subscribe failure")
	}
	return b.MemoryMapBroker.Subscribe(channels...)
}

// closeClientAndWait closes the client from another goroutine (close waits for the
// subscribe in progress) and returns once the client is marked closed.
func closeClientAndWait(c *Client) {
	go func() { _ = c.close(DisconnectForceNoReconnect) }()
	for {
		c.mu.RLock()
		closed := c.status == statusClosed
		c.mu.RUnlock()
		if closed {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// Every way a recovering subscribe can fail after it started buffering must drop its
// buffer: a leaked one would queue the channel's publications forever. After the
// failure the client subscribes again and must get publications.
func TestClientRecoveringSubscribeFailureCancelsBuffering(t *testing.T) {
	setIsInTest(t)

	type env struct {
		node      *Node
		broker    *faultyHistoryBroker
		presence  *failingPresenceManager
		mapBroker *failingSubscribeMapBroker
		channel   string
		epoch     string
		subscribe SubscribeOptions
		request   *protocol.SubscribeRequest
		client    *Client
		// beforeReply runs in OnSubscribe before the subscribe reply.
		beforeReply func(c *Client)
		// atSyncPoint runs when the subscribe is at its sync point (channels
		// with testChannelRecoveryOrderingPrefix only).
		atSyncPoint func()
	}
	tests := []struct {
		name string
		// setup makes the next subscribe fail.
		setup func(e *env)
		// disconnects is true when the failure disconnects the client.
		disconnects bool
	}{
		{
			name: "history_error",
			setup: func(e *env) {
				e.broker.history = func(string, HistoryOptions) ([]*Publication, StreamPosition, error) {
					return nil, StreamPosition{}, errors.New("history failure")
				}
			},
			disconnects: true, // An internal error disconnects the client.
		},
		{
			name: "broker_subscribe_error",
			setup: func(e *env) {
				e.broker.failSubscribe.Store(true)
			},
			disconnects: true, // An internal error disconnects the client.
		},
		{
			name: "reject_unrecovered",
			setup: func(e *env) {
				e.request.Epoch = "another"
				e.request.Flag = subscriptionFlagRejectUnrecovered
			},
		},
		{
			// History which doesn't start right after the client's position.
			name: "reject_unrecovered_history_gap",
			setup: func(e *env) {
				for i := 0; i < 2; i++ {
					_, err := e.node.Publish(e.channel, []byte(`{}`), WithHistory(100, time.Minute))
					require.NoError(t, err)
				}
				e.request.Flag = subscriptionFlagRejectUnrecovered
				e.broker.history = func(ch string, opts HistoryOptions) ([]*Publication, StreamPosition, error) {
					pubs, sp, err := e.broker.MemoryBroker.History(context.Background(), ch, opts)
					if len(pubs) > 0 {
						pubs = pubs[1:]
					}
					return pubs, sp, err
				}
			},
		},
		{
			name: "presence_error",
			setup: func(e *env) {
				e.subscribe.EmitPresence = true
				e.presence.fail.Store(true)
			},
			disconnects: true, // An internal error disconnects the client.
		},
		{
			name: "map_subscribe_error",
			setup: func(e *env) {
				res, err := e.node.MapPublish(context.Background(), e.channel, "key", MapPublishOptions{Data: []byte(`{}`)})
				require.NoError(t, err)
				e.subscribe = SubscribeOptions{Type: SubscriptionTypeMap}
				e.request.Type = int32(SubscriptionTypeMap)
				e.request.Phase = MapPhaseLive
				e.request.Offset = res.Position.Offset
				e.request.Epoch = res.Position.Epoch
				e.mapBroker.fail.Store(true)
			},
		},
		{
			// History lags behind the publications buffered meanwhile, so they
			// can't be merged without a gap.
			name: "merge_gap",
			setup: func(e *env) {
				for i := 0; i < 4; i++ {
					_, err := e.node.Publish(e.channel, []byte(`{}`), WithHistory(100, time.Minute))
					require.NoError(t, err)
				}
				e.broker.history = func(ch string, opts HistoryOptions) ([]*Publication, StreamPosition, error) {
					pubs, sp, err := e.broker.MemoryBroker.History(context.Background(), ch, opts)
					if err != nil {
						return pubs, sp, err
					}
					_, err = e.node.Publish(ch, []byte(`{}`), WithHistory(100, time.Minute))
					if err != nil {
						return nil, StreamPosition{}, err
					}
					sp.Offset -= 2
					var stale []*Publication
					for _, pub := range pubs {
						if pub.Offset <= sp.Offset {
							stale = append(stale, pub)
						}
					}
					return stale, sp, nil
				}
			},
			disconnects: true,
		},
		{
			name: "closed_before_add",
			setup: func(e *env) {
				e.beforeReply = closeClientAndWait
			},
			disconnects: true,
		},
		{
			name: "closed_after_add",
			setup: func(e *env) {
				e.broker.onSubscribe = func() { closeClientAndWait(e.client) }
			},
			disconnects: true,
		},
		{
			// The map stream read fails the recovery: a rollback after the hub add.
			name: "map_epoch_mismatch",
			setup: func(e *env) {
				res, err := e.node.MapPublish(context.Background(), e.channel, "key", MapPublishOptions{Data: []byte(`{}`)})
				require.NoError(t, err)
				e.subscribe = SubscribeOptions{Type: SubscriptionTypeMap}
				e.request = &protocol.SubscribeRequest{
					Channel: e.channel, Type: int32(SubscriptionTypeMap), Phase: MapPhaseLive,
					Recover: true, Offset: res.Position.Offset, Epoch: "another",
				}
				e.epoch = res.Position.Epoch
			},
		},
		{
			name: "map_closed_at_sync_point",
			setup: func(e *env) {
				e.channel = testChannelRecoveryOrderingPrefix + "_map_closed"
				res, err := e.node.MapPublish(context.Background(), e.channel, "key", MapPublishOptions{Data: []byte(`{}`)})
				require.NoError(t, err)
				e.subscribe = SubscribeOptions{Type: SubscriptionTypeMap}
				e.request = &protocol.SubscribeRequest{
					Channel: e.channel, Type: int32(SubscriptionTypeMap), Phase: MapPhaseLive,
					Recover: true, Offset: res.Position.Offset, Epoch: res.Position.Epoch,
				}
				e.atSyncPoint = func() { closeClientAndWait(e.client) }
			},
			disconnects: true,
		},
		{
			name: "closed_at_sync_point",
			setup: func(e *env) {
				e.channel = testChannelRecoveryOrderingPrefix + "_closed"
				e.request.Channel = e.channel
				e.atSyncPoint = func() { closeClientAndWait(e.client) }
			},
			disconnects: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, err := New(Config{
				LogLevel:   LogLevelTrace,
				LogHandler: func(entry LogEntry) {},
				Map: MapConfig{
					GetMapChannelOptions: func(channel string) MapChannelOptions {
						return MapChannelOptions{Mode: MapModeRecoverable, KeyTTL: time.Minute, MinPageSize: 1}
					},
				},
			})
			require.NoError(t, err)
			memBroker, err := NewMemoryBroker(node, MemoryBrokerConfig{})
			require.NoError(t, err)
			broker := &faultyHistoryBroker{MemoryBroker: memBroker}
			node.SetBroker(broker)
			memPresence, err := NewMemoryPresenceManager(node, MemoryPresenceManagerConfig{})
			require.NoError(t, err)
			presence := &failingPresenceManager{MemoryPresenceManager: memPresence}
			node.SetPresenceManager(presence)
			memMapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
			require.NoError(t, err)
			mapBroker := &failingSubscribeMapBroker{MemoryMapBroker: memMapBroker}
			node.SetMapBroker(mapBroker)

			e := &env{
				node:      node,
				broker:    broker,
				presence:  presence,
				mapBroker: mapBroker,
				channel:   "failure_" + tt.name,
				subscribe: SubscribeOptions{EnableRecovery: true},
			}
			node.OnConnect(func(c *Client) {
				c.OnSubscribe(func(ev SubscribeEvent, cb SubscribeCallback) {
					if e.beforeReply != nil {
						e.beforeReply(c)
					}
					cb(SubscribeReply{Options: e.subscribe}, nil)
				})
			})
			require.NoError(t, node.Run())
			defer func() { _ = node.Shutdown(context.Background()) }()

			res, err := node.Publish(e.channel, []byte(`{}`), WithHistory(100, time.Minute))
			require.NoError(t, err)
			e.request = &protocol.SubscribeRequest{Channel: e.channel, Recover: true, Offset: res.Offset, Epoch: res.Epoch}
			tt.setup(e)

			transport := newTestTransport(func() {})
			sink := make(chan []byte, 1024)
			transport.sink = sink
			client := newTestConnectedClientWithTransport(t, context.Background(), node, transport, "42")
			e.client = client

			setTestAtSyncPoint(t, func(channel string) {
				if channel == e.channel && e.atSyncPoint != nil {
					e.atSyncPoint()
				}
			})
			rw := testReplyWriterWrapper()
			err = client.handleSubscribe(e.request, &protocol.Command{Id: 2}, time.Now(), rw.rw)
			require.NoError(t, err)
			if !tt.disconnects {
				require.Len(t, rw.replies, 1)
				require.NotNil(t, rw.replies[0].Error, "subscribe must fail")
			}
			require.False(t, client.pubSubSync.Buffering(), "recovery buffer leaked")
			require.False(t, client.IsSubscribed(e.channel))
			if tt.disconnects {
				return
			}

			// Resubscribe without the failure: publications must get through.
			broker.history = nil
			presence.fail.Store(false)
			mapBroker.fail.Store(false)
			retry := &protocol.SubscribeRequest{Channel: e.channel}
			if e.request.Type == int32(SubscriptionTypeMap) {
				retry = e.request
				if e.epoch != "" {
					retry.Epoch = e.epoch
				}
			}
			rw = testReplyWriterWrapper()
			require.NoError(t, client.handleSubscribe(retry, &protocol.Command{Id: 3}, time.Now(), rw.rw))
			require.Len(t, rw.replies, 1)
			require.Nil(t, rw.replies[0].Error)
			drainSink(sink)
			if e.request.Type == int32(SubscriptionTypeMap) {
				_, err = node.MapPublish(context.Background(), e.channel, "key", MapPublishOptions{Data: []byte(`{"after":"failure"}`)})
			} else {
				_, err = node.Publish(e.channel, []byte(`{"after":"failure"}`), WithHistory(100, time.Minute))
			}
			require.NoError(t, err)
			seen, _ := waitMapSinkContains(t, sink, `after`, "", 2*time.Second, 0)
			require.True(t, seen, "publication after the failed subscribe not delivered")
		})
	}
}

// An unsubscribe which comes while Client.Subscribe is in progress waits for it. Its
// push must not come before the subscribe push or the recovered publications:
// otherwise the client considers itself subscribed after the unsubscribe.
func TestClientServerSubscribeConcurrentUnsubscribeOrder(t *testing.T) {
	setIsInTest(t)

	ch := testChannelRecoveryOrderingPrefix + "_unsubscribe"
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	var res StreamPosition
	for i := 0; i < 3; i++ {
		r, err := node.Publish(ch, []byte(`{}`), WithHistory(100, time.Minute))
		require.NoError(t, err)
		res = r.StreamPosition
	}

	transport := newTestTransport(func() {})
	sink := make(chan []byte, 1024)
	transport.sink = sink
	client := newTestConnectedClientWithTransport(t, context.Background(), node, transport, "42")
	drainSink(sink)

	// The unsubscribe starts at the sync point, and waits for the subscribe
	// (the test hook holds the subscribe there for 100ms).
	unsubscribed := make(chan struct{})
	setTestAtSyncPoint(t, func(channel string) {
		if channel == ch {
			go func() {
				defer close(unsubscribed)
				client.Unsubscribe(ch)
			}()
		}
	})
	require.NoError(t, client.Subscribe(ch, WithRecovery(true),
		WithRecoverSince(&StreamPosition{Offset: res.Offset - 2, Epoch: res.Epoch})))
	<-unsubscribed

	var order []string
	require.Eventually(t, func() bool {
		for _, frame := range drainSink(sink) {
			reply := decodeReply(t, protocol.TypeJSON, frame)
			switch {
			case reply.Push == nil || reply.Push.Channel != ch:
			case reply.Push.Subscribe != nil:
				order = append(order, "subscribe")
			case reply.Push.Pub != nil:
				order = append(order, "pub")
			case reply.Push.Unsubscribe != nil:
				order = append(order, "unsubscribe")
			}
		}
		return slices.Contains(order, "unsubscribe")
	}, 2*time.Second, 10*time.Millisecond)
	require.Equal(t, []string{"subscribe", "pub", "pub", "unsubscribe"}, order)
	require.False(t, client.IsSubscribed(ch))
}

// When one connect-time subscription fails, the connect fails and the others, which
// already started buffering, must drop their buffers.
func TestClientConnectSubscriptionFailureCancelsBuffering(t *testing.T) {
	node, err := New(Config{LogLevel: LogLevelTrace, LogHandler: func(entry LogEntry) {}})
	require.NoError(t, err)
	memBroker, err := NewMemoryBroker(node, MemoryBrokerConfig{})
	require.NoError(t, err)
	broker := &faultyHistoryBroker{MemoryBroker: memBroker}
	broker.history = func(ch string, opts HistoryOptions) ([]*Publication, StreamPosition, error) {
		if ch == "bad" {
			return nil, StreamPosition{}, errors.New("history failure")
		}
		return memBroker.History(context.Background(), ch, opts)
	}
	node.SetBroker(broker)
	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		subscriptions := map[string]SubscribeOptions{"bad": {EnableRecovery: true}}
		for i := 0; i < 5; i++ {
			subscriptions["good"+strconv.Itoa(i)] = SubscribeOptions{EnableRecovery: true}
		}
		return ConnectReply{Credentials: &Credentials{UserID: "42"}, Subscriptions: subscriptions}, nil
	})
	require.NoError(t, node.Run())
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestClient(t, node, "42")
	err = client.connectCmd(&protocol.ConnectRequest{}, &protocol.Command{Id: 1}, time.Now(), testReplyWriterWrapper().rw)
	require.Error(t, err)
	require.False(t, client.pubSubSync.Buffering(), "recovery buffer leaked")
}

// A server-side unsubscribe whose wait for a subscribe in progress timed out
// disconnects the client and releases the subscribe's waiters. An unsubscribe after
// that finds the subscribe's reservation and removes it, but must not push an
// unsubscribe: the client never got the subscribe result.
func TestClientUnsubscribeAfterSubscribeWaitTimeoutNoPush(t *testing.T) {
	prevTimeout := subscribeInProgressTimeout.get()
	subscribeInProgressTimeout.set(20 * time.Millisecond)
	addCleanup(t, func() { subscribeInProgressTimeout.set(prevTimeout) })

	const ch = "timeout_unsubscribe"
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	callbacks := make(chan SubscribeCallback, 1)
	node.OnConnect(func(c *Client) {
		c.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			callbacks <- cb // Answered at the end: the subscribe stays in progress.
		})
	})

	transport := newTestTransport(func() {})
	sink := make(chan []byte, 1024)
	transport.sink = sink
	client := newTestConnectedClientWithTransport(t, context.Background(), node, transport, "42")
	drainSink(sink)

	require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{Channel: ch}, &protocol.Command{Id: 2}, time.Now(), testReplyWriterWrapper().rw))
	cb := <-callbacks

	// Hold the disconnect the timed out wait starts, so that it can't remove the
	// reservation before the second unsubscribe does. Released before the node
	// shuts down, also when the test fails.
	client.connectMu.Lock()
	defer func() {
		client.connectMu.Unlock()
		cb(SubscribeReply{}, nil)
	}()
	client.Unsubscribe(ch) // Times out waiting for the subscribe.
	client.Unsubscribe(ch)
	// Writes come out in order: everything the unsubscribes wrote is before it.
	require.NoError(t, client.Send([]byte(`"marker"`)))

	var pushed []string
	require.Eventually(t, func() bool {
		for _, frame := range drainSink(sink) {
			decoder := newReplyDecoder(protocol.TypeJSON, frame)
			for {
				reply, err := decoder.Decode()
				if errors.Is(err, io.EOF) {
					break
				}
				require.NoError(t, err)
				switch {
				case reply.Push != nil && reply.Push.Channel == ch && reply.Push.Unsubscribe != nil:
					pushed = append(pushed, "unsubscribe")
				case reply.Push != nil && reply.Push.Message != nil:
					pushed = append(pushed, "marker")
				}
			}
		}
		return slices.Contains(pushed, "marker")
	}, 2*time.Second, 10*time.Millisecond)
	require.Equal(t, []string{"marker"}, pushed)
}

// A server-side unsubscribe which comes while a map subscription is in progress waits
// for it. The map subscription is committed before its reply is written; the
// unsubscribe must not go ahead (and its push reach the client) before that reply.
func TestClientMapSubscribeConcurrentUnsubscribeOrder(t *testing.T) {
	setIsInTest(t)
	testSyncPointDelay.Store(int64(time.Millisecond))
	addCleanup(t, func() { testSyncPointDelay.Store(0) })

	ch := testChannelRecoveryOrderingPrefix + "_map_unsubscribe"
	node, err := New(Config{
		LogLevel:   LogLevelTrace,
		LogHandler: func(entry LogEntry) {},
		Map: MapConfig{
			GetMapChannelOptions: func(channel string) MapChannelOptions {
				return MapChannelOptions{Mode: MapModeRecoverable, KeyTTL: time.Minute, MinPageSize: 1}
			},
		},
	})
	require.NoError(t, err)
	mapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	node.SetMapBroker(mapBroker)
	node.OnConnect(func(c *Client) {
		c.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{Type: SubscriptionTypeMap}}, nil)
		})
		c.OnUnsubscribe(func(UnsubscribeEvent) {})
	})
	require.NoError(t, node.Run())
	defer func() { _ = node.Shutdown(context.Background()) }()
	res, err := node.MapPublish(context.Background(), ch, "key", MapPublishOptions{Data: []byte(`{}`)})
	require.NoError(t, err)

	transport := newTestTransport(func() {})
	sink := make(chan []byte, 1024)
	transport.sink = sink
	client := newTestConnectedClientWithTransport(t, context.Background(), node, transport, "42")
	drainSink(sink)

	// The unsubscribe starts at the sync point and waits for the subscribe. After
	// the commit there is a pause before the reply is written, which it must not use.
	unsubscribed := make(chan struct{})
	setTestAtSyncPoint(t, func(channel string) {
		if channel == ch {
			go func() {
				defer close(unsubscribed)
				client.Unsubscribe(ch)
			}()
			time.Sleep(10 * time.Millisecond)
		}
	})
	afterCommit := func(channel string) {
		if channel == ch {
			// Another map request of the client finishing meanwhile wakes the
			// waiting unsubscribe: it must keep waiting for this one.
			require.True(t, client.acquireMapPaginationLock("other"))
			client.releaseMapPaginationLock("other")
			time.Sleep(50 * time.Millisecond)
		}
	}
	testAfterMapCommit.Store(&afterCommit)
	addCleanup(t, func() { testAfterMapCommit.Store(nil) })

	require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: ch, Type: int32(SubscriptionTypeMap), Phase: MapPhaseLive,
		Recover: true, Offset: res.Position.Offset, Epoch: res.Position.Epoch,
	}, &protocol.Command{Id: 2}, time.Now(), testReplyWriterWrapper().rw))
	<-unsubscribed

	var order []string
	require.Eventually(t, func() bool {
		for _, frame := range drainSink(sink) {
			decoder := newReplyDecoder(protocol.TypeJSON, frame)
			for {
				reply, err := decoder.Decode()
				if errors.Is(err, io.EOF) {
					break
				}
				require.NoError(t, err)
				switch {
				case reply.Id == 2 && reply.Subscribe != nil:
					order = append(order, "subscribe")
				case reply.Push != nil && reply.Push.Channel == ch && reply.Push.Unsubscribe != nil:
					order = append(order, "unsubscribe")
				}
			}
		}
		return len(order) == 2
	}, 2*time.Second, 10*time.Millisecond)
	require.Equal(t, []string{"subscribe", "unsubscribe"}, order)
	require.False(t, client.IsSubscribed(ch))
}

// firstAddPresenceManager records the Refresh option of the presence adds of a
// client, and fails the first add if failFirst.
type firstAddPresenceManager struct {
	PresenceManager
	mu        sync.Mutex
	failFirst bool
	refresh   []bool
}

func (m *firstAddPresenceManager) AddPresence(ctx context.Context, ch string, info *ClientInfo, opts AddPresenceOptions) (AddPresenceResult, error) {
	m.mu.Lock()
	m.refresh = append(m.refresh, opts.Refresh)
	fail := m.failFirst && len(m.refresh) == 1
	m.mu.Unlock()
	if fail {
		return AddPresenceResult{}, errors.New("boom")
	}
	return m.PresenceManager.AddPresence(ctx, ch, info, opts)
}

// The presence tick of a map subscription may come between its commit and its
// first presence add, or that add may fail: the tick's add is not a refresh then,
// as a refresh may publish no join, and nobody else would.
func TestClientMapPresenceTickBeforeFirstAdd(t *testing.T) {
	setIsInTest(t)
	for _, failFirst := range []bool{false, true} {
		t.Run("fail_first="+strconv.FormatBool(failFirst), func(t *testing.T) {
			ch := testChannelRecoveryOrderingPrefix + "_map_presence_tick_" + strconv.FormatBool(failFirst)
			node, err := New(Config{
				LogLevel:   LogLevelTrace,
				LogHandler: func(entry LogEntry) {},
				Map: MapConfig{
					GetMapChannelOptions: func(channel string) MapChannelOptions {
						return MapChannelOptions{Mode: MapModeRecoverable, KeyTTL: time.Minute, MinPageSize: 1}
					},
				},
			})
			require.NoError(t, err)
			mapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
			require.NoError(t, err)
			node.SetMapBroker(mapBroker)
			memory, err := NewMemoryPresenceManager(node, MemoryPresenceManagerConfig{})
			require.NoError(t, err)
			pm := &firstAddPresenceManager{PresenceManager: memory, failFirst: failFirst}
			node.SetPresenceManager(pm)
			node.OnConnect(func(c *Client) {
				c.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
					cb(SubscribeReply{Options: SubscribeOptions{Type: SubscriptionTypeMap, EmitPresence: true, EmitJoinLeave: true}}, nil)
				})
			})
			require.NoError(t, node.Run())
			defer func() { _ = node.Shutdown(context.Background()) }()
			res, err := node.MapPublish(context.Background(), ch, "key", MapPublishOptions{Data: []byte(`{}`)})
			require.NoError(t, err)
			client := newTestConnectedClientV2(t, node, "42")

			tick := func() {
				client.mu.RLock()
				chCtx := client.channels[ch]
				client.mu.RUnlock()
				require.NoError(t, client.updateChannelPresence(ch, chCtx))
			}
			if !failFirst {
				afterCommit := func(string) { tick() }
				testAfterMapCommit.Store(&afterCommit)
				defer testAfterMapCommit.Store(nil)
			}
			require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{
				Channel: ch, Type: int32(SubscriptionTypeMap), Phase: MapPhaseLive,
				Recover: true, Offset: res.Position.Offset, Epoch: res.Position.Epoch,
			}, &protocol.Command{Id: 2}, time.Now(), testReplyWriterWrapper().rw))
			if failFirst {
				tick()
			}
			tick()
			pm.mu.Lock()
			defer pm.mu.Unlock()
			// The subscribe's add and the first tick's (in either order), then a refresh.
			require.Equal(t, []bool{false, false, true}, pm.refresh)
		})
	}
}

// A join and a leave of another client coming between the go-live commit of
// a map subscribe and its reply come after the subscribe result: the
// subscription still buffers, and they are queued as its publications are.
func TestClientMapSubscribeJoinLeaveAfterCommitOrder(t *testing.T) {
	setIsInTest(t)
	ch := testChannelRecoveryOrderingPrefix + "_map_join_leave_after_commit"
	node, err := New(Config{
		LogLevel:   LogLevelTrace,
		LogHandler: func(entry LogEntry) {},
		Map: MapConfig{
			GetMapChannelOptions: func(channel string) MapChannelOptions {
				return MapChannelOptions{Mode: MapModeRecoverable, KeyTTL: time.Minute, MinPageSize: 1}
			},
		},
	})
	require.NoError(t, err)
	mapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	node.SetMapBroker(mapBroker)
	node.OnConnect(func(c *Client) {
		c.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{Type: SubscriptionTypeMap, EmitJoinLeave: true, PushJoinLeave: true}}, nil)
		})
		c.OnUnsubscribe(func(UnsubscribeEvent) {})
	})
	require.NoError(t, node.Run())
	defer func() { _ = node.Shutdown(context.Background()) }()
	res, err := node.MapPublish(context.Background(), ch, "key", MapPublishOptions{Data: []byte(`{}`)})
	require.NoError(t, err)

	transport := newTestTransport(func() {})
	sink := make(chan []byte, 1024)
	transport.sink = sink
	client := newTestConnectedClientWithTransport(t, context.Background(), node, transport, "42")
	drainSink(sink)

	afterCommit := func(channel string) {
		if channel == ch {
			other := &ClientInfo{ClientID: "other", UserID: "o"}
			require.NoError(t, node.hub.broadcastJoin(ch, other, ChannelBatchConfig{}))
			require.NoError(t, node.hub.broadcastLeave(ch, other, ChannelBatchConfig{}))
		}
	}
	testAfterMapCommit.Store(&afterCommit)
	addCleanup(t, func() { testAfterMapCommit.Store(nil) })

	require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: ch, Type: int32(SubscriptionTypeMap), Phase: MapPhaseLive,
		Recover: true, Offset: res.Position.Offset, Epoch: res.Position.Epoch,
	}, &protocol.Command{Id: 2}, time.Now(), testReplyWriterWrapper().rw))

	var order []string
	require.Eventually(t, func() bool {
		for _, frame := range drainSink(sink) {
			decoder := newReplyDecoder(protocol.TypeJSON, frame)
			for {
				reply, err := decoder.Decode()
				if errors.Is(err, io.EOF) {
					break
				}
				require.NoError(t, err)
				switch {
				case reply.Id == 2 && reply.Subscribe != nil:
					order = append(order, "subscribe")
				case reply.Push != nil && reply.Push.Join != nil && reply.Push.Join.Info.Client == "other":
					order = append(order, "join")
				case reply.Push != nil && reply.Push.Leave != nil && reply.Push.Leave.Info.Client == "other":
					order = append(order, "leave")
				}
			}
		}
		return len(order) == 3
	}, 2*time.Second, 10*time.Millisecond)
	require.Equal(t, []string{"subscribe", "join", "leave"}, order)
}

// A join or leave queued for a committed subscription is written only to it:
// one which got into the buffer of a later subscription of the channel (the
// client unsubscribed and subscribed again between its check and its
// queueing) is not written after that subscription's result.
func TestClientPendingJoinLeaveOnlyToItsSubscription(t *testing.T) {
	t.Parallel()
	node := defaultTestNodeT(t)
	node.OnConnect(func(c *Client) {
		c.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{EmitJoinLeave: true, PushJoinLeave: true}}, nil)
		})
	})
	transport := newTestTransport(func() {})
	sink := make(chan []byte, 1024)
	transport.sink = sink
	client := newTestConnectedClientWithTransport(t, context.Background(), node, transport, "42")
	subscribeClientV2(t, client, "ch")
	drainSink(sink)
	client.mu.RLock()
	subGen := client.channels["ch"].subGen
	client.mu.RUnlock()

	client.writePendingJoinLeave(pendingPublication{channel: "ch", prep: preparedData{fullData: []byte("stale")}, joinLeave: protocol.FrameTypePushJoin, subGen: subGen + 1})
	client.writePendingJoinLeave(pendingPublication{channel: "ch", prep: preparedData{fullData: []byte("current")}, joinLeave: protocol.FrameTypePushJoin, subGen: subGen})
	// The frames are checked for the two payloads only: the subscriber's own
	// join may come meanwhile.
	var all strings.Builder
	collect := func() string {
		for _, frame := range drainSink(sink) {
			all.Write(frame)
		}
		return all.String()
	}
	require.Eventually(t, func() bool { return strings.Contains(collect(), "current") }, 2*time.Second, 10*time.Millisecond)
	require.Never(t, func() bool { return strings.Contains(collect(), "stale") }, 100*time.Millisecond, 10*time.Millisecond)
}

// An unsubscribe starting between the go-live commit of a map subscribe and its
// reply waits for the subscribe request: the unsubscribe push comes after the
// subscribe result.
func TestClientMapSubscribeUnsubscribeAfterCommitOrder(t *testing.T) {
	setIsInTest(t)
	testSyncPointDelay.Store(int64(time.Millisecond))
	addCleanup(t, func() { testSyncPointDelay.Store(0) })

	ch := testChannelRecoveryOrderingPrefix + "_map_unsubscribe_after_commit"
	node, err := New(Config{
		LogLevel:   LogLevelTrace,
		LogHandler: func(entry LogEntry) {},
		Map: MapConfig{
			GetMapChannelOptions: func(channel string) MapChannelOptions {
				return MapChannelOptions{Mode: MapModeRecoverable, KeyTTL: time.Minute, MinPageSize: 1}
			},
		},
	})
	require.NoError(t, err)
	mapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	node.SetMapBroker(mapBroker)
	node.OnConnect(func(c *Client) {
		c.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{Type: SubscriptionTypeMap}}, nil)
		})
		c.OnUnsubscribe(func(UnsubscribeEvent) {})
	})
	require.NoError(t, node.Run())
	defer func() { _ = node.Shutdown(context.Background()) }()
	res, err := node.MapPublish(context.Background(), ch, "key", MapPublishOptions{Data: []byte(`{}`)})
	require.NoError(t, err)

	transport := newTestTransport(func() {})
	sink := make(chan []byte, 1024)
	transport.sink = sink
	client := newTestConnectedClientWithTransport(t, context.Background(), node, transport, "42")
	drainSink(sink)

	// The unsubscribe starts after the go-live commit, before the reply is
	// written: it must still wait for the subscribe request to finish.
	unsubscribed := make(chan struct{})
	afterCommit := func(channel string) {
		if channel == ch {
			go func() {
				defer close(unsubscribed)
				client.Unsubscribe(ch)
			}()
			time.Sleep(50 * time.Millisecond)
		}
	}
	testAfterMapCommit.Store(&afterCommit)
	addCleanup(t, func() { testAfterMapCommit.Store(nil) })

	require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: ch, Type: int32(SubscriptionTypeMap), Phase: MapPhaseLive,
		Recover: true, Offset: res.Position.Offset, Epoch: res.Position.Epoch,
	}, &protocol.Command{Id: 2}, time.Now(), testReplyWriterWrapper().rw))
	<-unsubscribed

	var order []string
	require.Eventually(t, func() bool {
		for _, frame := range drainSink(sink) {
			decoder := newReplyDecoder(protocol.TypeJSON, frame)
			for {
				reply, err := decoder.Decode()
				if errors.Is(err, io.EOF) {
					break
				}
				require.NoError(t, err)
				switch {
				case reply.Id == 2 && reply.Subscribe != nil:
					order = append(order, "subscribe")
				case reply.Push != nil && reply.Push.Channel == ch && reply.Push.Unsubscribe != nil:
					order = append(order, "unsubscribe")
				}
			}
		}
		return len(order) == 2
	}, 2*time.Second, 10*time.Millisecond)
	require.Equal(t, []string{"subscribe", "unsubscribe"}, order)
	require.False(t, client.IsSubscribed(ch))
}

// A server-side subscription whose client closes while it is at its sync point is
// rolled back, and must drop its buffer.
func TestClientServerSideSubscriptionClosedAtSyncPointCancelsBuffering(t *testing.T) {
	setIsInTest(t)

	for _, mode := range []string{"connect", "server_subscribe"} {
		t.Run(mode, func(t *testing.T) {
			ch := testChannelRecoveryOrderingPrefix + "_closed_" + mode
			node := defaultNodeNoHandlers()
			defer func() { _ = node.Shutdown(context.Background()) }()
			node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
				reply := ConnectReply{Credentials: &Credentials{UserID: "42"}}
				if mode == "connect" {
					reply.Subscriptions = map[string]SubscribeOptions{ch: {EnableRecovery: true}}
				}
				return reply, nil
			})
			sp, err := node.Publish(ch, []byte(`{}`), WithHistory(100, time.Minute))
			require.NoError(t, err)

			client := newTestClient(t, node, "42")
			if mode == "server_subscribe" {
				connectClientV2(t, client)
			}
			setTestAtSyncPoint(t, func(channel string) {
				if channel == ch {
					closeClientAndWait(client)
				}
			})
			if mode == "connect" {
				err = client.connectCmd(&protocol.ConnectRequest{
					Subs: map[string]*protocol.SubscribeRequest{ch: {Recover: true, Offset: sp.Offset, Epoch: sp.Epoch}},
				}, &protocol.Command{Id: 1}, time.Now(), testReplyWriterWrapper().rw)
			} else {
				err = client.Subscribe(ch, WithRecovery(true), WithRecoverSince(&sp.StreamPosition))
			}
			require.Error(t, err)
			require.False(t, client.pubSubSync.Buffering(), "recovery buffer leaked")
			require.Zero(t, node.hub.NumSubscribers(ch))
		})
	}
}

// recoveryStreamReader parses what a transport received for one channel, frame by
// frame, into subscription generations: each starts with a subscribe result (a
// subscribe reply or push) and holds the publications of the channel after it.
type recoveryStreamReader struct {
	t  *testing.T
	ch string
	// ownDisconnect is the code of the disconnects the test makes itself, others
	// fail it.
	ownDisconnect uint32
	mu            sync.Mutex
	frames        [][]byte
	parsed        int
	gens          [][]uint64 // Publication offsets per generation.
	pending       []uint64   // Publications of map pages before the LIVE result.
	unsubs        int        // Unsubscribe replies and pushes seen.
	maxSeen       uint64
}

func (r *recoveryStreamReader) add(frame []byte) {
	r.mu.Lock()
	r.frames = append(r.frames, frame)
	r.mu.Unlock()
}

// sync parses the frames received so far.
func (r *recoveryStreamReader) sync() {
	r.mu.Lock()
	frames := r.frames[r.parsed:]
	r.parsed = len(r.frames)
	r.mu.Unlock()
	for _, frame := range frames {
		decoder := newReplyDecoder(protocol.TypeJSON, frame)
		for {
			reply, err := decoder.Decode()
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(r.t, err)
			var pubs []*protocol.Publication
			switch {
			case reply.Subscribe != nil && reply.Subscribe.Type == subscribeResultTypeMap && reply.Subscribe.Phase != MapPhaseLive:
				// A page of map state or stream: the generation starts with the
				// LIVE result, the publications of stream pages come first in it.
				for _, pub := range reply.Subscribe.Publications {
					r.pending = append(r.pending, pub.Offset)
					r.maxSeen = max(r.maxSeen, pub.Offset)
				}
			case reply.Subscribe != nil:
				r.gens = append(r.gens, r.pending)
				r.pending = nil
				pubs = reply.Subscribe.Publications
			case reply.Connect != nil:
				if res := reply.Connect.Subs[r.ch]; res != nil {
					r.gens = append(r.gens, nil)
					pubs = res.Publications
				}
			case reply.Unsubscribe != nil:
				r.unsubs++
			case reply.Push == nil || reply.Push.Channel != r.ch:
			case reply.Push.Subscribe != nil:
				r.gens = append(r.gens, nil)
			case reply.Push.Unsubscribe != nil:
				// The sync must not lose anything: then the client never needs to
				// be resubscribed to recover.
				require.NotEqual(r.t, UnsubscribeCodeInsufficient, reply.Push.Unsubscribe.Code, "insufficient state")
				r.unsubs++
			case reply.Push.Pub != nil:
				require.NotEmpty(r.t, r.gens, "publication before the first subscribe result")
				pubs = []*protocol.Publication{reply.Push.Pub}
			case reply.Push.Disconnect != nil:
				if reply.Push.Disconnect.Code != r.ownDisconnect || r.ownDisconnect == 0 {
					require.Fail(r.t, "client disconnected", "code %d", reply.Push.Disconnect.Code)
				}
			}
			for _, pub := range pubs {
				g := len(r.gens) - 1
				r.gens[g] = append(r.gens[g], pub.Offset)
				if pub.Offset > r.maxSeen {
					r.maxSeen = pub.Offset
				}
			}
		}
	}
}

// laggingDelivery delivers broker events to the node later than they happen, as
// PUB/SUB does under load: each after a random delay of up to maxLag, in the order
// they came. A publication is in history before it is delivered, so a subscribe can
// read it there first, which is what a late delivery then has to be synced with.
type laggingDelivery struct {
	maxLag time.Duration
	mu     sync.Mutex
	rnd    *rand.Rand
	last   time.Time
	events chan laggedEvent
	done   chan struct{}
}

type laggedEvent struct {
	at      time.Time
	deliver func()
}

func newLaggingDelivery(maxLag time.Duration) *laggingDelivery {
	l := &laggingDelivery{
		maxLag: maxLag,
		rnd:    rand.New(rand.NewSource(time.Now().UnixNano())),
		events: make(chan laggedEvent, 1<<16),
		done:   make(chan struct{}),
	}
	go func() {
		defer close(l.done)
		for e := range l.events {
			if d := time.Until(e.at); d > 0 {
				time.Sleep(d)
			}
			e.deliver()
		}
	}()
	return l
}

func (l *laggingDelivery) push(deliver func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	at := time.Now().Add(time.Duration(l.rnd.Int63n(int64(l.maxLag) + 1)))
	if at.Before(l.last) {
		at = l.last // Never ahead of an earlier event.
	}
	l.last = at
	l.events <- laggedEvent{at: at, deliver: deliver}
}

// close delivers what is left and stops.
func (l *laggingDelivery) close() {
	close(l.events)
	<-l.done
}

func (l *laggingDelivery) wrap(h BrokerEventHandler) BrokerEventHandler {
	return &laggingEventHandler{l: l, h: h}
}

type laggingEventHandler struct {
	l *laggingDelivery
	h BrokerEventHandler
}

func (h *laggingEventHandler) HandlePublication(ch string, pub *Publication, sp StreamPosition, useDelta bool, prevPub *Publication) error {
	h.l.push(func() { _ = h.h.HandlePublication(ch, pub, sp, useDelta, prevPub) })
	return nil
}

type laggingBroker struct {
	*MemoryBroker
	lag *laggingDelivery
}

func (b *laggingBroker) RegisterEventHandler(h BrokerEventHandler) error {
	return b.MemoryBroker.RegisterEventHandler(b.lag.wrap(h))
}

type laggingMapBroker struct {
	*MemoryMapBroker
	lag *laggingDelivery
}

func (b *laggingMapBroker) RegisterEventHandler(h BrokerEventHandler) error {
	return b.MemoryMapBroker.RegisterEventHandler(b.lag.wrap(h))
}

// Clients keep unsubscribing and subscribing again with recovery from the last
// offset they got (stream subscriptions client-side or with Client.Subscribe, map
// subscriptions going LIVE), while publications come and each subscription spends a
// while between its sync point and StopBuffering. Publications reach the node right
// away, or late (after they are in history), as PUB/SUB under load. Each generation
// must start right after the offset it recovers from and go on in order, no client
// may be resubscribed with insufficient state, and overall a client must get every
// publication.
func TestClientRecoveryResubscribeContinuity(t *testing.T) {
	setIsInTest(t)
	testSyncPointDelay.Store(int64(time.Millisecond))
	addCleanup(t, func() { testSyncPointDelay.Store(0) })

	for _, kind := range []string{"stream", "map", "connect"} {
		for _, delivery := range []string{"direct", "lagging"} {
			t.Run(kind+"_"+delivery, func(t *testing.T) {
				if kind == "connect" {
					testRecoveryConnectContinuity(t, delivery == "lagging")
					return
				}
				testRecoveryContinuity(t, kind == "map", delivery == "lagging")
			})
		}
	}
}

// Clients keep connecting with several recoverable channels in ConnectReply
// Subscriptions (two of them in one hub shard), each recovering from the last
// offset it got there, and closing again, while publications come into all of them.
func testRecoveryConnectContinuity(t *testing.T, lagging bool) {
	const numClients = 4
	const duration = 1500 * time.Millisecond
	a := testChannelRecoveryOrderingPrefix + "_continuity_connect_a"
	b := a
	for i := 0; index(b, numHubShards) != index(a, numHubShards) || b == a; i++ {
		b = testChannelRecoveryOrderingPrefix + "_continuity_connect_b" + strconv.Itoa(i)
	}
	channels := []string{a, b, testChannelRecoveryOrderingPrefix + "_continuity_connect_c"}

	node, err := New(Config{
		LogLevel:                        LogLevelTrace,
		LogHandler:                      func(entry LogEntry) {},
		ClientChannelPositionMaxTimeLag: 5 * time.Second,
	})
	require.NoError(t, err)
	memBroker, err := NewMemoryBroker(node, MemoryBrokerConfig{})
	require.NoError(t, err)
	if lagging {
		lag := newLaggingDelivery(5 * time.Millisecond)
		defer lag.close()
		node.SetBroker(&laggingBroker{MemoryBroker: memBroker, lag: lag})
	} else {
		node.SetBroker(memBroker)
	}
	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		subscriptions := make(map[string]SubscribeOptions, len(channels))
		for _, ch := range channels {
			subscriptions[ch] = SubscribeOptions{EnableRecovery: true}
		}
		return ConnectReply{Credentials: &Credentials{UserID: "42"}, Subscriptions: subscriptions}, nil
	})
	require.NoError(t, node.Run())
	defer func() { _ = node.Shutdown(context.Background()) }()

	starts := make(map[string]uint64, len(channels))
	for _, ch := range channels {
		res, err := node.Publish(ch, []byte(`{}`), WithHistory(100000, time.Minute))
		require.NoError(t, err)
		starts[ch] = res.Offset
	}
	epochs := make(map[string]string, len(channels))
	for _, ch := range channels {
		res, err := node.History(ch, WithLimit(0))
		require.NoError(t, err)
		epochs[ch] = res.Epoch
	}

	var lastOffsets sync.Map // Channel to its last offset.
	stop := make(chan struct{})
	published := make(chan struct{})
	go func() {
		defer close(published)
		for n := 0; ; n++ {
			select {
			case <-stop:
				return
			default:
			}
			ch := channels[n%len(channels)]
			res, err := node.Publish(ch, []byte(`{}`), WithHistory(100000, time.Minute))
			if err != nil {
				t.Error(err)
				return
			}
			lastOffsets.Store(ch, res.Offset)
			time.Sleep(100 * time.Microsecond)
		}
	}()

	type channelRun struct {
		reader   *recoveryStreamReader
		recovers []uint64
	}
	runs := make([]map[string]*channelRun, numClients)
	finals := make([]*testTransport, numClients) // The connection each client ends with.
	var wg sync.WaitGroup
	deadline := time.Now().Add(duration)
	for i := range runs {
		runs[i] = make(map[string]*channelRun, len(channels))
		for _, ch := range channels {
			runs[i][ch] = &channelRun{reader: &recoveryStreamReader{t: t, ch: ch, ownDisconnect: DisconnectForceNoReconnect.Code}}
		}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rnd := rand.New(rand.NewSource(int64(i)))
			recoverFrom := make(map[string]uint64, len(channels))
			for ch, start := range starts {
				recoverFrom[ch] = start
			}
			for gen := 0; ; gen++ {
				transport := newTestTransport(func() {})
				sink := make(chan []byte, 4096)
				transport.sink = sink
				read := make(chan struct{})
				go func() {
					defer close(read)
					for frame := range sink {
						for _, run := range runs[i] {
							run.reader.add(frame)
						}
					}
				}()
				client := newTestClientCustomTransport(t, context.Background(), node, transport, "42")
				subs := make(map[string]*protocol.SubscribeRequest, len(channels))
				for _, ch := range channels {
					runs[i][ch].recovers = append(runs[i][ch].recovers, recoverFrom[ch])
					subs[ch] = &protocol.SubscribeRequest{Recover: true, Offset: recoverFrom[ch], Epoch: epochs[ch]}
				}
				if err := client.connectCmd(&protocol.ConnectRequest{Subs: subs}, &protocol.Command{Id: 1}, time.Now(), testReplyWriterWrapper().rw); err != nil {
					t.Errorf("client %d: connect: %v", i, err)
					return
				}
				client.triggerConnect()
				for _, ch := range channels {
					reader := runs[i][ch].reader
					started := time.Now()
					for reader.sync(); len(reader.gens) != gen+1; reader.sync() {
						if t.Failed() {
							return
						}
						if time.Since(started) > 5*time.Second {
							t.Errorf("client %d: no connect result for %s", i, ch)
							return
						}
						time.Sleep(100 * time.Microsecond)
					}
				}
				// What was published by now must reach this connection: nothing may
				// get lost within it (a later reconnect would recover it silently).
				targets := make(map[string]uint64, len(channels))
				for _, ch := range channels {
					if v, ok := lastOffsets.Load(ch); ok {
						targets[ch] = v.(uint64)
					}
				}
				if time.Now().After(deadline) {
					finals[i] = transport
					return // Stay connected till the end.
				}
				time.Sleep(time.Duration(rnd.Intn(3000)) * time.Microsecond)
				for _, ch := range channels {
					reader := runs[i][ch].reader
					started := time.Now()
					for reader.sync(); reader.maxSeen < targets[ch]; reader.sync() {
						if t.Failed() {
							return
						}
						if time.Since(started) > 5*time.Second {
							t.Errorf("client %d: connection %d lost publications of %s: got up to %d, published %d", i, gen, ch, reader.maxSeen, targets[ch])
							return
						}
						time.Sleep(100 * time.Microsecond)
					}
				}
				// Once closed, the connection writes nothing more: what the client
				// got before is all it has to recover from.
				_ = client.close(DisconnectForceNoReconnect)
				close(sink)
				<-read
				// The server must not have closed it first (insufficient state).
				if code := transport.disconnect.Code; code != DisconnectForceNoReconnect.Code {
					t.Errorf("client %d: connection %d closed by the server with code %d", i, gen, code)
					return
				}
				for _, ch := range channels {
					reader := runs[i][ch].reader
					reader.sync()
					recoverFrom[ch] = max(reader.maxSeen, starts[ch])
				}
			}
		}(i)
	}
	wg.Wait()
	close(stop)
	<-published

	for i, clientRuns := range runs {
		require.NotNil(t, finals[i])
		finals[i].mu.Lock()
		closed, code := finals[i].closed, finals[i].disconnect.Code
		finals[i].mu.Unlock()
		require.False(t, closed, "client %d: last connection closed by the server with code %d", i, code)
		for _, ch := range channels {
			run := clientRuns[ch]
			v, _ := lastOffsets.Load(ch)
			last := v.(uint64)
			require.Eventually(t, func() bool {
				run.reader.sync()
				return run.reader.maxSeen >= last
			}, 5*time.Second, 10*time.Millisecond, "client %d did not get the last publication of %s", i, ch)
			gens := run.reader.gens
			require.Len(t, gens, len(run.recovers))
			require.Greater(t, len(gens), 5, "client %d reconnected too few times", i)
			seen := make(map[uint64]bool)
			for g, offsets := range gens {
				if len(offsets) == 0 {
					continue
				}
				require.Equal(t, run.recovers[g]+1, offsets[0], "client %d %s connection %d must start right after its recovery offset", i, ch, g)
				for j := 1; j < len(offsets); j++ {
					require.Equal(t, offsets[j-1]+1, offsets[j], "client %d %s connection %d must be contiguous", i, ch, g)
				}
				for _, offset := range offsets {
					seen[offset] = true
				}
			}
			for offset := starts[ch] + 1; offset <= last; offset++ {
				require.True(t, seen[offset], "client %d missed publication %d of %s", i, offset, ch)
			}
		}
		t.Logf("client %d: %d connections", i, len(clientRuns[a].reader.gens))
	}
}

func testRecoveryContinuity(t *testing.T, mapMode bool, lagging bool) {
	const numClients = 6
	const duration = 1500 * time.Millisecond
	ch := testChannelRecoveryOrderingPrefix + "_continuity"

	node, err := New(Config{
		LogLevel:                        LogLevelTrace,
		LogHandler:                      func(entry LogEntry) {},
		ClientChannelPositionMaxTimeLag: 5 * time.Second,
		Map: MapConfig{
			GetMapChannelOptions: func(channel string) MapChannelOptions {
				return MapChannelOptions{Mode: MapModeRecoverable, KeyTTL: time.Minute, MinPageSize: 1}
			},
		},
	})
	require.NoError(t, err)
	memBroker, err := NewMemoryBroker(node, MemoryBrokerConfig{})
	require.NoError(t, err)
	memMapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	if lagging {
		lag := newLaggingDelivery(5 * time.Millisecond)
		defer lag.close()
		node.SetBroker(&laggingBroker{MemoryBroker: memBroker, lag: lag})
		node.SetMapBroker(&laggingMapBroker{MemoryMapBroker: memMapBroker, lag: lag})
	} else {
		node.SetBroker(memBroker)
		node.SetMapBroker(memMapBroker)
	}
	opts := SubscribeOptions{EnableRecovery: true}
	if mapMode {
		opts = SubscribeOptions{Type: SubscriptionTypeMap}
	}
	node.OnConnect(func(c *Client) {
		c.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: opts}, nil)
		})
		c.OnUnsubscribe(func(e UnsubscribeEvent) {})
	})
	require.NoError(t, node.Run())
	defer func() { _ = node.Shutdown(context.Background()) }()

	var numPublished atomic.Int64
	publish := func() (StreamPosition, error) {
		n := numPublished.Add(1)
		if mapMode {
			res, err := node.MapPublish(context.Background(), ch, "k"+strconv.Itoa(int(n%10)), MapPublishOptions{Data: []byte(`{}`)})
			return res.Position, err
		}
		res, err := node.Publish(ch, []byte(`{}`), WithHistory(100000, time.Minute))
		return res.StreamPosition, err
	}
	// All map keys exist from the start, so a map state never fits into one page.
	var sp StreamPosition
	for i := 0; i < 20; i++ {
		sp, err = publish()
		require.NoError(t, err)
	}
	epoch := sp.Epoch
	start := sp.Offset

	var lastOffset atomic.Uint64
	lastOffset.Store(start)
	stop := make(chan struct{})
	published := make(chan struct{})
	go func() {
		defer close(published)
		for {
			select {
			case <-stop:
				return
			default:
			}
			sp, err := publish()
			if err != nil {
				t.Error(err)
				return
			}
			lastOffset.Store(sp.Offset)
			time.Sleep(100 * time.Microsecond)
		}
	}()

	type clientRun struct {
		reader   *recoveryStreamReader
		client   *Client
		recovers []uint64 // Offset each generation recovers from (or has state at).
		states   []bool   // Whether each generation came from map state.
		stateAt  uint64   // Offset of the latest map state the client got.
		streamed int      // Map state generations which went LIVE through the stream.
	}
	runs := make([]*clientRun, numClients)
	var wg sync.WaitGroup
	deadline := time.Now().Add(duration)
	for i := range runs {
		reader := &recoveryStreamReader{t: t, ch: ch}
		transport := newTestTransport(func() {})
		sink := make(chan []byte, 1024)
		transport.sink = sink
		go func() {
			for frame := range sink {
				reader.add(frame)
			}
		}()
		client := newTestConnectedClientWithTransport(t, context.Background(), node, transport, "user"+strconv.Itoa(i))
		run := &clientRun{reader: reader, client: client}
		runs[i] = run
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rnd := rand.New(rand.NewSource(int64(i)))
			recoverFrom := start
			var stateAt uint64 // Offset of the latest map state the client got.
			var cmdID uint32 = 1
			// waitFor waits for what the client gets, and reports whether it came.
			waitFor := func(what string, cond func() bool) bool {
				started := time.Now()
				for !cond() {
					if t.Failed() {
						return false
					}
					if time.Since(started) > 5*time.Second {
						t.Errorf("client %d: no %s", i, what)
						return false
					}
					time.Sleep(100 * time.Microsecond)
					reader.sync()
				}
				return true
			}
			// streamToLive reads map stream pages from offset till the subscription
			// goes LIVE, and reports whether it did.
			streamToLive := func(offset uint64, epoch string) bool {
				for page := 0; page < 10000; page++ {
					cmdID++
					req := &protocol.SubscribeRequest{Channel: ch, Type: int32(SubscriptionTypeMap), Phase: MapPhaseStream, Offset: offset, Epoch: epoch, Limit: 3}
					rw := testReplyWriterWrapper()
					if err := client.handleSubscribe(req, &protocol.Command{Id: cmdID}, time.Now(), rw.rw); err != nil {
						t.Error(err)
						return false
					}
					if len(rw.replies) != 1 || rw.replies[0].Error != nil || rw.replies[0].Subscribe == nil {
						t.Errorf("client %d: stream page %d failed: %v", i, page, rw.replies)
						return false
					}
					res := rw.replies[0].Subscribe
					if res.Phase == MapPhaseLive {
						run.streamed++
						return true
					}
					offset = res.Offset
				}
				t.Errorf("client %d: stream never went live", i)
				return false
			}
			for gen := 0; ; gen++ {
				serverSide := !mapMode && rnd.Intn(2) == 0
				fromState := mapMode && rnd.Intn(2) == 0
				if fromState {
					// Map state page by page (always more than one), then LIVE with
					// the publications since the state.
					var cursor, stateEpoch string
					var frozen uint64
					// Slow pagination lets the stream go ahead meanwhile, so the state
					// ends with stream pages before LIVE.
					slow := rnd.Intn(3) == 0
					for page := 0; ; page++ {
						if slow && page > 0 {
							time.Sleep(time.Millisecond)
						}
						cmdID++
						req := &protocol.SubscribeRequest{Channel: ch, Type: int32(SubscriptionTypeMap), Phase: MapPhaseState, Limit: 3}
						if page > 0 {
							req.Cursor, req.Offset, req.Epoch = cursor, frozen, stateEpoch
						}
						rw := testReplyWriterWrapper()
						if err := client.handleSubscribe(req, &protocol.Command{Id: cmdID}, time.Now(), rw.rw); err != nil {
							t.Error(err)
							return
						}
						if len(rw.replies) != 1 || rw.replies[0].Error != nil || rw.replies[0].Subscribe == nil {
							t.Errorf("client %d: state page %d failed: %v", i, page, rw.replies)
							return
						}
						res := rw.replies[0].Subscribe
						if page == 0 {
							if res.Phase == MapPhaseLive {
								t.Errorf("client %d: state went live on the first page", i)
								return
							}
							frozen, stateEpoch = res.Offset, res.Epoch
						}
						if res.Phase == MapPhaseLive {
							break
						}
						if res.Cursor == "" {
							// The last state page, but the stream went too far meanwhile:
							// catch up with stream pages till LIVE.
							if !streamToLive(frozen, stateEpoch) {
								return
							}
							break
						}
						cursor = res.Cursor
					}
					run.recovers = append(run.recovers, frozen)
					run.states = append(run.states, true)
					stateAt = frozen
					run.stateAt = frozen
				} else {
					run.recovers = append(run.recovers, recoverFrom)
					run.states = append(run.states, false)
				}
				if fromState {
					// Subscribed already.
				} else if serverSide {
					if err := client.Subscribe(ch, WithRecovery(true),
						WithRecoverSince(&StreamPosition{Offset: recoverFrom, Epoch: epoch})); err != nil {
						t.Error(err)
						return
					}
				} else {
					cmdID++
					req := &protocol.SubscribeRequest{Channel: ch, Recover: true, Offset: recoverFrom, Epoch: epoch}
					if mapMode {
						req.Type = int32(SubscriptionTypeMap)
						req.Phase = MapPhaseLive
					}
					if err := client.handleSubscribe(req, &protocol.Command{Id: cmdID}, time.Now(), testReplyWriterWrapper().rw); err != nil {
						t.Error(err)
						return
					}
				}
				if !waitFor("subscribe result", func() bool { return len(reader.gens) == gen+1 }) {
					return
				}
				// What was published by now must reach this subscription: nothing
				// may get lost within it (the next one would recover it silently).
				target := lastOffset.Load()
				if time.Now().After(deadline) {
					return // Stay subscribed till the end.
				}
				time.Sleep(time.Duration(rnd.Intn(3000)) * time.Microsecond)
				if !waitFor(fmt.Sprintf("publications up to %d", target), func() bool { return max(reader.maxSeen, stateAt) >= target }) {
					return
				}
				unsubs := reader.unsubs
				if serverSide {
					client.Unsubscribe(ch)
				} else {
					cmdID++
					if err := client.handleUnsubscribe(&protocol.UnsubscribeRequest{Channel: ch},
						&protocol.Command{Id: cmdID}, time.Now(), testReplyWriterWrapper().rw); err != nil {
						t.Error(err)
						return
					}
				}
				if !waitFor("unsubscribe", func() bool { return reader.unsubs > unsubs }) {
					return
				}
				recoverFrom = max(reader.maxSeen, stateAt, start)
			}
		}(i)
	}
	wg.Wait()
	close(stop)
	<-published
	last := lastOffset.Load()

	for i, run := range runs {
		if !assert.Eventually(t, func() bool {
			run.reader.sync()
			return max(run.reader.maxSeen, run.stateAt) >= last
		}, 5*time.Second, 10*time.Millisecond, "client %d did not get the last publication", i) {
			g := len(run.reader.gens) - 1
			var tail []uint64
			if g >= 0 {
				tail = run.reader.gens[g][max(0, len(run.reader.gens[g])-5):]
			}
			t.Fatalf("client %d: maxSeen %d, stateAt %d, last %d, generations %d, last from state %v, recovers from %d, tail %v, subscribed %v",
				i, run.reader.maxSeen, run.stateAt, last, len(run.reader.gens), run.states[len(run.states)-1], run.recovers[len(run.recovers)-1], tail, run.client.IsSubscribed(ch))
		}
		gens := run.reader.gens
		require.Len(t, gens, len(run.recovers))
		require.Greater(t, len(gens), 5, "client %d resubscribed too few times", i)
		seen := make(map[uint64]bool)
		for g, offsets := range gens {
			if run.states[g] {
				// The state covers everything up to the offset it is at.
				for offset := start + 1; offset <= run.recovers[g]; offset++ {
					seen[offset] = true
				}
			}
			if len(offsets) == 0 {
				continue
			}
			require.Equal(t, run.recovers[g]+1, offsets[0], "client %d generation %d must start right after its recovery offset", i, g)
			for j := 1; j < len(offsets); j++ {
				require.Equal(t, offsets[j-1]+1, offsets[j], "client %d generation %d must be contiguous", i, g)
			}
			for _, offset := range offsets {
				seen[offset] = true
			}
		}
		for offset := start + 1; offset <= last; offset++ {
			require.True(t, seen[offset], "client %d missed publication %d", i, offset)
		}
		numStates := 0
		for _, fromState := range run.states {
			if fromState {
				numStates++
			}
		}
		t.Logf("client %d: %d subscriptions, %d from map state (%d through the stream)", i, len(gens), numStates, run.streamed)
	}
	t.Logf("%d publications", last-start)
}

// The stream changes while a client subscribes with recovery: its epoch changes, or a
// publication comes with too much lag. Before the sync point, publications of another
// epoch can't be merged with the history read, so the subscribe fails. After it, the
// queued publication makes the client resubscribe when it is written. Either way the
// client must not get the publication and stay subscribed.
func TestClientRecoveryStreamChangesDuringSubscribe(t *testing.T) {
	setIsInTest(t)

	tests := []struct {
		name  string
		mode  string // "client_side", "connect" or "map".
		when  string // "before_sync_point" or "after_sync_point".
		lag   bool   // The publication is lagging instead of being from another epoch.
		gap   bool   // The publication follows a lost one instead of being from another epoch.
		fails bool   // The subscribe itself fails.
	}{
		// The client recovers from the top of the stream, PUB/SUB loses the next
		// publication and delivers the one after it before the sync point.
		{name: "gap_before_sync_point_client_side", mode: "client_side", when: "before_sync_point", gap: true, fails: true},
		{name: "gap_before_sync_point_connect", mode: "connect", when: "before_sync_point", gap: true, fails: true},
		{name: "gap_before_sync_point_map", mode: "map", when: "before_sync_point", gap: true, fails: true},
		{name: "epoch_before_sync_point_client_side", mode: "client_side", when: "before_sync_point", fails: true},
		{name: "epoch_before_sync_point_connect", mode: "connect", when: "before_sync_point", fails: true},
		{name: "epoch_before_sync_point_map", mode: "map", when: "before_sync_point", fails: true},
		{name: "epoch_after_sync_point_client_side", mode: "client_side", when: "after_sync_point"},
		{name: "epoch_after_sync_point_connect", mode: "connect", when: "after_sync_point"},
		{name: "lag_after_sync_point_client_side", mode: "client_side", when: "after_sync_point", lag: true},
		{name: "lag_after_sync_point_connect", mode: "connect", when: "after_sync_point", lag: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ch := testChannelRecoveryOrderingPrefix + "_stream_change_" + tt.name
			node, err := New(Config{
				LogLevel:                        LogLevelTrace,
				LogHandler:                      func(entry LogEntry) {},
				ClientChannelPositionMaxTimeLag: 5 * time.Second,
				Map: MapConfig{
					GetMapChannelOptions: func(channel string) MapChannelOptions {
						return MapChannelOptions{Mode: MapModeRecoverable, KeyTTL: time.Minute, MinPageSize: 1}
					},
				},
			})
			require.NoError(t, err)

			// changed broadcasts the publication which doesn't fit the stream, right
			// after the offset the stream is at.
			var top StreamPosition
			changed := func() {
				pub := &Publication{Offset: top.Offset + 1, Key: "k", Data: []byte(`{"stream":"changed"}`)}
				sp := StreamPosition{Offset: top.Offset + 1, Epoch: "another"}
				if tt.lag {
					sp.Epoch = top.Epoch
					pub.Time = time.Now().Add(-time.Minute).UnixMilli()
				}
				if tt.gap {
					pub.Offset = top.Offset + 2
					sp = StreamPosition{Offset: top.Offset + 2, Epoch: top.Epoch}
				}
				require.NoError(t, node.hub.broadcastPublication(ch, sp, pub, nil, nil, ChannelBatchConfig{}))
			}
			aroundRead := func(channel string, read func()) {
				read()
				if channel == ch && tt.when == "before_sync_point" {
					changed()
				}
			}
			memBroker, err := NewMemoryBroker(node, MemoryBrokerConfig{})
			require.NoError(t, err)
			broker := &faultyHistoryBroker{MemoryBroker: memBroker}
			broker.history = func(channel string, opts HistoryOptions) (pubs []*Publication, sp StreamPosition, err error) {
				aroundRead(channel, func() { pubs, sp, err = memBroker.History(context.Background(), channel, opts) })
				return pubs, sp, err
			}
			node.SetBroker(broker)
			mapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
			require.NoError(t, err)
			node.SetMapBroker(&streamReadMapBroker{MemoryMapBroker: mapBroker, aroundRead: aroundRead})
			if tt.when == "after_sync_point" {
				setTestAtSyncPoint(t, func(channel string) {
					if channel == ch {
						changed()
					}
				})
			}

			opts := SubscribeOptions{EnableRecovery: true}
			if tt.mode == "map" {
				opts = SubscribeOptions{Type: SubscriptionTypeMap}
			}
			unsubscribed := make(chan uint32, 1)
			node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
				reply := ConnectReply{Credentials: &Credentials{UserID: "42"}}
				if tt.mode == "connect" {
					reply.Subscriptions = map[string]SubscribeOptions{ch: opts}
				}
				return reply, nil
			})
			node.OnConnect(func(c *Client) {
				c.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
					cb(SubscribeReply{Options: opts}, nil)
				})
				c.OnUnsubscribe(func(e UnsubscribeEvent) {
					select {
					case unsubscribed <- e.Code:
					default:
					}
				})
			})
			require.NoError(t, node.Run())
			defer func() { _ = node.Shutdown(context.Background()) }()

			for i := 0; i < 3; i++ {
				if tt.mode == "map" {
					res, err := node.MapPublish(context.Background(), ch, "k", MapPublishOptions{Data: []byte(`{}`)})
					require.NoError(t, err)
					top = res.Position
				} else {
					res, err := node.Publish(ch, []byte(`{}`), WithHistory(100, time.Minute))
					require.NoError(t, err)
					top = res.StreamPosition
				}
			}

			transport := newTestTransport(func() {})
			sink := make(chan []byte, 1024)
			transport.sink = sink
			client := newTestClientCustomTransport(t, context.Background(), node, transport, "42")
			req := &protocol.SubscribeRequest{Channel: ch, Recover: true, Offset: top.Offset - 1, Epoch: top.Epoch}
			if tt.gap {
				req.Offset = top.Offset
			}
			switch tt.mode {
			case "connect":
				err = client.connectCmd(&protocol.ConnectRequest{Subs: map[string]*protocol.SubscribeRequest{ch: req}},
					&protocol.Command{Id: 1}, time.Now(), testReplyWriterWrapper().rw)
				if tt.fails {
					var disconnect *Disconnect
					require.ErrorAs(t, err, &disconnect)
					require.Equal(t, DisconnectInsufficientState.Code, disconnect.Code)
				} else {
					require.NoError(t, err)
				}
			default:
				connectClientV2(t, client)
				if tt.mode == "map" {
					req.Type = int32(SubscriptionTypeMap)
					req.Phase = MapPhaseLive
				}
				require.NoError(t, client.handleSubscribe(req, &protocol.Command{Id: 2}, time.Now(), testReplyWriterWrapper().rw))
			}

			switch {
			case tt.fails && tt.mode != "connect", !tt.fails && tt.mode == "connect":
				// The client is disconnected with insufficient state.
				select {
				case <-transport.closeCh:
					require.Equal(t, DisconnectInsufficientState.Code, transport.disconnect.Code)
				case <-time.After(5 * time.Second):
					require.Fail(t, "client not disconnected")
				}
			case !tt.fails:
				select {
				case code := <-unsubscribed:
					require.Equal(t, UnsubscribeCodeInsufficient, code)
				case <-time.After(5 * time.Second):
					require.Fail(t, "client not resubscribed")
				}
			}
			for _, frame := range drainSink(sink) {
				require.NotContains(t, string(frame), "changed", "publication which doesn't fit the stream delivered")
			}
		})
	}
}

// The history read of a recovering subscribe knows no epoch yet (a lagging replica),
// and publications with the real epoch come before the sync point. They are merged,
// and the client takes their epoch. If they are from two epochs, the stream was reset
// meanwhile: the subscribe fails. If the stream is reset after the subscribe, the
// publications of the new epoch lead to insufficient state: they are not dropped as
// ones the client has.
func TestClientRecoveryEmptyEpochRead(t *testing.T) {
	for _, mode := range []string{"client_side", "connect"} {
		for _, variant := range []string{"one_epoch", "mixed", "reset_after"} {
			mixed := variant == "mixed"
			t.Run(mode+"_"+variant, func(t *testing.T) {
				ch := "empty_epoch_read"
				node, err := New(Config{LogLevel: LogLevelTrace, LogHandler: func(entry LogEntry) {}})
				require.NoError(t, err)
				memBroker, err := NewMemoryBroker(node, MemoryBrokerConfig{})
				require.NoError(t, err)
				broker := &faultyHistoryBroker{MemoryBroker: memBroker}
				var readDone atomic.Bool
				broker.history = func(channel string, opts HistoryOptions) ([]*Publication, StreamPosition, error) {
					if channel != ch || !readDone.CompareAndSwap(false, true) {
						return memBroker.History(context.Background(), channel, opts)
					}
					res, err := node.Publish(ch, []byte(`{"n":"buffered"}`), WithHistory(100, time.Minute))
					if err != nil {
						return nil, StreamPosition{}, err
					}
					if mixed {
						sp := StreamPosition{Offset: res.Offset + 1, Epoch: "another"}
						pub := &Publication{Offset: res.Offset + 1, Data: []byte(`{"n":"another"}`)}
						if err := node.hub.broadcastPublication(ch, sp, pub, nil, nil, ChannelBatchConfig{}); err != nil {
							return nil, StreamPosition{}, err
						}
					}
					return nil, StreamPosition{}, nil
				}
				node.SetBroker(broker)
				node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
					reply := ConnectReply{Credentials: &Credentials{UserID: "42"}}
					if mode == "connect" {
						reply.Subscriptions = map[string]SubscribeOptions{ch: {EnableRecovery: true}}
					}
					return reply, nil
				})
				unsubscribed := make(chan uint32, 1)
				node.OnConnect(func(c *Client) {
					c.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
						cb(SubscribeReply{Options: SubscribeOptions{EnableRecovery: true}}, nil)
					})
					c.OnUnsubscribe(func(e UnsubscribeEvent) {
						select {
						case unsubscribed <- e.Code:
						default:
						}
					})
				})
				require.NoError(t, node.Run())
				defer func() { _ = node.Shutdown(context.Background()) }()

				transport := newTestTransport(func() {})
				sink := make(chan []byte, 1024)
				transport.sink = sink
				client := newTestClientCustomTransport(t, context.Background(), node, transport, "42")
				req := &protocol.SubscribeRequest{Channel: ch, Recover: true}
				if mode == "connect" {
					err = client.connectCmd(&protocol.ConnectRequest{Subs: map[string]*protocol.SubscribeRequest{ch: req}},
						&protocol.Command{Id: 1}, time.Now(), testReplyWriterWrapper().rw)
					if mixed {
						var disconnect *Disconnect
						require.ErrorAs(t, err, &disconnect)
						require.Equal(t, DisconnectInsufficientState.Code, disconnect.Code)
						return
					}
					require.NoError(t, err)
				} else {
					connectClientV2(t, client)
					require.NoError(t, client.handleSubscribe(req, &protocol.Command{Id: 2}, time.Now(), testReplyWriterWrapper().rw))
					if mixed {
						select {
						case <-transport.closeCh:
							require.Equal(t, DisconnectInsufficientState.Code, transport.disconnect.Code)
						case <-time.After(5 * time.Second):
							require.Fail(t, "client not disconnected")
						}
						return
					}
				}
				require.True(t, readDone.Load())

				if variant == "reset_after" {
					// The stream is reset: the first publication of the new epoch
					// has the offset the client already is at.
					sp := StreamPosition{Offset: 1, Epoch: "reset"}
					pub := &Publication{Offset: 1, Data: []byte(`{"n":"reset"}`)}
					require.NoError(t, node.hub.broadcastPublication(ch, sp, pub, nil, nil, ChannelBatchConfig{}))
					if mode == "connect" {
						select {
						case <-transport.closeCh:
							require.Equal(t, DisconnectInsufficientState.Code, transport.disconnect.Code)
						case <-time.After(5 * time.Second):
							require.Fail(t, "client not disconnected")
						}
					} else {
						select {
						case code := <-unsubscribed:
							require.Equal(t, UnsubscribeCodeInsufficient, code)
						case <-time.After(5 * time.Second):
							require.Fail(t, "client not resubscribed")
						}
					}
					return
				}

				var epoch string
				for i := 0; i < 2; i++ {
					res, err := node.Publish(ch, []byte(fmt.Sprintf(`{"n":"live%d"}`, i)), WithHistory(100, time.Minute))
					require.NoError(t, err)
					epoch = res.Epoch
				}
				var got []string
				require.Eventually(t, func() bool {
					for _, frame := range drainSink(sink) {
						for _, n := range []string{"buffered", "live0", "live1"} {
							if strings.Contains(string(frame), `\"n\":\"`+n) || strings.Contains(string(frame), `"n":"`+n) {
								got = append(got, n)
							}
						}
					}
					return len(got) >= 3
				}, 2*time.Second, 10*time.Millisecond)
				require.Equal(t, []string{"buffered", "live0", "live1"}, got)
				select {
				case code := <-unsubscribed:
					require.Fail(t, "client unsubscribed", "code %d", code)
				default:
				}
				require.True(t, client.IsSubscribed(ch))
				client.mu.RLock()
				position := client.channels[ch].streamPosition
				client.mu.RUnlock()
				require.Equal(t, epoch, position.Epoch, "the client takes the epoch of the stream")
				require.Equal(t, uint64(3), position.Offset)
			})
		}
	}
}

// A publication without offset (published without history) into a channel which a
// client subscribes to with recovery can't be merged into the recovery: it is
// dropped before the sync point. After the sync point it is queued with the other
// publications and written after the subscribe result, so nothing of the channel
// comes before the result, and nothing which comes after the result is lost.
func TestClientRecoveryPublicationsWithoutOffsetDuringSubscribe(t *testing.T) {
	setIsInTest(t)

	for _, mode := range []string{"client_side", "connect", "server_subscribe"} {
		t.Run(mode, func(t *testing.T) {
			ch := testChannelRecoveryOrderingPrefix + "_without_offset_" + mode
			node, err := New(Config{LogLevel: LogLevelTrace, LogHandler: func(entry LogEntry) {}})
			require.NoError(t, err)
			publishWithoutOffset := func(n string) {
				res, err := node.Publish(ch, []byte(`{"n":"`+n+`"}`))
				require.NoError(t, err)
				require.Zero(t, res.Offset)
			}
			memBroker, err := NewMemoryBroker(node, MemoryBrokerConfig{})
			require.NoError(t, err)
			broker := &faultyHistoryBroker{MemoryBroker: memBroker}
			var armed atomic.Bool
			broker.history = func(channel string, opts HistoryOptions) ([]*Publication, StreamPosition, error) {
				pubs, sp, err := memBroker.History(context.Background(), channel, opts)
				if channel == ch && armed.CompareAndSwap(true, false) {
					publishWithoutOffset("before_sync_point")
				}
				return pubs, sp, err
			}
			node.SetBroker(broker)
			setTestAtSyncPoint(t, func(channel string) {
				if channel == ch {
					publishWithoutOffset("at_sync_point")
				}
			})
			node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
				reply := ConnectReply{Credentials: &Credentials{UserID: "42"}}
				if mode == "connect" {
					reply.Subscriptions = map[string]SubscribeOptions{ch: {EnableRecovery: true}}
				}
				return reply, nil
			})
			node.OnConnect(func(c *Client) {
				c.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
					cb(SubscribeReply{Options: SubscribeOptions{EnableRecovery: true}}, nil)
				})
			})
			require.NoError(t, node.Run())
			defer func() { _ = node.Shutdown(context.Background()) }()
			res, err := node.Publish(ch, []byte(`{"n":"history"}`), WithHistory(100, time.Minute))
			require.NoError(t, err)

			transport := newTestTransport(func() {})
			sink := make(chan []byte, 1024)
			transport.sink = sink
			client := newTestClientCustomTransport(t, context.Background(), node, transport, "42")
			req := &protocol.SubscribeRequest{Channel: ch, Recover: true, Offset: res.Offset, Epoch: res.Epoch}
			if mode != "connect" {
				connectClientV2(t, client)
				drainSink(sink)
			}
			armed.Store(true)
			switch mode {
			case "client_side":
				require.NoError(t, client.handleSubscribe(req, &protocol.Command{Id: 2}, time.Now(), testReplyWriterWrapper().rw))
			case "connect":
				require.NoError(t, client.connectCmd(&protocol.ConnectRequest{Subs: map[string]*protocol.SubscribeRequest{ch: req}},
					&protocol.Command{Id: 1}, time.Now(), testReplyWriterWrapper().rw))
			case "server_subscribe":
				require.NoError(t, client.Subscribe(ch, WithRecovery(true), WithRecoverSince(&res.StreamPosition)))
			}
			require.False(t, armed.Load())
			publishWithoutOffset("after_subscribe")

			// What the client gets for the channel, in order.
			var got []string
			require.Eventually(t, func() bool {
				for _, frame := range drainSink(sink) {
					decoder := newReplyDecoder(protocol.TypeJSON, frame)
					for {
						reply, err := decoder.Decode()
						if errors.Is(err, io.EOF) {
							break
						}
						require.NoError(t, err)
						switch {
						case reply.Subscribe != nil,
							reply.Connect != nil && reply.Connect.Subs[ch] != nil,
							reply.Push != nil && reply.Push.Channel == ch && reply.Push.Subscribe != nil:
							got = append(got, "result")
						case reply.Push != nil && reply.Push.Pub != nil:
							got = append(got, string(reply.Push.Pub.Data))
						}
					}
				}
				return slices.Contains(got, `{"n":"after_subscribe"}`)
			}, 2*time.Second, 10*time.Millisecond)
			require.Equal(t, []string{"result", `{"n":"at_sync_point"}`, `{"n":"after_subscribe"}`}, got)
			require.True(t, client.IsSubscribed(ch))
		})
	}
}

// subscribeHookMapBroker runs onSubscribe when the node subscribes to a map channel.
type subscribeHookMapBroker struct {
	*MemoryMapBroker
	onSubscribe func(channels ...string)
}

func (b *subscribeHookMapBroker) Subscribe(channels ...string) error {
	if b.onSubscribe != nil {
		b.onSubscribe(channels...)
	}
	return b.MemoryMapBroker.Subscribe(channels...)
}

// Publications into an ephemeral (streamless) map channel have no offset, so there
// is nothing to sync them with. They must not reach the client before its subscribe
// result (clients drop them then), and must not be lost: the client has no stream
// to recover an update it missed. They are queued from before the subscription is in
// the hub and written after the result, in order.
func TestClientMapEphemeralQueuesPublicationsDuringSubscribe(t *testing.T) {
	setIsInTest(t)
	for _, route := range []string{"live", "state_then_live"} {
		t.Run(route, func(t *testing.T) {
			testMapEphemeralQueuesPublicationsDuringSubscribe(t, route)
		})
	}
}

func testMapEphemeralQueuesPublicationsDuringSubscribe(t *testing.T, route string) {
	ch := testChannelRecoveryOrderingPrefix + "_ephemeral_" + route
	node, err := New(Config{
		LogLevel:   LogLevelTrace,
		LogHandler: func(entry LogEntry) {},
		Map: MapConfig{
			GetMapChannelOptions: func(channel string) MapChannelOptions {
				return MapChannelOptions{Mode: MapModeEphemeral, KeyTTL: time.Minute, MinPageSize: 1}
			},
		},
	})
	require.NoError(t, err)
	memMapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	publish := func(n string) {
		_, err := node.MapPublish(context.Background(), ch, "key-"+n, MapPublishOptions{Data: []byte(`{"n":"` + n + `"}`)})
		require.NoError(t, err)
	}
	var armed atomic.Bool
	node.SetMapBroker(&subscribeHookMapBroker{MemoryMapBroker: memMapBroker, onSubscribe: func(channels ...string) {
		// The subscription is in the hub already, before its sync point.
		if slices.Contains(channels, ch) && armed.CompareAndSwap(true, false) {
			publish("collected")
		}
	}})
	node.OnConnect(func(c *Client) {
		c.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{Type: SubscriptionTypeMap}}, nil)
		})
	})
	require.NoError(t, node.Run())
	defer func() { _ = node.Shutdown(context.Background()) }()

	transport := newTestTransport(func() {})
	sink := make(chan []byte, 1024)
	transport.sink = sink
	client := newTestConnectedClientWithTransport(t, context.Background(), node, transport, "42")
	drainSink(sink)
	afterCommit := func(channel string) {
		if channel == ch {
			publish("during") // After the commit, before the reply.
		}
	}
	testAfterMapCommit.Store(&afterCommit)
	addCleanup(t, func() { testAfterMapCommit.Store(nil) })

	armed.Store(true)
	req := &protocol.SubscribeRequest{Channel: ch, Type: int32(SubscriptionTypeMap), Phase: MapPhaseLive}
	if route == "state_then_live" {
		// A single page of state, which goes LIVE right away.
		req.Phase, req.Limit = MapPhaseState, 100
	}
	require.NoError(t, client.handleSubscribe(req, &protocol.Command{Id: 2}, time.Now(), testReplyWriterWrapper().rw))
	require.False(t, armed.Load())
	publish("after")

	// What the client gets for the channel, in order.
	var got []string
	require.Eventually(t, func() bool {
		for _, frame := range drainSink(sink) {
			decoder := newReplyDecoder(protocol.TypeJSON, frame)
			for {
				reply, err := decoder.Decode()
				if errors.Is(err, io.EOF) {
					break
				}
				require.NoError(t, err)
				switch {
				case reply.Id == 2 && reply.Subscribe != nil:
					got = append(got, "result")
					for _, pub := range reply.Subscribe.Publications {
						got = append(got, "result:"+string(pub.Data))
					}
				case reply.Push != nil && reply.Push.Channel == ch && reply.Push.Pub != nil:
					got = append(got, string(reply.Push.Pub.Data))
				}
			}
		}
		return slices.Contains(got, `{"n":"after"}`)
	}, 2*time.Second, 10*time.Millisecond)
	require.Equal(t, []string{"result", `{"n":"collected"}`, `{"n":"during"}`, `{"n":"after"}`}, got)
}

// holdJoinBroker is a presence manager which holds a presence add that may
// publish a join until released, and records the order of joins and leaves
// it published.
type holdJoinBroker struct {
	*MemoryPresenceManager
	joinEntered chan struct{}
	releaseJoin chan struct{}

	mu     sync.Mutex
	events []string
}

func (b *holdJoinBroker) AddPresence(ctx context.Context, ch string, info *ClientInfo, opts AddPresenceOptions) (AddPresenceResult, error) {
	if opts.EmitJoin {
		b.joinEntered <- struct{}{}
		<-b.releaseJoin
	}
	return b.MemoryPresenceManager.AddPresence(ctx, ch, info, opts)
}

func (b *holdJoinBroker) RegisterEventHandler(h PresenceEventHandler) error {
	return b.MemoryPresenceManager.RegisterEventHandler(&eventRecorder{h: h, mu: &b.mu, events: &b.events})
}

// eventRecorder records join/leave as a presence manager delivers them.
type eventRecorder struct {
	h      PresenceEventHandler
	mu     *sync.Mutex
	events *[]string
}

func (r *eventRecorder) HandleJoin(ch string, info *ClientInfo) error {
	r.mu.Lock()
	*r.events = append(*r.events, "join")
	r.mu.Unlock()
	return r.h.HandleJoin(ch, info)
}

func (r *eventRecorder) HandleLeave(ch string, info *ClientInfo) error {
	r.mu.Lock()
	*r.events = append(*r.events, "leave")
	r.mu.Unlock()
	return r.h.HandleLeave(ch, info)
}

func (b *holdJoinBroker) recorded() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.events...)
}

func newHoldJoinNode(t *testing.T) (*Node, *holdJoinBroker) {
	t.Helper()
	node, err := New(Config{
		LogLevel:   LogLevelError,
		LogHandler: func(entry LogEntry) {},
		Map: MapConfig{
			GetMapChannelOptions: func(channel string) MapChannelOptions {
				return MapChannelOptions{Mode: MapModeEphemeral, KeyTTL: time.Minute, MinPageSize: 1}
			},
		},
		SharedPoll: SharedPollConfig{
			GetSharedPollChannelOptions: func(channel string) (SharedPollChannelOptions, bool) {
				return SharedPollChannelOptions{RefreshInterval: time.Second, RefreshBatchSize: 100, MaxKeysPerConnection: 100}, strings.HasPrefix(channel, "sp:")
			},
		},
	})
	require.NoError(t, err)
	memPresence, err := NewMemoryPresenceManager(node, MemoryPresenceManagerConfig{})
	require.NoError(t, err)
	broker := &holdJoinBroker{
		MemoryPresenceManager: memPresence,
		joinEntered:           make(chan struct{}, 1),
		releaseJoin:           make(chan struct{}),
	}
	node.SetPresenceManager(broker)
	mapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	require.NoError(t, mapBroker.RegisterEventHandler(nil))
	node.SetMapBroker(mapBroker)
	node.OnSharedPoll(func(ctx context.Context, event SharedPollEvent) (SharedPollResult, error) {
		return SharedPollResult{}, nil
	})
	require.NoError(t, node.Run())
	addCleanup(t, func() { _ = node.Shutdown(context.Background()) })
	return node, broker
}

// An unsubscribe which comes after the subscription went live but before its
// join was published publishes the leave after the join, and removes the
// presence and map client presence the subscribe added, for every way of
// subscribing. A stream subscription with presence publishes its join with
// the presence add before it goes live (see
// TestJoinLeaveOrder_UnsubscribeDuringPresenceAdd): the stream cases here are
// join/leave without presence, whose join comes after.
func TestJoinLeaveOrder_UnsubscribeBeforeJoinPublished(t *testing.T) {
	t.Parallel()

	const channel = "join_leave_order"
	presenceOptions := SubscribeOptions{EmitJoinLeave: true, EmitPresence: true}
	joinOnlyOptions := SubscribeOptions{EmitJoinLeave: true}
	optionsFor := func(name string) SubscribeOptions {
		switch name {
		case "connect", "client", "server_side":
			return joinOnlyOptions
		}
		return presenceOptions
	}

	testCases := []struct {
		name      string
		subscribe func(t *testing.T, client *Client)
	}{
		{"connect", func(t *testing.T, client *Client) {
			connectClientV2(t, client)
		}},
		{"client", func(t *testing.T, client *Client) {
			rwWrapper := testReplyWriterWrapper()
			require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{Channel: channel}, &protocol.Command{Id: 1}, time.Now(), rwWrapper.rw))
		}},
		{"server_side", func(t *testing.T, client *Client) {
			require.NoError(t, client.Subscribe(channel, WithEmitJoinLeave(true), func(o *SubscribeOptions) {
				o.MapClientPresenceChannel = "clients:" + channel
			}))
		}},
		{"map", func(t *testing.T, client *Client) {
			rwWrapper := testReplyWriterWrapper()
			require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{
				Channel: channel,
				Type:    int32(SubscriptionTypeMap),
				Phase:   MapPhaseState,
				Limit:   100,
			}, &protocol.Command{Id: 1}, time.Now(), rwWrapper.rw))
		}},
		{"shared_poll", func(t *testing.T, client *Client) {
			rwWrapper := testReplyWriterWrapper()
			require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{
				Channel: "sp:" + channel,
				Type:    int32(SubscriptionTypeSharedPoll),
			}, &protocol.Command{Id: 1}, time.Now(), rwWrapper.rw))
		}},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			node, broker := newHoldJoinNode(t)
			node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
				if tc.name != "connect" {
					return ConnectReply{}, nil
				}
				opts := optionsFor(tc.name)
				opts.MapClientPresenceChannel = "clients:" + channel
				return ConnectReply{Subscriptions: map[string]SubscribeOptions{channel: opts}}, nil
			})
			node.OnConnect(func(client *Client) {
				client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
					opts := optionsFor(tc.name)
					opts.Type = e.Type
					opts.MapClientPresenceChannel = "clients:" + e.Channel
					cb(SubscribeReply{Options: opts}, nil)
				})
			})
			ch := channel
			if tc.name == "shared_poll" {
				ch = "sp:" + channel
			}
			client := newTestClientV2(t, node, "user1")
			if tc.name != "connect" {
				connectClientV2(t, client)
			}

			subscribed := make(chan struct{})
			go func() {
				defer close(subscribed)
				tc.subscribe(t, client)
			}()

			select {
			case <-broker.joinEntered:
			case <-time.After(5 * time.Second):
				require.Fail(t, "join not published")
			}
			// The subscription is live, its join is not published yet. A map
			// unsubscribe waits for the subscribe in progress, the others don't.
			require.True(t, client.IsSubscribed(ch))
			unsubscribed := make(chan struct{})
			go func() {
				defer close(unsubscribed)
				client.Unsubscribe(ch)
			}()
			select {
			case <-unsubscribed:
			case <-time.After(100 * time.Millisecond):
			}
			require.Empty(t, broker.recorded(), "leave published before join")

			close(broker.releaseJoin)
			<-subscribed
			<-unsubscribed
			require.Equal(t, []string{"join", "leave"}, broker.recorded())
			presence, err := node.Presence(ch, PresenceOptions{})
			require.NoError(t, err)
			require.Empty(t, presenceByClient(presence))
			clients, err := node.MapStateRead(context.Background(), "clients:"+ch, MapReadStateOptions{Limit: -1})
			require.NoError(t, err)
			require.Empty(t, clients.Publications, "map client presence left behind")
		})
	}
}

// A stream subscription with presence and join/leave publishes its join with
// the presence add, before it goes live: an unsubscribe which comes meanwhile
// waits for the subscribe, then removes the presence with the leave, after the
// join.
func TestJoinLeaveOrder_UnsubscribeDuringPresenceAdd(t *testing.T) {
	t.Parallel()
	const channel = "join_leave_presence_add"
	for name, subscribe := range map[string]func(t *testing.T, client *Client){
		"client": func(t *testing.T, client *Client) {
			rwWrapper := testReplyWriterWrapper()
			require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{Channel: channel}, &protocol.Command{Id: 1}, time.Now(), rwWrapper.rw))
		},
		"server_side": func(t *testing.T, client *Client) {
			require.NoError(t, client.Subscribe(channel, WithEmitJoinLeave(true), WithEmitPresence(true)))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			node, broker := newHoldJoinNode(t)
			node.OnConnect(func(client *Client) {
				client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
					cb(SubscribeReply{Options: SubscribeOptions{EmitJoinLeave: true, EmitPresence: true}}, nil)
				})
			})
			client := newTestConnectedClientV2(t, node, "user1")

			subscribed := make(chan struct{})
			go func() {
				defer close(subscribed)
				subscribe(t, client)
			}()
			<-broker.joinEntered
			require.False(t, client.IsSubscribed(channel), "live before its presence add")
			unsubscribed := make(chan struct{})
			go func() {
				defer close(unsubscribed)
				client.Unsubscribe(channel)
			}()
			select {
			case <-unsubscribed:
			case <-time.After(100 * time.Millisecond):
			}
			require.Empty(t, broker.recorded(), "leave published before join")

			close(broker.releaseJoin)
			<-subscribed
			<-unsubscribed
			require.Eventually(t, func() bool {
				return slices.Equal([]string{"join", "leave"}, broker.recorded())
			}, 5*time.Second, time.Millisecond)
			presence, err := node.Presence(channel, PresenceOptions{})
			require.NoError(t, err)
			require.Empty(t, presenceByClient(presence))
		})
	}
}

// noSubscribePushTransport is a test transport with the subscribe push disabled.
type noSubscribePushTransport struct {
	*testTransport
}

func (t *noSubscribePushTransport) DisabledPushFlags() uint64 {
	return t.testTransport.DisabledPushFlags() | PushFlagSubscribe
}

// A server-side subscription which is committed publishes its join, as it
// publishes its leave when it ends: also when its subscribe push overflows the
// client queue (the client is closed after the commit) and when the transport
// disables the subscribe push.
func TestJoinLeaveOrder_ServerSideSubscribeWithoutPush(t *testing.T) {
	t.Parallel()

	for _, name := range []string{"queue_overflow", "push_disabled"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			node, err := New(Config{
				LogLevel:           LogLevelError,
				LogHandler:         func(entry LogEntry) {},
				ClientQueueMaxSize: 1000,
			})
			require.NoError(t, err)
			memPresence, err := NewMemoryPresenceManager(node, MemoryPresenceManagerConfig{})
			require.NoError(t, err)
			broker := &holdJoinBroker{
				MemoryPresenceManager: memPresence,
				joinEntered:           make(chan struct{}, 1),
				releaseJoin:           make(chan struct{}),
			}
			close(broker.releaseJoin)
			node.SetPresenceManager(broker)
			require.NoError(t, node.Run())
			addCleanup(t, func() { _ = node.Shutdown(context.Background()) })

			ctx, cancelFn := context.WithCancel(context.Background())
			transport := newTestTransport(cancelFn)
			transport.setProtocolVersion(ProtocolVersion2)
			var tr Transport = transport
			subscribeOpts := []SubscribeOption{WithEmitJoinLeave(true), WithEmitPresence(true)}
			if name == "push_disabled" {
				tr = &noSubscribePushTransport{testTransport: transport}
			} else {
				// The push alone is over ClientQueueMaxSize.
				subscribeOpts = append(subscribeOpts, WithSubscribeData([]byte(`"`+strings.Repeat("x", 2000)+`"`)))
			}
			client := newTestConnectedClientWithTransport(t, ctx, node, tr, "user1")

			err = client.Subscribe("ch", subscribeOpts...)
			if name == "push_disabled" {
				require.NoError(t, err)
				require.Equal(t, []string{"join"}, broker.recorded())
				client.Unsubscribe("ch")
			} else {
				require.Error(t, err)
			}
			require.Eventually(t, func() bool {
				return len(broker.recorded()) == 2
			}, 5*time.Second, 10*time.Millisecond)
			require.Equal(t, []string{"join", "leave"}, broker.recorded())
			presence, err := node.Presence("ch", PresenceOptions{})
			require.NoError(t, err)
			require.Empty(t, presenceByClient(presence))
		})
	}
}

// Without a concurrent unsubscribe the leave comes when the subscription ends.
func TestJoinLeaveOrder_UnsubscribeAfterJoin(t *testing.T) {
	t.Parallel()
	node, broker := newHoldJoinNode(t)
	close(broker.releaseJoin)
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{EmitJoinLeave: true, EmitPresence: true}}, nil)
		})
	})
	client := newTestConnectedClientV2(t, node, "user1")
	subscribeClientV2(t, client, "ch")
	<-broker.joinEntered
	require.Equal(t, []string{"join"}, broker.recorded())

	client.Unsubscribe("ch")
	require.Equal(t, []string{"join", "leave"}, broker.recorded())
	presence, err := node.Presence("ch", PresenceOptions{})
	require.NoError(t, err)
	require.Empty(t, presenceByClient(presence))
}

// A subscribe to the channel which comes while the presence removal and leave
// of the previous subscription wait for its join waits for them: otherwise they
// would remove the new subscription's presence and publish a leave after its
// join.
func TestJoinLeaveOrder_ResubscribeWaitsForDeferredLeave(t *testing.T) {
	t.Parallel()

	const channel = "join_leave_resubscribe"
	clientSubscribe := func(t *testing.T, client *Client) {
		rwWrapper := testReplyWriterWrapper()
		require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{Channel: channel}, &protocol.Command{Id: 1}, time.Now(), rwWrapper.rw))
		require.Len(t, rwWrapper.replies, 1)
		require.Nil(t, rwWrapper.replies[0].Error)
	}
	// Join/leave without presence: its join is published after the
	// subscription went live (with presence it is published before).
	serverSubscribe := func(t *testing.T, client *Client) {
		require.NoError(t, client.Subscribe(channel, WithEmitJoinLeave(true)))
	}

	for name, subscribe := range map[string]func(t *testing.T, client *Client){
		"client":      clientSubscribe,
		"server_side": serverSubscribe,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			node, broker := newHoldJoinNode(t)
			node.OnConnect(func(client *Client) {
				client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
					cb(SubscribeReply{Options: SubscribeOptions{EmitJoinLeave: true}}, nil)
				})
			})
			client := newTestConnectedClientV2(t, node, "user1")

			subscribed := make(chan struct{})
			go func() {
				defer close(subscribed)
				subscribe(t, client)
			}()
			<-broker.joinEntered
			client.Unsubscribe(channel)

			resubscribed := make(chan struct{})
			go func() {
				defer close(resubscribed)
				subscribe(t, client)
			}()
			select {
			case <-resubscribed:
				require.Fail(t, "resubscribe did not wait for the deferred leave")
			case <-time.After(100 * time.Millisecond):
			}

			close(broker.releaseJoin)
			<-subscribed
			<-resubscribed
			require.Equal(t, []string{"join", "leave", "join"}, broker.recorded())
			require.True(t, client.IsSubscribed(channel))
		})
	}
}

// DisconnectHandler comes after the leave which an unsubscribe left to the
// subscribe still publishing the join (join/leave without presence: with
// presence the join is published before the subscription goes live).
func TestJoinLeaveOrder_DisconnectAfterDeferredLeave(t *testing.T) {
	t.Parallel()
	node, broker := newHoldJoinNode(t)
	disconnected := make(chan []string, 1)
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{EmitJoinLeave: true}}, nil)
		})
		client.OnDisconnect(func(e DisconnectEvent) {
			disconnected <- broker.recorded()
		})
	})
	client := newTestConnectedClientV2(t, node, "user1")

	subscribed := make(chan struct{})
	go func() {
		defer close(subscribed)
		require.NoError(t, client.Subscribe("ch", WithEmitJoinLeave(true)))
	}()
	<-broker.joinEntered
	go func() { _ = client.close(DisconnectForceNoReconnect) }()
	select {
	case <-disconnected:
		require.Fail(t, "DisconnectHandler called before the deferred leave")
	case <-time.After(100 * time.Millisecond):
	}
	close(broker.releaseJoin)
	<-subscribed
	select {
	case events := <-disconnected:
		require.Equal(t, []string{"join", "leave"}, events)
	case <-time.After(5 * time.Second):
		require.Fail(t, "DisconnectHandler not called")
	}
}

// holdLeaveBroker is a presence manager which holds the first removal that may
// publish a leave until released, and records the order of joins and leaves.
type holdLeaveBroker struct {
	*MemoryPresenceManager
	once         sync.Once
	leaveEntered chan struct{}
	releaseLeave chan struct{}

	mu     sync.Mutex
	events []string
}

func (b *holdLeaveBroker) RegisterEventHandler(h PresenceEventHandler) error {
	return b.MemoryPresenceManager.RegisterEventHandler(&eventRecorder{h: h, mu: &b.mu, events: &b.events})
}

func (b *holdLeaveBroker) RemovePresence(ctx context.Context, ch string, info *ClientInfo, opts RemovePresenceOptions) (RemovePresenceResult, error) {
	if opts.EmitLeave {
		first := false
		b.once.Do(func() { first = true })
		if first {
			close(b.leaveEntered)
			<-b.releaseLeave
		}
	}
	return b.MemoryPresenceManager.RemovePresence(ctx, ch, info, opts)
}

// A subscribe to the channel which comes while the unsubscribe still removes
// presence and publishes the leave waits for them.
func TestJoinLeaveOrder_ResubscribeWaitsForLeave(t *testing.T) {
	t.Parallel()
	node, err := New(Config{LogLevel: LogLevelError, LogHandler: func(entry LogEntry) {}})
	require.NoError(t, err)
	memPresence, err := NewMemoryPresenceManager(node, MemoryPresenceManagerConfig{})
	require.NoError(t, err)
	broker := &holdLeaveBroker{MemoryPresenceManager: memPresence, leaveEntered: make(chan struct{}), releaseLeave: make(chan struct{})}
	node.SetPresenceManager(broker)
	require.NoError(t, node.Run())
	addCleanup(t, func() { _ = node.Shutdown(context.Background()) })
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(broker.releaseLeave) }) }
	addCleanup(t, release)

	client := newTestConnectedClientV2(t, node, "user1")
	opts := []SubscribeOption{WithEmitJoinLeave(true), WithEmitPresence(true)}
	require.NoError(t, client.Subscribe("ch", opts...))

	unsubscribed := make(chan struct{})
	go func() {
		defer close(unsubscribed)
		client.Unsubscribe("ch")
	}()
	<-broker.leaveEntered
	resubscribed := make(chan error, 1)
	go func() { resubscribed <- client.Subscribe("ch", opts...) }()
	select {
	case <-resubscribed:
		require.Fail(t, "resubscribe did not wait for the leave")
	case <-time.After(100 * time.Millisecond):
	}
	release()
	<-unsubscribed
	require.NoError(t, <-resubscribed)

	broker.mu.Lock()
	events := append([]string(nil), broker.events...)
	broker.mu.Unlock()
	require.Equal(t, []string{"join", "leave", "join"}, events)
	presence, err := node.Presence("ch", PresenceOptions{})
	require.NoError(t, err)
	require.Len(t, presenceByClient(presence), 1)
}

// holdAddPresenceManager holds the next AddPresence, once armed, until released.
type holdAddPresenceManager struct {
	PresenceManager
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (p *holdAddPresenceManager) AddPresence(ctx context.Context, ch string, info *ClientInfo, opts AddPresenceOptions) (AddPresenceResult, error) {
	if p.armed.CompareAndSwap(true, false) {
		close(p.entered)
		<-p.release
	}
	return p.PresenceManager.AddPresence(ctx, ch, info, opts)
}

// joinLeaveEventsManager is a memory presence manager which records the order
// of joins and leaves.
type joinLeaveEventsManager struct {
	*MemoryPresenceManager
	mu     sync.Mutex
	events []string
}

func (m *joinLeaveEventsManager) RegisterEventHandler(h PresenceEventHandler) error {
	return m.MemoryPresenceManager.RegisterEventHandler(&eventRecorder{h: h, mu: &m.mu, events: &m.events})
}

func (m *joinLeaveEventsManager) recorded() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.events...)
}

// An unsubscribe while a presence tick's add is in flight hands its presence
// removal and leave to the tick, which does them after the add: the add only
// touches the entry, it does not add it back with a join for the ended
// subscription. A resubscribe meanwhile waits for them, whatever its options.
func TestJoinLeaveOrder_UnsubscribeDuringPresenceTickAdd(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		resubscribe  []SubscribeOption // nil: no resubscribe.
		wantEvents   []string
		wantPresence bool
	}{
		{"no resubscribe", nil, []string{"join", "leave"}, false},
		{"presence and join/leave", []SubscribeOption{WithEmitPresence(true), WithEmitJoinLeave(true)}, []string{"join", "leave", "join"}, true},
		{"join/leave only", []SubscribeOption{WithEmitJoinLeave(true)}, []string{"join", "leave", "join"}, false},
		{"presence only", []SubscribeOption{WithEmitPresence(true)}, []string{"join", "leave"}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			node, err := New(Config{LogLevel: LogLevelError, LogHandler: func(entry LogEntry) {}})
			require.NoError(t, err)
			memPresence, err := NewMemoryPresenceManager(node, MemoryPresenceManagerConfig{})
			require.NoError(t, err)
			events := &joinLeaveEventsManager{MemoryPresenceManager: memPresence}
			presenceManager := &holdAddPresenceManager{PresenceManager: events, entered: make(chan struct{}), release: make(chan struct{})}
			node.SetPresenceManager(presenceManager)
			node.OnConnect(func(client *Client) {})
			require.NoError(t, node.Run())
			addCleanup(t, func() { _ = node.Shutdown(context.Background()) })

			client := newTestConnectedClientV2(t, node, "user1")
			require.NoError(t, client.Subscribe("ch", WithEmitPresence(true), WithEmitJoinLeave(true)))

			presenceManager.armed.Store(true)
			tickDone := make(chan struct{})
			go func() {
				defer close(tickDone)
				client.updatePresence()
			}()
			<-presenceManager.entered // The tick's add is in flight.
			client.Unsubscribe("ch")

			var resubscribed chan error
			if tt.resubscribe != nil {
				resubscribed = make(chan error, 1)
				go func() { resubscribed <- client.Subscribe("ch", tt.resubscribe...) }()
				select {
				case <-resubscribed:
					require.Fail(t, "resubscribe did not wait for the tick's presence removal")
				case <-time.After(100 * time.Millisecond):
				}
			}
			close(presenceManager.release)
			<-tickDone
			if resubscribed != nil {
				require.NoError(t, <-resubscribed)
			}

			require.Equal(t, tt.wantEvents, events.recorded())
			presence, err := node.Presence("ch", PresenceOptions{})
			require.NoError(t, err)
			_, present := presenceByClient(presence)[client.ID()]
			require.Equal(t, tt.wantPresence, present)
		})
	}
}

// slowPresenceMapBroker delays MapPublish to map client presence channels.
type slowPresenceMapBroker struct {
	*MemoryMapBroker
	delay time.Duration
}

func (b *slowPresenceMapBroker) Publish(ctx context.Context, ch string, key string, opts MapPublishOptions) (MapUpdateResult, error) {
	if strings.HasPrefix(ch, "clients:") {
		time.Sleep(b.delay)
	}
	return b.MemoryMapBroker.Publish(ctx, ch, key, opts)
}

// close() which stops waiting for a map go-live still adding presence (past
// subscribeInProgressTimeout) removes the subscription the go-live committed:
// nothing would remove it later.
func TestJoinLeaveOrder_CloseDuringSlowMapGoLive(t *testing.T) {
	t.Parallel()
	node, err := New(Config{
		LogLevel:   LogLevelError,
		LogHandler: func(entry LogEntry) {},
		Map: MapConfig{GetMapChannelOptions: func(string) MapChannelOptions {
			return MapChannelOptions{Mode: MapModeEphemeral, KeyTTL: time.Minute}
		}},
	})
	require.NoError(t, err)
	mapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	require.NoError(t, mapBroker.RegisterEventHandler(nil))
	addCleanup(t, func() { _ = mapBroker.Close(context.Background()) })
	node.SetMapBroker(&slowPresenceMapBroker{MemoryMapBroker: mapBroker, delay: subscribeInProgressTimeout.get() + 500*time.Millisecond})
	unsubscribed := make(chan UnsubscribeEvent, 1)
	disconnected := make(chan struct{})
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{Type: SubscriptionTypeMap, EmitJoinLeave: true, MapClientPresenceChannel: "clients:" + e.Channel}}, nil)
		})
		client.OnUnsubscribe(func(e UnsubscribeEvent) {
			unsubscribed <- e
		})
		client.OnDisconnect(func(e DisconnectEvent) {
			close(disconnected)
		})
	})
	require.NoError(t, node.Run())
	addCleanup(t, func() { _ = node.Shutdown(context.Background()) })
	_, err = mapBroker.Publish(context.Background(), "ch", "key1", MapPublishOptions{Data: []byte(`{}`)})
	require.NoError(t, err)

	client := newTestConnectedClientV2(t, node, "user1")
	subscribed := make(chan struct{})
	go func() {
		defer close(subscribed)
		rwWrapper := testReplyWriterWrapper()
		_ = client.handleSubscribe(&protocol.SubscribeRequest{
			Channel: "ch",
			Type:    int32(SubscriptionTypeMap),
			Phase:   MapPhaseState,
			Limit:   100,
		}, &protocol.Command{Id: 1}, time.Now(), rwWrapper.rw)
	}()
	require.Eventually(t, func() bool { return client.IsSubscribed("ch") }, 2*time.Second, 5*time.Millisecond)
	require.NoError(t, client.close(DisconnectForceNoReconnect))
	<-subscribed
	select {
	case <-disconnected:
	case <-time.After(5 * time.Second):
		require.Fail(t, "DisconnectHandler not called")
	}

	select {
	case e := <-unsubscribed:
		require.True(t, e.Subscribed)
	default:
		require.Fail(t, "UnsubscribeHandler not called")
	}
	require.Zero(t, node.hub.NumSubscribers("ch"))
	require.False(t, client.IsSubscribed("ch"))
	clients, err := node.MapStateRead(context.Background(), "clients:ch", MapReadStateOptions{Limit: -1})
	require.NoError(t, err)
	require.Empty(t, clients.Publications)
}

// lateApplyPresenceMapBroker returns from a MapPublish to a map client presence
// channel when ctx is canceled, but applies it after a delay anyway, as a remote
// broker which already got the command does.
type lateApplyPresenceMapBroker struct {
	*MemoryMapBroker
	delay   time.Duration
	entered chan struct{}
	applied chan struct{}
}

func (b *lateApplyPresenceMapBroker) Publish(ctx context.Context, ch string, key string, opts MapPublishOptions) (MapUpdateResult, error) {
	if !strings.HasPrefix(ch, "clients:") {
		return b.MemoryMapBroker.Publish(ctx, ch, key, opts)
	}
	done := make(chan struct{})
	var res MapUpdateResult
	var err error
	go func() {
		defer close(done)
		time.Sleep(b.delay)
		res, err = b.MemoryMapBroker.Publish(context.Background(), ch, key, opts)
		close(b.applied)
	}()
	close(b.entered)
	select {
	case <-done:
		return res, err
	case <-ctx.Done():
		return MapUpdateResult{}, ctx.Err()
	}
}

// A map client presence add in progress when the client closes completes
// before the presence removal: a canceled add applied by the broker later
// would leave the entry behind.
func TestJoinLeaveOrder_CloseDuringMapClientPresenceAdd(t *testing.T) {
	t.Parallel()
	node, err := New(Config{
		LogLevel:   LogLevelError,
		LogHandler: func(entry LogEntry) {},
		Map: MapConfig{GetMapChannelOptions: func(string) MapChannelOptions {
			return MapChannelOptions{Mode: MapModeEphemeral, KeyTTL: time.Minute}
		}},
	})
	require.NoError(t, err)
	mapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	require.NoError(t, mapBroker.RegisterEventHandler(nil))
	addCleanup(t, func() { _ = mapBroker.Close(context.Background()) })
	broker := &lateApplyPresenceMapBroker{MemoryMapBroker: mapBroker, delay: 200 * time.Millisecond, entered: make(chan struct{}), applied: make(chan struct{})}
	node.SetMapBroker(broker)
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{MapClientPresenceChannel: "clients:" + e.Channel}}, nil)
		})
	})
	require.NoError(t, node.Run())
	addCleanup(t, func() { _ = node.Shutdown(context.Background()) })

	ctx, cancel := context.WithCancel(context.Background())
	transport := newTestTransport(cancel)
	client := newTestConnectedClientWithTransport(t, ctx, node, transport, "user1")
	subscribed := make(chan struct{})
	go func() {
		defer close(subscribed)
		rwWrapper := testReplyWriterWrapper()
		_ = client.handleSubscribe(&protocol.SubscribeRequest{Channel: "ch"}, &protocol.Command{Id: 1}, time.Now(), rwWrapper.rw)
	}()
	<-broker.entered
	cancel() // The connection is gone, as when a transport closes.
	require.NoError(t, client.close(DisconnectForceNoReconnect))
	<-subscribed
	<-broker.applied

	clients, err := node.MapStateRead(context.Background(), "clients:ch", MapReadStateOptions{Limit: -1})
	require.NoError(t, err)
	require.Empty(t, clients.Publications, "map client presence left behind")
}

// holdPresenceManager holds the next AddPresence or RemovePresence, once armed,
// until released.
type holdPresenceManager struct {
	PresenceManager
	holdAdd, holdRemove atomic.Bool
	entered             chan string
	release             chan struct{}
}

func (p *holdPresenceManager) AddPresence(ctx context.Context, ch string, info *ClientInfo, opts AddPresenceOptions) (AddPresenceResult, error) {
	if p.holdAdd.CompareAndSwap(true, false) {
		p.entered <- "add"
		<-p.release
	}
	return p.PresenceManager.AddPresence(ctx, ch, info, opts)
}

func (p *holdPresenceManager) RemovePresence(ctx context.Context, ch string, info *ClientInfo, opts RemovePresenceOptions) (RemovePresenceResult, error) {
	if p.holdRemove.CompareAndSwap(true, false) {
		p.entered <- "remove"
		<-p.release
	}
	return p.PresenceManager.RemovePresence(ctx, ch, info, opts)
}

// An unsubscribe while a presence tick's add is in flight hands its presence
// removal to the tick. A resubscribe to the channel meanwhile waits for that
// removal, so it does not remove the new subscription's presence.
func TestJoinLeaveOrder_ResubscribeWaitsForTickPresenceRemoval(t *testing.T) {
	t.Parallel()
	node, err := New(Config{LogLevel: LogLevelError, LogHandler: func(LogEntry) {}})
	require.NoError(t, err)
	memPresence, err := NewMemoryPresenceManager(node, MemoryPresenceManagerConfig{})
	require.NoError(t, err)
	presenceManager := &holdPresenceManager{PresenceManager: memPresence, entered: make(chan string), release: make(chan struct{})}
	node.SetPresenceManager(presenceManager)
	node.OnConnect(func(client *Client) {})
	require.NoError(t, node.Run())
	addCleanup(t, func() { _ = node.Shutdown(context.Background()) })

	addCleanup(t, func() { close(presenceManager.release) }) // Releases a held call if the test fails.
	client := newTestConnectedClientV2(t, node, "u")
	require.NoError(t, client.Subscribe("ch", WithEmitPresence(true)))

	presenceManager.holdAdd.Store(true)
	tickDone := make(chan struct{})
	go func() {
		defer close(tickDone)
		client.updatePresence()
	}()
	require.Equal(t, "add", <-presenceManager.entered) // The tick's add is in flight.
	client.Unsubscribe("ch")

	presenceManager.holdRemove.Store(true)
	presenceManager.release <- struct{}{}
	require.Equal(t, "remove", <-presenceManager.entered) // The tick does the unsubscribe's removal.

	resubscribed := make(chan error, 1)
	go func() { resubscribed <- client.Subscribe("ch", WithEmitPresence(true)) }()
	select {
	case <-resubscribed:
		require.Fail(t, "resubscribe did not wait for the tick's presence removal")
	case <-time.After(100 * time.Millisecond):
	}
	presenceManager.release <- struct{}{}
	<-tickDone
	require.NoError(t, <-resubscribed)

	presence, err := node.Presence("ch", PresenceOptions{})
	require.NoError(t, err)
	require.Contains(t, presenceByClient(presence), client.ID())
}

// A server-side Client.Subscribe releases an unsubscribe waiting for it only
// after the publications queued since its sync point are written: otherwise the
// unsubscribe push could come before them, and a publication follow the push.
func TestOrderPublicationAfterUnsubscribePush(t *testing.T) {
	isInTest.Store(true)
	testSyncPointDelay.Store(1)
	defer testSyncPointDelay.Store(0)

	atSync := make(chan struct{})
	release := make(chan struct{})
	hook := func(string) {
		atSync <- struct{}{}
		<-release
	}
	testAtSyncPoint.Store(&hook)
	defer testAtSyncPoint.Store(nil)

	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	node.OnConnect(func(client *Client) {})

	for i := 0; i < 2000; i++ {
		channel := testChannelRecoveryOrderingPrefix + ":pub_after_push:" + strconv.Itoa(i)
		_, err := node.Publish(channel, []byte(`{}`), WithHistory(10, time.Minute))
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		transport := newTestTransport(cancel)
		transport.sink = make(chan []byte, 100)
		client, _, err := NewClient(SetCredentials(ctx, &Credentials{UserID: "u"}), node, transport)
		require.NoError(t, err)
		require.True(t, client.HandleCommand(&protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{}}, 0))
		<-transport.sink // connect reply

		subscribed := make(chan struct{})
		go func() {
			defer close(subscribed)
			_ = client.Subscribe(channel, WithPositioning(true))
		}()
		<-atSync
		// Queued in the subscription's recovery buffer.
		_, err = node.Publish(channel, []byte(`{}`), WithHistory(10, time.Minute))
		require.NoError(t, err)
		unsubscribed := make(chan struct{})
		go func() {
			defer close(unsubscribed)
			client.Unsubscribe(channel) // Waits for the subscribe in progress.
		}()
		time.Sleep(time.Millisecond)
		close(release)
		<-subscribed
		<-unsubscribed
		release = make(chan struct{})

		var frames []string
		timeout := time.After(time.Second)
		for len(frames) < 3 {
			select {
			case data := <-transport.sink:
				decoder := protocol.NewJSONReplyDecoder(data)
				for {
					reply, err := decoder.Decode()
					if err != nil {
						break
					}
					switch {
					case reply.Push != nil && reply.Push.Subscribe != nil:
						frames = append(frames, "subscribe")
					case reply.Push != nil && reply.Push.Pub != nil:
						frames = append(frames, "publication")
					case reply.Push != nil && reply.Push.Unsubscribe != nil:
						frames = append(frames, "unsubscribe")
					}
				}
			case <-timeout:
				t.Fatalf("iteration %d: frames %v", i, frames)
			}
		}
		require.Equal(t, []string{"subscribe", "publication", "unsubscribe"}, frames, "iteration %d", i)
		_ = client.close(DisconnectForceNoReconnect)
	}
}

// The same for a subscription made on connect (ConnectReply.Subscriptions).
func TestOrderConnectPublicationAfterUnsubscribePush(t *testing.T) {
	isInTest.Store(true)
	testSyncPointDelay.Store(1)
	defer testSyncPointDelay.Store(0)

	atSync := make(chan struct{})
	release := make(chan struct{})
	hook := func(string) {
		atSync <- struct{}{}
		<-release
	}
	testAtSyncPoint.Store(&hook)
	defer testAtSyncPoint.Store(nil)

	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	var channel string
	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		return ConnectReply{Subscriptions: map[string]SubscribeOptions{channel: {EnablePositioning: true}}}, nil
	})
	node.OnConnect(func(client *Client) {})

	for i := 0; i < 2000; i++ {
		channel = testChannelRecoveryOrderingPrefix + ":connect_pub_after_push:" + strconv.Itoa(i)
		_, err := node.Publish(channel, []byte(`{}`), WithHistory(10, time.Minute))
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		transport := newTestTransport(cancel)
		transport.sink = make(chan []byte, 100)
		client, _, err := NewClient(SetCredentials(ctx, &Credentials{UserID: "u"}), node, transport)
		require.NoError(t, err)

		connected := make(chan struct{})
		go func() {
			defer close(connected)
			client.HandleCommand(&protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{}}, 0)
		}()
		<-atSync
		// Queued in the subscription's recovery buffer.
		_, err = node.Publish(channel, []byte(`{}`), WithHistory(10, time.Minute))
		require.NoError(t, err)
		unsubscribed := make(chan struct{})
		go func() {
			defer close(unsubscribed)
			client.Unsubscribe(channel) // Waits for the subscribe in progress.
		}()
		time.Sleep(time.Millisecond)
		close(release)
		<-connected
		<-unsubscribed
		release = make(chan struct{})

		var frames []string
		timeout := time.After(time.Second)
		for len(frames) < 3 {
			select {
			case data := <-transport.sink:
				decoder := protocol.NewJSONReplyDecoder(data)
				for {
					reply, err := decoder.Decode()
					if err != nil {
						break
					}
					switch {
					case reply.Id == 1 && reply.Connect != nil:
						frames = append(frames, "connect")
					case reply.Push != nil && reply.Push.Pub != nil:
						frames = append(frames, "publication")
					case reply.Push != nil && reply.Push.Unsubscribe != nil:
						frames = append(frames, "unsubscribe")
					}
				}
			case <-timeout:
				t.Fatalf("iteration %d: frames %v", i, frames)
			}
		}
		require.Equal(t, []string{"connect", "publication", "unsubscribe"}, frames, "iteration %d", i)
		_ = client.close(DisconnectForceNoReconnect)
	}
}

type holdMapPresenceBroker struct {
	*MemoryMapBroker
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (b *holdMapPresenceBroker) Publish(ctx context.Context, ch string, key string, opts MapPublishOptions) (MapUpdateResult, error) {
	if strings.HasPrefix(ch, "cp:") && b.armed.CompareAndSwap(true, false) {
		close(b.entered)
		<-b.release
	}
	return b.MemoryMapBroker.Publish(ctx, ch, key, opts)
}

// A presence tick adds presence for a subscription with EmitPresence and map
// client presence. While its map presence add is in flight the subscription is
// unsubscribed, which hands its presence removal to the tick, and the channel
// is subscribed again with EmitPresence only. The resubscribe waits for that
// removal, so it removes the map client presence and not the channel presence
// of the new subscription.
func TestOrderTickPresenceRemovalBeforeResubscribe(t *testing.T) {
	node, err := New(Config{
		LogLevel:   LogLevelError,
		LogHandler: func(LogEntry) {},
		Map: MapConfig{GetMapChannelOptions: func(string) MapChannelOptions {
			return MapChannelOptions{Mode: MapModeEphemeral, KeyTTL: time.Minute}
		}},
	})
	require.NoError(t, err)
	mapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	hb := &holdMapPresenceBroker{MemoryMapBroker: mapBroker, entered: make(chan struct{}), release: make(chan struct{})}
	node.SetMapBroker(hb)
	node.OnConnect(func(client *Client) {})
	require.NoError(t, node.Run())
	defer func() { _ = node.Shutdown(context.Background()) }()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transport := newTestTransport(cancel)
	client, _, err := NewClient(SetCredentials(ctx, &Credentials{UserID: "u"}), node, transport)
	require.NoError(t, err)
	require.True(t, client.HandleCommand(&protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{}}, 0))

	const ch = "tick_presence_removal"
	withMapPresence := func(o *SubscribeOptions) { o.MapClientPresenceChannel = "cp:" + ch }
	require.NoError(t, client.Subscribe(ch, WithEmitPresence(true), withMapPresence))

	hb.armed.Store(true)
	tickDone := make(chan struct{})
	go func() {
		defer close(tickDone)
		client.updatePresence()
	}()
	<-hb.entered // The tick added channel presence, its map presence add is in flight.

	client.Unsubscribe(ch)
	resubscribed := make(chan error, 1)
	go func() { resubscribed <- client.Subscribe(ch, WithEmitPresence(true)) }()
	select {
	case <-resubscribed:
		require.Fail(t, "resubscribe did not wait for the tick's presence removal")
	case <-time.After(100 * time.Millisecond):
	}

	close(hb.release)
	<-tickDone
	require.NoError(t, <-resubscribed)
	presence, err := node.Presence(ch, PresenceOptions{})
	require.NoError(t, err)
	require.Contains(t, presenceByClient(presence), client.ID(), "presence of the new subscription removed")
	clients, err := node.MapStateRead(context.Background(), "cp:"+ch, MapReadStateOptions{Limit: -1})
	require.NoError(t, err)
	require.Empty(t, clients.Publications, "map client presence of the ended subscription left behind")
}

type blockingAddPresenceManager struct {
	PresenceManager
	entered, release chan struct{}
}

func (p *blockingAddPresenceManager) AddPresence(ctx context.Context, ch string, info *ClientInfo, opts AddPresenceOptions) (AddPresenceResult, error) {
	close(p.entered)
	<-p.release
	return p.PresenceManager.AddPresence(ctx, ch, info, opts)
}

// A publication without offset, broadcast while a subscription without
// positioning is between its hub add and its reply (here held in AddPresence),
// reaches the client before the subscribe reply.
func TestOffsetlessPublicationBeforeSubscribeReply(t *testing.T) {
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	pm, err := NewMemoryPresenceManager(node, MemoryPresenceManagerConfig{})
	require.NoError(t, err)
	presenceManager := &blockingAddPresenceManager{PresenceManager: pm, entered: make(chan struct{}), release: make(chan struct{})}
	node.SetPresenceManager(presenceManager)
	node.OnConnect(func(c *Client) {
		c.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{EmitPresence: true}}, nil)
		})
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transport := newTestTransport(cancel)
	client := newTestConnectedClientWithTransport(t, ctx, node, transport, "u")
	sink := make(chan []byte, 100)
	transport.mu.Lock()
	transport.sink = sink
	transport.mu.Unlock()

	go client.HandleCommand(&protocol.Command{Id: 100, Subscribe: &protocol.SubscribeRequest{Channel: "ch"}}, 0)
	<-presenceManager.entered
	_, err = node.Publish("ch", []byte(`{"id":1}`)) // Without history: no offset.
	require.NoError(t, err)
	close(presenceManager.release)

	for {
		select {
		case data := <-sink:
			dec := protocol.NewJSONReplyDecoder(data)
			for {
				r, err := dec.Decode()
				if err != nil {
					break
				}
				if r.Push != nil && r.Push.Pub != nil {
					t.Fatalf("publication %s before the subscribe reply", r.Push.Pub.Data)
				}
				if r.Id == 100 {
					return
				}
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no subscribe reply")
		}
	}
}

// The disconnect push is the last frame written to a unidirectional client:
// publications still waiting in a per-channel batch come before it.
func TestClientDisconnectPushIsLastFrame(t *testing.T) {
	t.Parallel()
	node, err := New(Config{
		LogLevel:   LogLevelError,
		LogHandler: func(LogEntry) {},
		GetChannelBatchConfig: func(string) ChannelBatchConfig {
			return ChannelBatchConfig{MaxSize: 100, MaxDelay: time.Minute}
		},
	})
	require.NoError(t, err)
	require.NoError(t, node.Run())
	defer func() { _ = node.Shutdown(context.Background()) }()
	node.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		return ConnectReply{Subscriptions: map[string]SubscribeOptions{"ch": {}}}, nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transport := newTestTransport(cancel)
	transport.sink = make(chan []byte, 100)
	transport.setProtocolType(ProtocolTypeJSON)
	transport.setProtocolVersion(ProtocolVersion2)
	transport.setUnidirectional(true)
	client, err := newClient(t, SetCredentials(ctx, &Credentials{UserID: "u"}), node, transport)
	require.NoError(t, err)
	require.NoError(t, client.ConnectNoErrorToDisconnect(ConnectRequest{}))
	_, err = node.Publish("ch", []byte(`{"batched":true}`))
	require.NoError(t, err)
	client.Disconnect(Disconnect{Code: 4500, Reason: "test"})

	var frames []string
	timeout := time.After(200 * time.Millisecond)
	for done := false; !done; {
		select {
		case data := <-transport.sink:
			for _, line := range strings.Split(string(data), "\n") {
				switch {
				case strings.Contains(line, `"pub"`):
					frames = append(frames, "publication")
				case strings.Contains(line, `"disconnect"`):
					frames = append(frames, "disconnect")
				}
			}
		case <-timeout:
			done = true
		}
	}
	require.Equal(t, []string{"publication", "disconnect"}, frames)
}

// A client still buffering when its test ends stays in testClients for the
// check in TestMain, a client which isn't is dropped (with its node).
func TestClientRegistryKeepsOnlyBufferingClients(t *testing.T) {
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	var buffering, idle *Client
	var cancelBuffering func()
	t.Run("clients", func(t *testing.T) {
		buffering = newTestClient(t, node, "42")
		idle = newTestClient(t, node, "42")
		buf := buffering.pubSubSync.StartBuffering("ch")
		cancelBuffering = func() { buffering.pubSubSync.CancelBuffering(buf) }
	})

	testClients.mu.Lock()
	kept := slices.Contains(testClients.clients, buffering)
	keptIdle := slices.Contains(testClients.clients, idle)
	// The leak is made on purpose here: undo it, so that TestMain passes.
	testClients.clients = slices.DeleteFunc(testClients.clients, func(c *Client) bool { return c == buffering })
	testClients.mu.Unlock()
	cancelBuffering()

	require.True(t, kept, "a client buffering at its test's end must be kept")
	require.False(t, keptIdle, "a client not buffering at its test's end must be dropped")
}

// historyHookBroker runs onHistory inside each history read.
type historyHookBroker struct {
	Broker
	onHistory func()
}

func (b *historyHookBroker) History(ctx context.Context, ch string, opts HistoryOptions) ([]*Publication, StreamPosition, error) {
	if b.onHistory != nil {
		b.onHistory()
	}
	return b.Broker.History(ctx, ch, opts)
}

// A position check during which publications reach the client compares a
// position the client has left: it is not a loss. Neither is the result of a
// subscription which ended meanwhile, also if the client subscribed again: it
// says nothing about the client's present subscription.
func TestClientCheckPositionMovedDuringCheck(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		move  func(c ChannelContext, top StreamPosition) ChannelContext
		valid bool

		unsubscribe bool
		// pause: the position is compared again after a pause.
		pause bool
	}{
		{name: "moved", valid: true, move: func(c ChannelContext, top StreamPosition) ChannelContext {
			c.streamPosition = top
			return c
		}},
		{name: "not_moved", valid: true, pause: true},
		{name: "resubscribed", valid: true, move: func(c ChannelContext, _ StreamPosition) ChannelContext {
			c.subGen++
			return c
		}},
		{name: "unsubscribed", valid: true, unsubscribe: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			node := defaultTestNodeT(t)
			broker := &historyHookBroker{Broker: node.broker}
			node.config.GetBroker = func(string) (Broker, bool) { return broker, true }
			client := newTestConnectedClientV2(t, node, "42")
			var top StreamPosition
			for i := 0; i < 2; i++ {
				res, err := node.Publish("ch", []byte(`{}`), WithHistory(10, time.Minute))
				require.NoError(t, err)
				top = res.StreamPosition
			}
			chCtx := ChannelContext{
				flags:          flagSubscribed | flagPositioning,
				streamPosition: StreamPosition{Offset: top.Offset - 1, Epoch: top.Epoch},
				subGen:         1,
			}
			client.mu.Lock()
			client.channels["ch"] = chCtx
			client.mu.Unlock()
			if tc.move != nil {
				broker.onHistory = func() {
					// Happens while the top is read.
					client.mu.Lock()
					client.channels["ch"] = tc.move(client.channels["ch"], top)
					client.mu.Unlock()
				}
			}
			if tc.unsubscribe {
				broker.onHistory = func() {
					client.mu.Lock()
					delete(client.channels, "ch")
					client.mu.Unlock()
				}
			}
			var pauses positionPauses
			node.positionRecheckPause = pauses.add
			require.Equal(t, tc.valid, client.checkPosition(time.Second, "ch", chCtx))
			require.Equal(t, tc.pause, pauses.end() > 0)
		})
	}
}

// A position check of a server-side subscription disconnects the client if the
// position is invalid - but not if the subscription ended during the check.
func TestClientServerSideSubscriptionEndedDuringPositionCheck(t *testing.T) {
	t.Parallel()
	for _, unsubscribe := range []bool{false, true} {
		t.Run(fmt.Sprintf("unsubscribe_%v", unsubscribe), func(t *testing.T) {
			t.Parallel()
			node := defaultTestNodeT(t)
			broker := &historyHookBroker{Broker: node.broker}
			node.config.GetBroker = func(string) (Broker, bool) { return broker, true }
			node.OnConnecting(func(context.Context, ConnectEvent) (ConnectReply, error) {
				return ConnectReply{Subscriptions: map[string]SubscribeOptions{
					"ch": {EnablePositioning: true},
				}}, nil
			})
			client := newTestClient(t, node, "42")
			connectClientV2(t, client)
			require.True(t, client.IsSubscribed("ch"))

			// The client missed a publication.
			memoryBroker := node.broker.(*MemoryBroker)
			handler := memoryBroker.eventHandler
			memoryBroker.eventHandler = droppingEventHandler{}
			_, err := node.Publish("ch", []byte(`{}`), WithHistory(10, time.Minute))
			require.NoError(t, err)
			memoryBroker.eventHandler = handler

			checked := false
			broker.onHistory = func() {
				checked = true
				if unsubscribe {
					client.Unsubscribe("ch")
				}
			}
			node.mu.Lock()
			node.nowTimeGetter = func() time.Time {
				return time.Now().Add(2 * node.config.ClientChannelPositionCheckDelay)
			}
			node.mu.Unlock()
			client.updatePresence()
			require.True(t, checked)

			closed := func() bool {
				client.mu.RLock()
				defer client.mu.RUnlock()
				return client.status == statusClosed
			}
			if unsubscribe {
				require.Never(t, closed, 200*time.Millisecond, 10*time.Millisecond)
				return
			}
			require.Eventually(t, closed, 5*time.Second, 10*time.Millisecond)
		})
	}
}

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

func (m *hookPresenceManager) AddPresence(ctx context.Context, ch string, info *ClientInfo, opts AddPresenceOptions) (AddPresenceResult, error) {
	clientID := info.ClientID
	if m.onAdd != nil {
		m.onAdd(ch, clientID, opts)
	}
	if m.addErr.Load() {
		return AddPresenceResult{}, errors.New("add failed")
	}
	res, err := m.MemoryPresenceManager.AddPresence(ctx, ch, info, opts)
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

func (m *hookPresenceManager) RemovePresence(ctx context.Context, ch string, info *ClientInfo, opts RemovePresenceOptions) (RemovePresenceResult, error) {
	res, err := m.MemoryPresenceManager.RemovePresence(ctx, ch, info, opts)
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

// A join of an earlier subscription delayed in PUB/SUB, coming while the
// client subscribes to the channel again, is dropped once that subscription's
// leave comes: only the new subscription's own join is written after its
// result, not two joins without a leave between.
func TestClientStaleOwnJoinDroppedByOwnLeave(t *testing.T) {
	t.Parallel()
	node := defaultTestNodeT(t)
	client := newTestConnectedClientV2(t, node, "u")
	own := &protocol.ClientInfo{Client: client.ID(), User: "u"}
	other := &protocol.ClientInfo{Client: "other", User: "o"}

	b := client.pubSubSync.StartBuffering("ch")
	require.NoError(t, client.writeJoin("ch", &protocol.Join{Info: own}, []byte("join-old"), ChannelBatchConfig{}))
	require.NoError(t, client.writeLeave("ch", &protocol.Leave{Info: other}, []byte("leave-other"), ChannelBatchConfig{}))
	require.NoError(t, client.writeLeave("ch", &protocol.Leave{Info: own}, []byte("leave-old"), ChannelBatchConfig{}))
	require.NoError(t, client.writeJoin("ch", &protocol.Join{Info: own}, []byte("join-new"), ChannelBatchConfig{}))

	var written []string
	client.pubSubSync.StopBuffering(b, func(q pendingPublication) {
		written = append(written, string(q.prep.fullData))
	})
	require.Equal(t, []string{"join-new"}, written)
	require.Zero(t, client.pubSubSync.Held(), "the dropped join's size is released")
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
			require.Contains(t, presenceByClient(res), client.ID())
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
	require.NotContains(t, presenceByClient(res), client.ID())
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
				return err == nil && len(presenceByClient(res)) == 0
			}, 5*time.Second, time.Millisecond, "presence left behind")
			require.Eventually(t, func() bool {
				joins, leaves := pm.joinsLeaves()
				return joins == tc.joins && leaves == tc.joins
			}, 5*time.Second, time.Millisecond, "joins and leaves must pair")
		})
	}
}

// holdingEventHandler holds publications between the stream and the node, like
// ones on their way in PUB/SUB, until deliver.
type holdingEventHandler struct {
	BrokerEventHandler
	mu   sync.Mutex
	held []func()
}

func (h *holdingEventHandler) HandlePublication(ch string, pub *Publication, sp StreamPosition, delta bool, prevPub *Publication) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.held = append(h.held, func() { _ = h.BrokerEventHandler.HandlePublication(ch, pub, sp, delta, prevPub) })
	return nil
}

func (h *holdingEventHandler) deliver() {
	h.mu.Lock()
	held := h.held
	h.held = nil
	h.mu.Unlock()
	for _, f := range held {
		f()
	}
}

// positionRecheckTest has positioned subscribers of a channel which was quiet for
// longer than the position check delay. Its publications are held on their way.
type positionRecheckTest struct {
	t       *testing.T
	node    *Node
	isMap   bool
	clients []*Client
	handler *holdingEventHandler
	pauses  positionPauses
	reads   atomic.Int64

	insufficient atomic.Int64
}

const positionRecheckTestChannel = "test"

type countingReadStreamBroker struct {
	MapBroker
	reads *atomic.Int64
}

func (b *countingReadStreamBroker) ReadStream(ctx context.Context, ch string, opts MapReadStreamOptions) (MapStreamResult, error) {
	b.reads.Add(1)
	return b.MapBroker.ReadStream(ctx, ch, opts)
}

func newPositionRecheckTest(t *testing.T, isMap bool, medium ChannelMediumOptions, configure func(*Config)) *positionRecheckTest {
	t.Helper()
	s := &positionRecheckTest{t: t, node: defaultTestNodeT(t), isMap: isMap}
	s.node.positionRecheckPause = s.pauses.add
	if medium.isMediumEnabled() {
		s.node.config.GetChannelMediumOptions = func(string) ChannelMediumOptions { return medium }
	}
	if configure != nil {
		configure(&s.node.config)
	}
	if isMap {
		s.node.config.Map.GetMapChannelOptions = func(string) MapChannelOptions {
			return MapChannelOptions{Mode: MapModeRecoverable, KeyTTL: time.Minute}
		}
		broker := s.node.mapBroker.(*MemoryMapBroker)
		s.handler = &holdingEventHandler{BrokerEventHandler: broker.eventHandler}
		broker.eventHandler = s.handler
		counting := &countingReadStreamBroker{MapBroker: broker, reads: &s.reads}
		s.node.config.Map.GetMapBroker = func(string) (MapBroker, bool) { return counting, true }
	} else {
		broker := s.node.broker.(*MemoryBroker)
		s.handler = &holdingEventHandler{BrokerEventHandler: broker.eventHandler}
		broker.eventHandler = s.handler
		counting := &historyHookBroker{Broker: broker, onHistory: func() { s.reads.Add(1) }}
		s.node.config.GetBroker = func(string) (Broker, bool) { return counting, true }
	}
	s.node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(_ SubscribeEvent, cb SubscribeCallback) {
			opts := SubscribeOptions{EnablePositioning: true}
			if isMap {
				opts.Type = SubscriptionTypeMap
			}
			cb(SubscribeReply{Options: opts}, nil)
		})
		client.OnUnsubscribe(func(e UnsubscribeEvent) {
			if e.Code == UnsubscribeCodeInsufficient {
				s.insufficient.Add(1)
			}
		})
	})
	for i := range 5 {
		client := newTestConnectedClientV2(t, s.node, fmt.Sprintf("user%d", i))
		s.subscribe(client)
		s.clients = append(s.clients, client)
	}
	s.elapse(1)
	s.reads.Store(0)
	return s
}

func (s *positionRecheckTest) subscribe(client *Client) {
	s.t.Helper()
	if s.isMap {
		subscribeMapClient(s.t, client, &protocol.SubscribeRequest{
			Channel: positionRecheckTestChannel, Type: int32(SubscriptionTypeMap), Phase: MapPhaseState, Limit: 100,
		})
	} else {
		subscribeClientV2(s.t, client, positionRecheckTestChannel)
	}
	require.True(s.t, client.IsSubscribed(positionRecheckTestChannel))
}

// elapse moves the clock to n times two position check delays from now.
func (s *positionRecheckTest) elapse(n int) {
	later := func() time.Time {
		return time.Now().Add(time.Duration(2*n) * s.node.config.ClientChannelPositionCheckDelay)
	}
	s.node.mu.Lock()
	s.node.nowTimeGetter = later
	s.node.mu.Unlock()
	mu := s.node.mediumLock(positionRecheckTestChannel)
	mu.Lock()
	defer mu.Unlock()
	if medium, ok := s.node.mediumShard(positionRecheckTestChannel)[positionRecheckTestChannel]; ok {
		medium.nowFn = later
	}
}

// publish publishes to the stream, the publication is held on its way.
func (s *positionRecheckTest) publish() {
	s.t.Helper()
	var err error
	if s.isMap {
		_, err = s.node.MapPublish(context.Background(), positionRecheckTestChannel, "key", MapPublishOptions{Data: []byte(`{}`)})
	} else {
		_, err = s.node.Publish(positionRecheckTestChannel, []byte(`{}`), WithHistory(10, time.Minute))
	}
	require.NoError(s.t, err)
}

// tick runs the periodic tick of all clients.
func (s *positionRecheckTest) tick() {
	for _, c := range s.clients {
		c.updatePresence()
	}
}

func (s *positionRecheckTest) requireNobodyTold() {
	s.t.Helper()
	require.Never(s.t, func() bool { return s.insufficient.Load() > 0 }, 50*time.Millisecond, 5*time.Millisecond)
	for _, c := range s.clients {
		require.True(s.t, c.IsSubscribed(positionRecheckTestChannel))
	}
}

func (s *positionRecheckTest) requireTold(n int) {
	s.t.Helper()
	require.Eventually(s.t, func() bool { return s.insufficient.Load() == int64(n) }, 5*time.Second, time.Millisecond)
}

func runPositionRecheckTest(t *testing.T, test func(t *testing.T, isMap bool, medium ChannelMediumOptions)) {
	t.Parallel()
	for _, isMap := range []bool{false, true} {
		for name, medium := range map[string]ChannelMediumOptions{
			"no_medium": {}, "shared": {SharedPositionSync: true},
		} {
			t.Run(fmt.Sprintf("%s_map_%v", name, isMap), func(t *testing.T) {
				t.Parallel()
				test(t, isMap, medium)
			})
		}
	}
}

// A publication is in the stream when the position checks read its top, and
// reaches the node after they compared it: nothing was lost.
func TestClientPositionRecheckPublicationOnItsWay(t *testing.T) {
	runPositionRecheckTest(t, func(t *testing.T, isMap bool, medium ChannelMediumOptions) {
		s := newPositionRecheckTest(t, isMap, medium, nil)
		s.publish()
		s.tick()
		s.requireNobodyTold()
		s.handler.deliver()
		s.publish() // a newer one, still on its way when the pause ends
		require.Positive(t, s.pauses.end())
		s.requireNobodyTold()
	})
}

// The publication never comes: every subscriber is told, once, after the pause.
func TestClientPositionRecheckLoss(t *testing.T) {
	runPositionRecheckTest(t, func(t *testing.T, isMap bool, medium ChannelMediumOptions) {
		s := newPositionRecheckTest(t, isMap, medium, nil)
		s.publish()
		s.tick()
		s.requireNobodyTold()
		s.pauses.end()
		s.requireTold(len(s.clients))
	})
}

// With SharedPositionSync the check of one client finds a loss for the channel.
func TestClientPositionRecheckSharedLossFoundByOneClient(t *testing.T) {
	t.Parallel()
	for _, isMap := range []bool{false, true} {
		s := newPositionRecheckTest(t, isMap, ChannelMediumOptions{SharedPositionSync: true}, nil)
		s.publish()
		s.clients[0].updatePresence()
		s.requireNobodyTold()
		s.pauses.end()
		s.requireTold(len(s.clients))
	}
}

// A client which subscribed again during the pause, at the top or after it, lost
// nothing. The others of the channel are still told.
func TestClientPositionRecheckResubscribed(t *testing.T) {
	runPositionRecheckTest(t, func(t *testing.T, isMap bool, medium ChannelMediumOptions) {
		s := newPositionRecheckTest(t, isMap, medium, nil)
		s.publish()
		s.tick()
		for i, c := range s.clients[:2] {
			c.Unsubscribe(positionRecheckTestChannel)
			s.subscribe(c)
			if i == 0 {
				s.publish()
			}
		}
		s.pauses.end()
		s.requireTold(len(s.clients) - 2)
		require.Never(t, func() bool { return s.insufficient.Load() != int64(len(s.clients)-2) }, 50*time.Millisecond, 5*time.Millisecond)
		require.True(t, s.clients[0].IsSubscribed(positionRecheckTestChannel))
		require.True(t, s.clients[1].IsSubscribed(positionRecheckTestChannel))
	})
}

// The recheck of a client concerns the subscription checked only, also if a new
// one is behind that top.
func TestClientPositionRecheckOtherSubscription(t *testing.T) {
	t.Parallel()
	s := newPositionRecheckTest(t, false, ChannelMediumOptions{}, nil)
	s.publish()
	s.tick()
	client := s.clients[0]
	client.mu.Lock()
	chCtx := client.channels[positionRecheckTestChannel]
	chCtx.subGen++
	client.channels[positionRecheckTestChannel] = chCtx
	client.mu.Unlock()
	s.pauses.end()
	s.requireTold(len(s.clients) - 1)
	require.True(t, client.IsSubscribed(positionRecheckTestChannel))
}

// Another epoch, or a position ahead of the top, is told without a pause.
func TestClientPositionRecheckNotForStreamChange(t *testing.T) {
	runPositionRecheckTest(t, func(t *testing.T, isMap bool, medium ChannelMediumOptions) {
		for name, change := range map[string]func(sp *StreamPosition){
			"epoch": func(sp *StreamPosition) { sp.Epoch = "old" },
			"ahead": func(sp *StreamPosition) { sp.Offset += 5 },
		} {
			t.Run(name, func(t *testing.T) {
				s := newPositionRecheckTest(t, isMap, medium, nil)
				for _, c := range s.clients {
					c.mu.Lock()
					chCtx := c.channels[positionRecheckTestChannel]
					change(&chCtx.streamPosition)
					c.channels[positionRecheckTestChannel] = chCtx
					c.mu.Unlock()
				}
				s.tick()
				s.requireTold(len(s.clients))
				require.Zero(t, s.pauses.end())
			})
		}
	})
}

// A check reads the top once, whether the client is at the top or behind it, and
// a client which reached it is not checked again before the check delay.
func TestClientPositionRecheckReads(t *testing.T) {
	runPositionRecheckTest(t, func(t *testing.T, isMap bool, medium ChannelMediumOptions) {
		s := newPositionRecheckTest(t, isMap, medium, nil)
		expected := int64(len(s.clients))
		if medium.SharedPositionSync {
			expected = 1
		}
		s.tick()
		require.Equal(t, expected, s.reads.Load())
		require.Zero(t, s.pauses.end())

		s.elapse(2)
		s.publish()
		s.tick()
		require.Equal(t, 2*expected, s.reads.Load())
		s.handler.deliver()
		s.pauses.end()
		require.Equal(t, 2*expected, s.reads.Load())
	})
}

// With GapRepair the publication is fetched, or was on its way, and with a max
// delay the subscriptions which lost it wait after the pause.
func TestClientPositionRecheckWithOtherOptions(t *testing.T) {
	runPositionRecheckTest(t, func(t *testing.T, isMap bool, medium ChannelMediumOptions) {
		t.Run("gap_repair", func(t *testing.T) {
			medium := medium
			medium.GapRepair = true
			s := newPositionRecheckTest(t, isMap, medium, nil)
			s.publish()
			s.tick()
			require.Eventually(t, func() bool {
				for _, c := range s.clients {
					c.mu.RLock()
					offset := c.channels[positionRecheckTestChannel].streamPosition.Offset
					c.mu.RUnlock()
					if offset != 1 {
						return false
					}
				}
				return true
			}, 5*time.Second, time.Millisecond)
			s.pauses.end()
			s.requireNobodyTold()
		})
		t.Run("max_delay", func(t *testing.T) {
			s := newPositionRecheckTest(t, isMap, medium, func(c *Config) {
				c.GetInsufficientStateMaxDelay = func(string) time.Duration { return time.Hour }
			})
			s.publish()
			s.tick()
			waiting := func() (n int) {
				for _, c := range s.clients {
					c.mu.RLock()
					if channelHasFlag(c.channels[positionRecheckTestChannel].flags, flagInsufficientState) {
						n++
					}
					c.mu.RUnlock()
				}
				return n
			}
			require.Zero(t, waiting())
			s.pauses.end()
			require.Equal(t, len(s.clients), waiting())
			s.requireNobodyTold()
		})
	})
}

// setOffset moves a client's position to offset of the same epoch.
func (s *positionRecheckTest) setOffset(client *Client, offset uint64) {
	client.mu.Lock()
	defer client.mu.Unlock()
	chCtx := client.channels[positionRecheckTestChannel]
	chCtx.streamPosition.Offset = offset
	client.channels[positionRecheckTestChannel] = chCtx
}

// The stream went back below what a client has. The shared check of another
// client, which is behind, tells it at once: also with a max delay, and also if
// it waits already.
func TestClientPositionRecheckTellsClientsAhead(t *testing.T) {
	t.Parallel()
	for _, isMap := range []bool{false, true} {
		for _, mode := range []string{"no_delay", "delay", "waiting"} {
			t.Run(fmt.Sprintf("%s_map_%v", mode, isMap), func(t *testing.T) {
				t.Parallel()
				s := newPositionRecheckTest(t, isMap, ChannelMediumOptions{SharedPositionSync: true}, func(c *Config) {
					if mode != "no_delay" {
						c.GetInsufficientStateMaxDelay = func(string) time.Duration { return time.Hour }
					}
				})
				s.publish()
				ahead := s.clients[1]
				s.setOffset(ahead, 5)
				if mode == "waiting" {
					ahead.mu.Lock()
					ahead.insufficientStateLocked(positionRecheckTestChannel, 0, false)
					ahead.mu.Unlock()
				}
				s.clients[0].updatePresence()
				s.requireTold(1)
				require.Eventually(t, func() bool { return !ahead.IsSubscribed(positionRecheckTestChannel) }, 5*time.Second, time.Millisecond)
				require.Equal(t, int64(2), s.reads.Load())
			})
		}
	}
}

// A client which subscribed after the check read the top is ahead of that top,
// but not of the stream.
func TestClientPositionRecheckSubscribedAfterRead(t *testing.T) {
	t.Parallel()
	for _, isMap := range []bool{false, true} {
		s := newPositionRecheckTest(t, isMap, ChannelMediumOptions{SharedPositionSync: true}, nil)
		s.publish()
		top := s.position(s.clients[0])
		top.Offset = 1
		s.publish()
		s.setOffset(s.clients[1], 2)
		reads := 0
		s.node.tellAhead(positionRecheckTestChannel, top, func() (StreamPosition, error) {
			reads++
			return StreamPosition{Offset: 2, Epoch: top.Epoch}, nil
		})
		require.Equal(t, 1, reads)
		s.requireNobodyTold()

		// Nobody is ahead: no read.
		s.setOffset(s.clients[1], 1)
		s.node.tellAhead(positionRecheckTestChannel, top, func() (StreamPosition, error) {
			reads++
			return top, nil
		})
		require.Equal(t, 1, reads)

		// The read failed: nothing is known.
		s.setOffset(s.clients[1], 2)
		s.node.tellAhead(positionRecheckTestChannel, top, func() (StreamPosition, error) {
			return StreamPosition{}, errors.New("boom")
		})
		s.requireNobodyTold()
	}
}

func (s *positionRecheckTest) position(client *Client) StreamPosition {
	client.mu.RLock()
	defer client.mu.RUnlock()
	return client.channels[positionRecheckTestChannel].streamPosition
}

// The whole way of a loss with a max delay: the pause, the random delay, the
// unsubscribe, and the client recovers what it lost.
func TestClientPositionRecheckMaxDelayRecovers(t *testing.T) {
	t.Parallel()
	for _, shared := range []bool{false, true} {
		t.Run(fmt.Sprintf("shared_%v", shared), func(t *testing.T) {
			t.Parallel()
			node := defaultTestNodeT(t)
			node.positionRecheckPause = func(f func()) { time.AfterFunc(20*time.Millisecond, f) }
			node.config.GetChannelMediumOptions = func(string) ChannelMediumOptions {
				return ChannelMediumOptions{SharedPositionSync: shared}
			}
			node.config.ClientChannelPositionCheckDelay = time.Nanosecond
			s := newSpreadTestNode(t, node, nil, constDelay(20*time.Millisecond))
			sp := s.publish("ch")
			subscribeClientV2(t, s.client, "ch")
			s.lose("ch")
			s.client.mu.Lock()
			chCtx := s.client.channels["ch"]
			chCtx.positionCheckTime = 0
			s.client.channels["ch"] = chCtx
			s.client.mu.Unlock()
			s.client.updatePresence()
			require.Eventually(t, func() bool {
				unsubscribed, _ := s.events()
				return len(unsubscribed) > 0
			}, 5*time.Second, time.Millisecond)
			unsubscribed, disconnected := s.events()
			require.Len(t, unsubscribed, 1)
			require.Equal(t, UnsubscribeCodeInsufficient, unsubscribed[0].Code)
			require.Empty(t, disconnected)

			rw := testReplyWriterWrapper()
			require.NoError(t, s.client.handleSubscribe(&protocol.SubscribeRequest{
				Channel: "ch", Recover: true, Offset: sp.Offset, Epoch: sp.Epoch,
			}, &protocol.Command{Id: 1}, time.Now(), rw.rw))
			require.Nil(t, rw.replies[0].Error)
			require.True(t, rw.replies[0].Subscribe.Recovered)
			require.Len(t, rw.replies[0].Subscribe.Publications, 1)
			require.Equal(t, sp.Offset+1, rw.replies[0].Subscribe.Publications[0].Offset)
		})
	}
}
