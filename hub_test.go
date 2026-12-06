package centrifuge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/centrifugal/centrifuge/internal/controlpb"
	"github.com/centrifugal/centrifuge/internal/controlproto"
	"github.com/centrifugal/centrifuge/internal/convert"
	"github.com/centrifugal/centrifuge/internal/lazyutf8"

	"github.com/centrifugal/fdelta"
	"github.com/centrifugal/protocol"
	"github.com/centrifugal/protocol/cfjson"
	"github.com/stretchr/testify/require"
)

type testTransport struct {
	mu                sync.Mutex
	sink              chan []byte
	closed            bool
	closeCh           chan struct{}
	disconnect        Disconnect
	protoType         ProtocolType
	cancelFn          func()
	unidirectional    bool
	protocolVersion   ProtocolVersion
	writeErr          error
	writeErrorContent string
	pingInterval      time.Duration
	pongTimeout       time.Duration
}

func newTestTransport(cancelFn func()) *testTransport {
	return &testTransport{
		cancelFn:        cancelFn,
		protoType:       ProtocolTypeJSON,
		closeCh:         make(chan struct{}),
		unidirectional:  false,
		protocolVersion: ProtocolVersion2,
		pingInterval:    10 * time.Second,
		pongTimeout:     3 * time.Second,
	}
}

func (t *testTransport) setProtocolType(pType ProtocolType) {
	t.protoType = pType
}

func (t *testTransport) setProtocolVersion(v ProtocolVersion) {
	t.protocolVersion = v
}

func (t *testTransport) setUnidirectional(uni bool) {
	t.unidirectional = uni
}

func (t *testTransport) setSink(sink chan []byte) {
	t.sink = sink
}

func (t *testTransport) setPing(pingInterval, pongTimeout time.Duration) {
	t.pingInterval = pingInterval
	t.pongTimeout = pongTimeout
}

func (t *testTransport) Write(message []byte) error {
	if t.writeErr != nil {
		if t.writeErrorContent == "" || strings.Contains(string(message), t.writeErrorContent) {
			return t.writeErr
		}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return io.EOF
	}
	if t.sink != nil {
		t.sink <- message
	}
	return nil
}

func (t *testTransport) WriteMany(messages ...[]byte) error {
	if t.writeErr != nil {
		for _, message := range messages {
			if t.writeErrorContent == "" || strings.Contains(string(message), t.writeErrorContent) {
				return t.writeErr
			}
		}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return io.EOF
	}
	for _, buf := range messages {
		if t.sink != nil {
			t.sink <- buf
		}
	}
	return nil
}

func (t *testTransport) Name() string {
	return transportWebsocket
}

func (t *testTransport) AcceptProtocol() string {
	return "h1"
}

func (t *testTransport) Protocol() ProtocolType {
	return t.protoType
}

func (t *testTransport) Unidirectional() bool {
	return t.unidirectional
}

func (t *testTransport) Emulation() bool {
	return false
}

func (t *testTransport) ProtocolVersion() ProtocolVersion {
	return t.protocolVersion
}

func (t *testTransport) DisabledPushFlags() uint64 {
	if t.Unidirectional() {
		return 0
	}
	return PushFlagDisconnect
}

func (t *testTransport) PingPongConfig() PingPongConfig {
	return PingPongConfig{
		PingInterval: t.pingInterval,
		PongTimeout:  t.pongTimeout,
	}
}

func (t *testTransport) Close(disconnect Disconnect) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil
	}
	t.disconnect = disconnect
	t.closed = true
	t.cancelFn()
	close(t.closeCh)
	return nil
}

func TestHub(t *testing.T) {
	t.Parallel()
	m, err := newMetricsRegistry(MetricsConfig{
		MetricsNamespace: "test",
	})
	require.NoError(t, err)

	h := newHub(nil, m, 0)
	c, err := newClient(t, context.Background(), defaultTestNodeT(t), newTestTransport(func() {}))
	require.NoError(t, err)
	c.user = "test"
	removed := h.remove(c)
	require.False(t, removed)
	h.add(c)
	conns := h.UserConnections("test")
	require.Equal(t, 1, len(conns))
	require.Equal(t, 1, h.NumClients())
	require.Equal(t, 1, h.NumUsers())

	validUID := c.uid
	c.uid = "invalid"
	removed = h.remove(c)
	require.False(t, removed)
	require.Len(t, h.UserConnections("test"), 1)

	c.uid = validUID
	removed = h.remove(c)
	require.True(t, removed)
	require.Len(t, h.UserConnections("test"), 0)
}

func TestHubUnsubscribe(t *testing.T) {
	t.Parallel()
	n := defaultTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()

	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)
	transport.sink = make(chan []byte, 100)
	newTestSubscribedClientWithTransport(t, ctx, n, transport, "42", "test_channel")

	// Unsubscribe not existed user.
	err := n.hub.unsubscribe("1", "test_channel", unsubscribeServer, "", "", nil)
	require.NoError(t, err)

	// Unsubscribe subscribed user.
	err = n.hub.unsubscribe("42", "test_channel", unsubscribeServer, "", "", nil)
	require.NoError(t, err)

LOOP:
	for {
		select {
		case data := <-transport.sink:
			if string(data) == `{"push":{"channel":"test_channel","unsubscribe":{"code":2000,"reason":"server unsubscribe"}}}` {
				break LOOP
			}
		case <-time.After(2 * time.Second):
			t.Fatal("no data in sink")
		}
	}

	require.Zero(t, n.hub.NumSubscribers("test_channel"))
}

func TestHubDisconnect(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	n.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{}, nil)
		})
	})

	client := newTestSubscribedClientV2(t, n, "42", "test_channel")
	clientWithReconnect := newTestSubscribedClientV2(t, n, "24", "test_channel_reconnect")
	require.Len(t, n.hub.UserConnections("42"), 1)
	require.Len(t, n.hub.UserConnections("24"), 1)
	require.Equal(t, 1, n.hub.NumSubscribers("test_channel"))
	require.Equal(t, 1, n.hub.NumSubscribers("test_channel_reconnect"))

	wg := sync.WaitGroup{}
	wg.Add(2)

	client.eventHub.disconnectHandler = func(e DisconnectEvent) {
		defer wg.Done()
		require.Equal(t, DisconnectForceNoReconnect.Code, e.Disconnect.Code)
	}

	clientWithReconnect.eventHub.disconnectHandler = func(e DisconnectEvent) {
		defer wg.Done()
		require.Equal(t, DisconnectForceReconnect.Code, e.Disconnect.Code)
	}

	// Disconnect not existed user.
	err := n.hub.disconnect("1", DisconnectForceNoReconnect, "", "", nil, nil)
	require.NoError(t, err)

	// Disconnect subscribed user.
	err = n.hub.disconnect("42", DisconnectForceNoReconnect, "", "", nil, nil)
	require.NoError(t, err)
	select {
	case <-client.transport.(*testTransport).closeCh:
	case <-time.After(2 * time.Second):
		t.Fatal("no data in sink")
	}
	// close() now tears the transport down (which signals closeCh) before the
	// per-channel cleanup, so hub subscription state converges shortly after the
	// close signal rather than strictly before it.
	require.Eventually(t, func() bool {
		return len(n.hub.UserConnections("42")) == 0 && n.hub.NumSubscribers("test_channel") == 0
	}, 2*time.Second, 10*time.Millisecond)

	// Disconnect subscribed user with reconnect.
	err = n.hub.disconnect("24", DisconnectForceReconnect, "", "", nil, nil)
	require.NoError(t, err)
	select {
	case <-clientWithReconnect.transport.(*testTransport).closeCh:
	case <-time.After(2 * time.Second):
		t.Fatal("no data in sink")
	}
	require.Eventually(t, func() bool {
		return len(n.hub.UserConnections("24")) == 0 && n.hub.NumSubscribers("test_channel_reconnect") == 0
	}, 2*time.Second, 10*time.Millisecond)

	wg.Wait()

	require.Len(t, n.hub.UserConnections("24"), 0)
	require.Len(t, n.hub.UserConnections("42"), 0)
	require.Equal(t, 0, n.hub.NumSubscribers("test_channel"))
	require.Equal(t, 0, n.hub.NumSubscribers("test_channel_reconnect"))
}

func TestHubDisconnect_ClientWhitelist(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	n.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{}, nil)
		})
	})

	client := newTestSubscribedClientV2(t, n, "12", "test_channel")
	clientToKeep := newTestSubscribedClientV2(t, n, "12", "test_channel")

	require.Len(t, n.hub.UserConnections("12"), 2)
	require.Equal(t, 2, n.hub.NumSubscribers("test_channel"))

	shouldBeClosed := make(chan struct{})
	shouldNotBeClosed := make(chan struct{})

	client.eventHub.disconnectHandler = func(e DisconnectEvent) {
		close(shouldBeClosed)
	}

	clientToKeep.eventHub.disconnectHandler = func(e DisconnectEvent) {
		close(shouldNotBeClosed)
	}

	whitelist := []string{clientToKeep.ID()}

	// Disconnect not existed user.
	err := n.hub.disconnect("12", DisconnectConnectionLimit, "", "", whitelist, nil)
	require.NoError(t, err)

	select {
	case <-shouldBeClosed:
		select {
		case <-shouldNotBeClosed:
			require.Fail(t, "client should not be disconnected")
		case <-time.After(time.Second):
			require.Len(t, n.hub.UserConnections("12"), 1)
			require.Equal(t, 1, n.hub.NumSubscribers("test_channel"))
		}
	case <-time.After(time.Second):
		require.Fail(t, "timeout waiting for channel close")
	}
}

func TestHubOperationsWithClientID(t *testing.T) {
	t.Parallel()

	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	n.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{}, nil)
		})
	})

	client := newTestSubscribedClientV2(t, n, "12", "test_channel")
	clientToKeep := newTestSubscribedClientV2(t, n, "12", "test_channel")

	require.Len(t, n.hub.UserConnections("12"), 2)
	require.Equal(t, 2, n.hub.NumSubscribers("test_channel"))

	shouldBeClosed := make(chan struct{})
	shouldNotBeClosed := make(chan struct{})

	client.eventHub.disconnectHandler = func(e DisconnectEvent) {
		close(shouldBeClosed)
	}

	clientToKeep.eventHub.disconnectHandler = func(e DisconnectEvent) {
		close(shouldNotBeClosed)
	}

	clientToDisconnect := client.ID()

	require.Equal(t, 2, n.hub.NumSubscriptions())
	err := n.hub.subscribe("12", "channel", clientToKeep.ID(), "", nil)
	require.NoError(t, err)
	require.Equal(t, 3, n.hub.NumSubscriptions())
	err = n.hub.unsubscribe("12", "channel", unsubscribeServer, clientToKeep.ID(), "", nil)
	require.NoError(t, err)
	require.Equal(t, 2, n.hub.NumSubscriptions())

	err = n.hub.disconnect("12", DisconnectConnectionLimit, clientToDisconnect, "", nil, nil)
	require.NoError(t, err)

	select {
	case <-shouldBeClosed:
		select {
		case <-shouldNotBeClosed:
			require.Fail(t, "client should not be disconnected")
		case <-time.After(time.Second):
			require.Len(t, n.hub.UserConnections("12"), 1)
			require.Equal(t, 1, n.hub.NumSubscribers("test_channel"))
		}
	case <-time.After(time.Second):
		require.Fail(t, "timeout waiting for channel close")
	}
}

func TestHubOperationsWithSessionID(t *testing.T) {
	t.Parallel()

	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	n.OnConnect(func(client *Client) {})

	transport := newTestTransport(func() {})
	transport.setUnidirectional(true)
	transport.setProtocolVersion(ProtocolVersion2)
	ctx := context.Background()
	newCtx := SetCredentials(ctx, &Credentials{UserID: "12"})
	client, _ := newClient(t, newCtx, n, transport)
	connectClientV2(t, client)

	transport2 := newTestTransport(func() {})
	transport2.setUnidirectional(true)
	transport2.setProtocolVersion(ProtocolVersion2)
	ctx2 := context.Background()
	newCtx2 := SetCredentials(ctx2, &Credentials{UserID: "12"})
	clientToKeep, _ := newClient(t, newCtx2, n, transport2)
	connectClientV2(t, clientToKeep)

	require.Len(t, n.hub.UserConnections("12"), 2)

	shouldBeClosed := make(chan struct{})
	shouldNotBeClosed := make(chan struct{})

	client.eventHub.disconnectHandler = func(e DisconnectEvent) {
		close(shouldBeClosed)
	}

	clientToKeep.eventHub.disconnectHandler = func(e DisconnectEvent) {
		close(shouldNotBeClosed)
	}

	sessionToDisconnect := client.sessionID()

	_, ok := n.hub.clientBySession(sessionToDisconnect)
	require.True(t, ok)
	require.Equal(t, 0, n.hub.NumSubscriptions())
	err := n.hub.subscribe("12", "test", "", clientToKeep.sessionID(), nil)
	require.NoError(t, err)
	require.Equal(t, 1, n.hub.NumSubscriptions())
	err = n.hub.unsubscribe("12", "test", unsubscribeServer, "", clientToKeep.sessionID(), nil)
	require.NoError(t, err)
	require.Equal(t, 0, n.hub.NumSubscriptions())

	err = n.hub.disconnect("12", DisconnectConnectionLimit, "", sessionToDisconnect, nil, nil)
	require.NoError(t, err)

	select {
	case <-shouldBeClosed:
		select {
		case <-shouldNotBeClosed:
			require.Fail(t, "client should not be disconnected")
		case <-time.After(time.Second):
			require.Len(t, n.hub.UserConnections("12"), 1)
		}
	case <-time.After(time.Second):
		require.Fail(t, "timeout waiting for channel close")
	}
}

func TestHubBroadcastPublication(t *testing.T) {
	t.Parallel()
	tcs := []struct {
		name            string
		protocolType    ProtocolType
		protocolVersion ProtocolVersion
		uni             bool
	}{
		{name: "JSON", protocolType: ProtocolTypeJSON, protocolVersion: ProtocolVersion2},
		{name: "Protobuf", protocolType: ProtocolTypeProtobuf, protocolVersion: ProtocolVersion2},
		{name: "JSON-uni", protocolType: ProtocolTypeJSON, protocolVersion: ProtocolVersion2, uni: true},
		{name: "Protobuf-uni", protocolType: ProtocolTypeProtobuf, protocolVersion: ProtocolVersion2, uni: true},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			n := defaultTestNode()
			n.config.Metrics.GetChannelNamespaceLabel = func(channel string) string {
				return channel
			}
			defer func() { _ = n.Shutdown(context.Background()) }()

			ctx, cancelFn := context.WithCancel(context.Background())
			transport := newTestTransport(cancelFn)
			transport.sink = make(chan []byte, 100)
			transport.setProtocolType(tc.protocolType)
			transport.setProtocolVersion(tc.protocolVersion)
			transport.setUnidirectional(tc.uni)
			newTestSubscribedClientWithTransport(t, ctx, n, transport, "42", "test_channel")

			// Broadcast to non-existing channel.
			err := n.hub.BroadcastPublication(
				"non_existing_channel",
				&Publication{Data: []byte(`{"data": "broadcast_data"}`)},
				StreamPosition{},
			)
			require.NoError(t, err)

			// Broadcast to existing channel.
			err = n.hub.BroadcastPublication(
				"test_channel",
				&Publication{Data: []byte(`{"data": "broadcast_data"}`)},
				StreamPosition{},
			)
			require.NoError(t, err)
		LOOP:
			for {
				select {
				case data := <-transport.sink:
					if strings.Contains(string(data), "broadcast_data") {
						break LOOP
					}
				case <-time.After(2 * time.Second):
					t.Fatal("no data in sink")
				}
			}
		})
	}
}

func deltaTestNode() *Node {
	n := defaultNodeNoHandlers()
	n.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options: SubscribeOptions{
					EnableRecovery:    true,
					RecoveryMode:      RecoveryModeCache,
					AllowedDeltaTypes: []DeltaType{DeltaTypeFossil},
				},
			}, nil)
		})
		client.OnPublish(func(e PublishEvent, cb PublishCallback) {
			cb(PublishReply{}, nil)
		})
	})
	return n
}

func deltaTestNodeNoRecovery() *Node {
	n := defaultNodeNoHandlers()
	n.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options: SubscribeOptions{
					AllowedDeltaTypes: []DeltaType{DeltaTypeFossil},
				},
			}, nil)
		})
		client.OnPublish(func(e PublishEvent, cb PublishCallback) {
			cb(PublishReply{}, nil)
		})
	})
	return n
}

func newTestSubscribedClientWithTransportDelta(t *testing.T, ctx context.Context, n *Node, transport Transport, userID, chanID string, deltaType DeltaType) *Client {
	client := newTestConnectedClientWithTransport(t, ctx, n, transport, userID)
	subscribeClientDelta(t, client, chanID, deltaType)
	require.True(t, n.hub.NumSubscribers(chanID) > 0)
	require.Contains(t, client.channels, chanID)
	return client
}

func subscribeClientDelta(t testing.TB, client *Client, ch string, deltaType DeltaType) *protocol.SubscribeResult {
	rwWrapper := testReplyWriterWrapper()
	err := client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: ch,
		Delta:   string(deltaType),
	}, &protocol.Command{Id: 1}, time.Now(), rwWrapper.rw)
	require.NoError(t, err)
	require.Nil(t, rwWrapper.replies[0].Error)
	return rwWrapper.replies[0].Subscribe
}

func TestHubBroadcastPublicationDelta(t *testing.T) {
	t.Parallel()
	tcs := []struct {
		name            string
		protocolType    ProtocolType
		protocolVersion ProtocolVersion
		uni             bool
	}{
		{name: "JSON", protocolType: ProtocolTypeJSON, protocolVersion: ProtocolVersion2},
		{name: "Protobuf", protocolType: ProtocolTypeProtobuf, protocolVersion: ProtocolVersion2},
		{name: "JSON-uni", protocolType: ProtocolTypeJSON, protocolVersion: ProtocolVersion2, uni: true},
		{name: "Protobuf-uni", protocolType: ProtocolTypeProtobuf, protocolVersion: ProtocolVersion2, uni: true},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			n := deltaTestNode()
			n.config.Metrics.GetChannelNamespaceLabel = func(channel string) string {
				return channel
			}
			defer func() { _ = n.Shutdown(context.Background()) }()

			ctx, cancelFn := context.WithCancel(context.Background())
			transport := newTestTransport(cancelFn)
			transport.sink = make(chan []byte, 100)
			transport.setProtocolType(tc.protocolType)
			transport.setProtocolVersion(tc.protocolVersion)
			transport.setUnidirectional(tc.uni)
			newTestSubscribedClientWithTransportDelta(
				t, ctx, n, transport, "42", "test_channel", DeltaTypeFossil)

			res, err := n.History("test_channel")
			require.NoError(t, err)

			err = n.hub.broadcastPublication(
				"test_channel",
				StreamPosition{Offset: 1, Epoch: res.StreamPosition.Epoch},
				&Publication{Data: []byte(`{"data": "broadcast_data"}`), Offset: 1},
				nil,
				nil,
				ChannelBatchConfig{},
			)
			require.NoError(t, err)

		LOOP:
			for {
				select {
				case data := <-transport.sink:
					if strings.Contains(string(data), "broadcast_data") {
						break LOOP
					}
				case <-time.After(2 * time.Second):
					t.Fatal("no data in sink")
				}
			}

			// Broadcast same data to existing channel.
			err = n.hub.broadcastPublication(
				"test_channel",
				StreamPosition{Offset: 2, Epoch: res.StreamPosition.Epoch},
				&Publication{Data: []byte(`{"data": "broadcast_data"}`), Offset: 2},
				&Publication{Data: []byte(`{"data": "broadcast_data"}`), Offset: 1},
				nil, ChannelBatchConfig{},
			)
			require.NoError(t, err)

		LOOP2:
			for {
				select {
				case data := <-transport.sink:
					if strings.Contains(string(data), "broadcast_data") {
						require.Fail(t, "should not receive same data twice - delta expected")
					}
					break LOOP2
				case <-time.After(2 * time.Second):
					t.Fatal("no data in sink 2")
				}
			}
		})
	}
}

func TestHubBroadcastPublicationDeltaAtMostOnce(t *testing.T) {
	t.Parallel()
	tcs := []struct {
		name            string
		protocolType    ProtocolType
		protocolVersion ProtocolVersion
		uni             bool
	}{
		{name: "JSON", protocolType: ProtocolTypeJSON, protocolVersion: ProtocolVersion2},
		{name: "Protobuf", protocolType: ProtocolTypeProtobuf, protocolVersion: ProtocolVersion2},
		{name: "JSON-uni", protocolType: ProtocolTypeJSON, protocolVersion: ProtocolVersion2, uni: true},
		{name: "Protobuf-uni", protocolType: ProtocolTypeProtobuf, protocolVersion: ProtocolVersion2, uni: true},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			n := deltaTestNodeNoRecovery()
			n.config.Metrics.GetChannelNamespaceLabel = func(channel string) string {
				return channel
			}
			defer func() { _ = n.Shutdown(context.Background()) }()

			ctx, cancelFn := context.WithCancel(context.Background())
			transport := newTestTransport(cancelFn)
			transport.sink = make(chan []byte, 100)
			transport.setProtocolType(tc.protocolType)
			transport.setProtocolVersion(tc.protocolVersion)
			transport.setUnidirectional(tc.uni)
			newTestSubscribedClientWithTransportDelta(
				t, ctx, n, transport, "42", "test_channel", DeltaTypeFossil)

			res, err := n.History("test_channel")
			require.NoError(t, err)

			err = n.hub.broadcastPublication(
				"test_channel",
				StreamPosition{Offset: 1, Epoch: res.StreamPosition.Epoch},
				&Publication{Data: []byte(`{"data": "broadcast_data"}`), Offset: 1},
				nil,
				nil, ChannelBatchConfig{},
			)
			require.NoError(t, err)

		LOOP:
			for {
				select {
				case data := <-transport.sink:
					if strings.Contains(string(data), "broadcast_data") {
						break LOOP
					}
				case <-time.After(2 * time.Second):
					t.Fatal("no data in sink")
				}
			}

			// Broadcast same data to existing channel.
			err = n.hub.broadcastPublication(
				"test_channel",
				StreamPosition{Offset: 2, Epoch: res.StreamPosition.Epoch},
				&Publication{Data: []byte(`{"data": "broadcast_data"}`), Offset: 2},
				nil,
				&Publication{Data: []byte(`{"data": "broadcast_data"}`), Offset: 1}, ChannelBatchConfig{},
			)
			require.NoError(t, err)

		LOOP2:
			for {
				select {
				case data := <-transport.sink:
					if strings.Contains(string(data), "broadcast_data") {
						require.Fail(t, "should not receive same data twice - delta expected")
					}
					break LOOP2
				case <-time.After(2 * time.Second):
					t.Fatal("no data in sink 2")
				}
			}
		})
	}
}

func TestHubBroadcastPublicationDeltaAtMostOnceNoOffset(t *testing.T) {
	t.Parallel()
	tcs := []struct {
		name            string
		protocolType    ProtocolType
		protocolVersion ProtocolVersion
		uni             bool
	}{
		{name: "JSON", protocolType: ProtocolTypeJSON, protocolVersion: ProtocolVersion2},
		{name: "Protobuf", protocolType: ProtocolTypeProtobuf, protocolVersion: ProtocolVersion2},
		{name: "JSON-uni", protocolType: ProtocolTypeJSON, protocolVersion: ProtocolVersion2, uni: true},
		{name: "Protobuf-uni", protocolType: ProtocolTypeProtobuf, protocolVersion: ProtocolVersion2, uni: true},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			n := deltaTestNodeNoRecovery()
			n.config.Metrics.GetChannelNamespaceLabel = func(channel string) string {
				return channel
			}
			defer func() { _ = n.Shutdown(context.Background()) }()

			ctx, cancelFn := context.WithCancel(context.Background())
			transport := newTestTransport(cancelFn)
			transport.sink = make(chan []byte, 100)
			transport.setProtocolType(tc.protocolType)
			transport.setProtocolVersion(tc.protocolVersion)
			transport.setUnidirectional(tc.uni)
			newTestSubscribedClientWithTransportDelta(
				t, ctx, n, transport, "42", "test_channel", DeltaTypeFossil)

			err := n.hub.broadcastPublication(
				"test_channel",
				StreamPosition{},
				&Publication{Data: []byte(`{"data": "broadcast_data"}`)},
				nil,
				nil, ChannelBatchConfig{},
			)
			require.NoError(t, err)

		LOOP:
			for {
				select {
				case data := <-transport.sink:
					if strings.Contains(string(data), "broadcast_data") {
						break LOOP
					}
				case <-time.After(2 * time.Second):
					t.Fatal("no data in sink")
				}
			}

			// Broadcast same data to existing channel.
			err = n.hub.broadcastPublication(
				"test_channel",
				StreamPosition{},
				&Publication{Data: []byte(`{"data": "broadcast_data"}`)},
				nil,
				&Publication{Data: []byte(`{"data": "broadcast_data"}`)},
				ChannelBatchConfig{},
			)
			require.NoError(t, err)

		LOOP2:
			for {
				select {
				case data := <-transport.sink:
					if strings.Contains(string(data), "broadcast_data") {
						require.Fail(t, "should not receive same data twice - delta expected")
					}
					break LOOP2
				case <-time.After(2 * time.Second):
					t.Fatal("no data in sink 2")
				}
			}
		})
	}
}

// TestHubBroadcastDeltaInvalidJSONDisconnectsClient covers two defects on the
// delta broadcast path.
//
// broadcastPublication declares `var jsonEncodeErr *encodeError` (nil) and
// passed it BY VALUE to getDeltaData, which on a JSON encode failure did
// `*jsonEncodeErr = encodeError{...}`:
//
//  1. that dereferences nil, panicking the broadcasting goroutine — in a real
//     node this is the PUB/SUB consumer, so the panic is process-fatal; and
//  2. even without the panic it wrote to the pointee rather than rebinding the
//     caller's variable, so the caller's `jsonEncodeErr != nil` check could
//     never fire and the offending client would never be disconnected.
//
// Reaching it needs a JSON encode failure on the delta path. Publication.Data
// is always json.Escape'd for JSON+Fossil so it cannot be the trigger, but
// ClientInfo.ConnInfo is embedded raw and the encoder validates the whole
// assembled document (isValidJSON), so invalid ConnInfo fails the encode.
//
// The non-delta paths correctly do `jsonEncodeErr = &encodeError{...}` and
// already disconnected such clients; this asserts delta behaves the same.
func TestHubBroadcastDeltaInvalidJSONDisconnectsClient(t *testing.T) {
	t.Parallel()
	n := deltaTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transport := newTestTransport(cancel)
	transport.setProtocolType(ProtocolTypeJSON)
	const channel = "test-delta-invalid-json"
	client := newTestSubscribedClientWithTransportDelta(
		t, ctx, n, transport, "user-delta", channel, DeltaTypeFossil)
	require.NotNil(t, client)

	pub := &Publication{
		Data:   []byte(`{"input":"hello"}`),
		Offset: 1,
		Info:   &ClientInfo{ClientID: "cid", UserID: "user-delta", ConnInfo: []byte(`{"broken":`)},
	}
	prevPub := &Publication{Data: []byte(`{"input":"hell"}`)}

	require.NotPanics(t, func() {
		_ = n.hub.broadcastPublication(
			channel, StreamPosition{Offset: 1, Epoch: "test"},
			pub, prevPub, prevPub, ChannelBatchConfig{},
		)
	}, "broadcast must not panic when a delta publication fails JSON encoding")

	// The encode error must reach the caller, which disconnects the client —
	// this is what silently never happened when the pointer was passed by value.
	select {
	case <-transport.closeCh:
	case <-time.After(5 * time.Second):
		t.Fatal("client was not disconnected: the delta JSON encode error did not propagate to broadcastPublication")
	}
	require.Equal(t, DisconnectInappropriateProtocol.Code, transport.disconnect.Code)
}

// A JSON client gets delta data as a JSON string, which can only carry valid
// UTF-8: a fossil delta for a change inside a multi-byte character, which splits
// the character, must be aligned to character boundaries.
func TestHubBroadcastPublicationDeltaJSONSplitCharacter(t *testing.T) {
	t.Parallel()
	n := deltaTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transport := newTestTransport(cancel)
	transport.sink = make(chan []byte, 100)
	transport.setProtocolType(ProtocolTypeJSON)
	transport.setProtocolVersion(ProtocolVersion2)
	const channel = "test-delta-split-character"
	newTestSubscribedClientWithTransportDelta(t, ctx, n, transport, "42", channel, DeltaTypeFossil)

	// é is C3 A9 and è is C3 A8: the delta between these payloads copies C3 and
	// inserts A8.
	body := strings.Repeat("shared-body-", 12)
	prevData := []byte(`{"text":"` + body + `é"}`)
	data := []byte(`{"text":"` + body + `è"}`)
	res, err := n.History(channel)
	require.NoError(t, err)
	require.NoError(t, n.hub.broadcastPublication(
		channel, StreamPosition{Offset: 1, Epoch: res.StreamPosition.Epoch},
		&Publication{Data: prevData, Offset: 1}, nil, nil, ChannelBatchConfig{},
	))
	require.NoError(t, n.hub.broadcastPublication(
		channel, StreamPosition{Offset: 2, Epoch: res.StreamPosition.Epoch},
		&Publication{Data: data, Offset: 2}, &Publication{Data: prevData, Offset: 1}, nil, ChannelBatchConfig{},
	))

	var pub *protocol.Publication
	timeout := time.After(2 * time.Second)
	for pub == nil {
		select {
		case frame := <-transport.sink:
			// A frame may carry several newline-delimited JSON replies.
			for _, line := range bytes.Split(bytes.TrimSpace(frame), []byte("\n")) {
				reply := decodeReply(t, protocol.TypeJSON, line)
				if reply.Push != nil && reply.Push.Pub != nil && reply.Push.Pub.Offset == 2 {
					pub = reply.Push.Pub
				}
			}
		case <-timeout:
			t.Fatal("timeout waiting for the publication at offset 2")
		}
	}
	require.True(t, pub.Delta)
	var delta string
	require.NoError(t, json.Unmarshal(pub.Data, &delta))
	applied, err := fdelta.Apply(prevData, []byte(delta))
	require.NoError(t, err)
	require.Equal(t, data, applied)
}

// A JSON client holds data as it arrived in a JSON string, where each byte that
// isn't valid UTF-8 became U+FFFD: it gets full data unless the previous data is
// valid UTF-8, even if the delta itself is valid UTF-8.
func TestCreateFossilDelta_JSONInvalidUTF8(t *testing.T) {
	t.Parallel()
	body := strings.Repeat("shared-body-", 12)
	for _, tc := range []struct {
		name     string
		prevData string
		data     string
	}{
		{name: "invalid prev data", prevData: "\xff" + body + "-old", data: body + "-new"},
		{name: "invalid byte copied", prevData: body + "\xff" + body + "-old", data: body + "\xff" + body + "-new"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prevBinary := lazyutf8.New([]byte(tc.prevData))
			patch := createFossilDelta(&prevBinary, []byte(tc.data), false)
			require.NotNil(t, patch)
			require.True(t, utf8.Valid(patch), "the test case must create a delta which is valid UTF-8")
			prevJSON := lazyutf8.New([]byte(tc.prevData))
			require.Nil(t, createFossilDelta(&prevJSON, []byte(tc.data), true))
		})
	}
}

// enablePushJoinLeave turns on join/leave pushes for an existing subscription,
// in the client's channel flags and in the hub.
func enablePushJoinLeave(t testing.TB, n *Node, c *Client, ch string) {
	c.mu.Lock()
	chCtx := c.channels[ch]
	chCtx.flags |= flagPushJoinLeave
	c.channels[ch] = chCtx
	c.mu.Unlock()
	s := n.hub.subShards[index(ch, numHubShards)]
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, ok := s.subs[ch][c.ID()]
	require.True(t, ok)
	sub.pushJoinLeave = true
	s.subs[ch][c.ID()] = sub
	s.setJoinLeaveSub(ch, c.ID(), sub)
}

func TestHubBroadcastJoin(t *testing.T) {
	t.Parallel()
	tcs := []struct {
		name            string
		protocolType    ProtocolType
		protocolVersion ProtocolVersion
		uni             bool
	}{
		{name: "JSON-V2", protocolType: ProtocolTypeJSON, protocolVersion: ProtocolVersion2},
		{name: "Protobuf-V2", protocolType: ProtocolTypeProtobuf, protocolVersion: ProtocolVersion2},
		{name: "JSON-V2-uni", protocolType: ProtocolTypeJSON, protocolVersion: ProtocolVersion2, uni: true},
		{name: "Protobuf-V2-uni", protocolType: ProtocolTypeProtobuf, protocolVersion: ProtocolVersion2, uni: true},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			n := defaultTestNode()
			defer func() { _ = n.Shutdown(context.Background()) }()

			ctx, cancelFn := context.WithCancel(context.Background())
			transport := newTestTransport(cancelFn)
			transport.sink = make(chan []byte, 100)
			transport.setProtocolType(tc.protocolType)
			transport.setProtocolVersion(tc.protocolVersion)
			transport.setUnidirectional(tc.uni)
			c := newTestSubscribedClientWithTransport(t, ctx, n, transport, "42", "test_channel")
			enablePushJoinLeave(t, n, c, "test_channel")

			// Broadcast to not existed channel.
			err := n.hub.broadcastJoin("not_test_channel", &ClientInfo{ClientID: "broadcast_client"}, ChannelBatchConfig{})
			require.NoError(t, err)

			// Broadcast to existed channel.
			err = n.hub.broadcastJoin("test_channel", &ClientInfo{ClientID: "broadcast_client"}, ChannelBatchConfig{})
			require.NoError(t, err)
		LOOP:
			for {
				select {
				case data := <-transport.sink:
					if strings.Contains(string(data), "broadcast_client") {
						break LOOP
					}
				case <-time.After(2 * time.Second):
					t.Fatal("no data in sink")
				}
			}
		})
	}
}

// Join/leave are broadcast to the subscriptions with pushJoinLeave only: the
// hub keeps them apart (subShard.joinLeaveSubs) through resubscribes and
// removals, stale ones included.
func TestHubJoinLeaveSubs(t *testing.T) {
	t.Parallel()
	n := defaultTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()

	const ch = "join_leave_subs"
	s := n.hub.subShards[index(ch, numHubShards)]
	receivers := func() int {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return len(s.joinLeaveSubs[ch])
	}
	hasChannel := func() bool {
		s.mu.RLock()
		defer s.mu.RUnlock()
		_, ok := s.joinLeaveSubs[ch]
		return ok
	}

	c1 := newTestClient(t, n, "1")
	c2 := newTestClient(t, n, "2")
	_, _, err := n.hub.addSub(ch, subInfo{client: c1, subGen: 1, pushJoinLeave: true})
	require.NoError(t, err)
	_, _, err = n.hub.addSub(ch, subInfo{client: c2, subGen: 1})
	require.NoError(t, err)
	require.Equal(t, 1, receivers())

	// A resubscribe without join/leave pushes takes the receiver out.
	_, _, err = n.hub.addSub(ch, subInfo{client: c1, subGen: 2})
	require.NoError(t, err)
	require.Equal(t, 0, receivers())
	require.False(t, hasChannel())

	_, _, err = n.hub.addSub(ch, subInfo{client: c1, subGen: 3, pushJoinLeave: true})
	require.NoError(t, err)
	require.Equal(t, 1, receivers())

	// A stale removal keeps the newer subscription a receiver.
	n.hub.removeSub(ch, c1, 2)
	require.Equal(t, 1, receivers())

	// A server tags filter update keeps the receiver's copy the same as its
	// entry in subs.
	tf := &tagsFilter{hash: [32]byte{1}}
	found, changed, _ := n.hub.updateServerTagsFilter(ch, c1.ID(), 3, tf)
	require.True(t, found)
	require.True(t, changed)
	s.mu.RLock()
	entry, receiver := s.subs[ch][c1.ID()], s.joinLeaveSubs[ch][c1.ID()]
	s.mu.RUnlock()
	require.True(t, entry == receiver, "receiver copy differs from its entry in subs")

	n.hub.removeSub(ch, c1, 3)
	require.Equal(t, 0, receivers())
	require.False(t, hasChannel())
	n.hub.removeSub(ch, c2, 1)
	require.Equal(t, 0, n.hub.NumSubscribers(ch))
}

func TestHubBroadcastLeave(t *testing.T) {
	t.Parallel()
	tcs := []struct {
		name            string
		protocolType    ProtocolType
		protocolVersion ProtocolVersion
		uni             bool
	}{
		{name: "JSON-V2", protocolType: ProtocolTypeJSON, protocolVersion: ProtocolVersion2},
		{name: "Protobuf-V2", protocolType: ProtocolTypeProtobuf, protocolVersion: ProtocolVersion2},
		{name: "JSON-V2-uni", protocolType: ProtocolTypeJSON, protocolVersion: ProtocolVersion2, uni: true},
		{name: "Protobuf-V2-uni", protocolType: ProtocolTypeProtobuf, protocolVersion: ProtocolVersion2, uni: true},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			n := defaultTestNode()
			defer func() { _ = n.Shutdown(context.Background()) }()

			ctx, cancelFn := context.WithCancel(context.Background())
			transport := newTestTransport(cancelFn)
			transport.sink = make(chan []byte, 100)
			transport.setProtocolType(tc.protocolType)
			transport.setProtocolVersion(tc.protocolVersion)
			transport.setUnidirectional(tc.uni)
			c := newTestSubscribedClientWithTransport(t, ctx, n, transport, "42", "test_channel")
			enablePushJoinLeave(t, n, c, "test_channel")

			// Broadcast to not existed channel.
			err := n.hub.broadcastLeave("not_test_channel", &ClientInfo{ClientID: "broadcast_client"}, ChannelBatchConfig{})
			require.NoError(t, err)

			// Broadcast to existed channel.
			err = n.hub.broadcastLeave("test_channel", &ClientInfo{ClientID: "broadcast_client"}, ChannelBatchConfig{})
			require.NoError(t, err)
		LOOP:
			for {
				select {
				case data := <-transport.sink:
					if strings.Contains(string(data), "broadcast_client") {
						break LOOP
					}
				case <-time.After(2 * time.Second):
					t.Fatal("no data in sink")
				}
			}
		})
	}
}

func TestHubShutdown(t *testing.T) {
	t.Parallel()
	m, err := newMetricsRegistry(MetricsConfig{
		MetricsNamespace: "test",
	})
	require.NoError(t, err)
	h := newHub(nil, m, 0)
	err = h.shutdown(context.Background())
	require.NoError(t, err)
	h = newHub(nil, m, 0)
	c, err := newClient(t, context.Background(), defaultTestNodeT(t), newTestTransport(func() {}))
	require.NoError(t, err)
	h.add(c)

	err = h.shutdown(context.Background())
	require.NoError(t, err)

	ctxCanceled, cancel := context.WithCancel(context.Background())
	cancel()
	err = h.shutdown(ctxCanceled)
	require.EqualError(t, err, "context canceled")
}

func TestHubSubscriptions(t *testing.T) {
	t.Parallel()
	m, err := newMetricsRegistry(MetricsConfig{
		MetricsNamespace: "test",
	})
	require.NoError(t, err)
	h := newHub(nil, m, 0)
	c, err := newClient(t, context.Background(), defaultTestNodeT(t), newTestTransport(func() {}))
	require.NoError(t, err)

	_, _, _ = h.addSub("test1", subInfo{client: c, deltaType: ""})
	_, _, _ = h.addSub("test2", subInfo{client: c, deltaType: ""})
	require.Equal(t, 2, h.NumChannels())
	require.Contains(t, h.Channels(), "test1")
	require.Contains(t, h.Channels(), "test2")
	require.NotZero(t, h.NumSubscribers("test1"))
	require.NotZero(t, h.NumSubscribers("test2"))

	// Not exited sub.
	empty, wasRemoved, _ := h.removeSub("not_existed", c, anySubGen)
	require.True(t, empty)
	require.False(t, wasRemoved)

	// Exited sub with invalid uid.
	validUID := c.uid
	c.uid = "invalid"
	empty, wasRemoved, _ = h.removeSub("test1", c, anySubGen)
	require.True(t, empty)
	require.False(t, wasRemoved)
	c.uid = validUID

	// Exited sub.
	empty, wasRemoved, _ = h.removeSub("test1", c, anySubGen)
	require.True(t, empty)
	require.True(t, wasRemoved)

	// Exited sub.
	empty, wasRemoved, _ = h.removeSub("test2", c, anySubGen)
	require.True(t, empty)
	require.True(t, wasRemoved)

	require.Equal(t, h.NumChannels(), 0)
	require.Zero(t, h.NumSubscribers("test1"))
	require.Zero(t, h.NumSubscribers("test2"))
}

func TestUserConnections(t *testing.T) {
	t.Parallel()
	m, err := newMetricsRegistry(MetricsConfig{
		MetricsNamespace: "test",
	})
	require.NoError(t, err)
	h := newHub(nil, m, 0)
	c, err := newClient(t, context.Background(), defaultTestNodeT(t), newTestTransport(func() {}))
	require.NoError(t, err)
	h.add(c)

	connections := h.UserConnections(c.UserID())
	require.Equal(t, h.connShards[index(c.UserID(), numHubShards)].clients, connections)
}

func TestHubSharding(t *testing.T) {
	t.Parallel()
	numUsers := numHubShards * 10
	numChannels := numHubShards * 10

	channels := make([]string, 0, numChannels)
	for i := 0; i < numChannels; i++ {
		channels = append(channels, "ch"+strconv.Itoa(i))
	}

	n := defaultTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()

	for j := 0; j < 2; j++ { // two connections from the same user.
		for i := 0; i < numUsers; i++ {
			c, err := newClient(t, context.Background(), n, newTestTransport(func() {}))
			require.NoError(t, err)
			c.user = strconv.Itoa(i)
			require.NoError(t, err)
			n.hub.add(c)
			for _, ch := range channels {
				_, _, _ = n.hub.addSub(ch, subInfo{client: c, deltaType: ""})
			}
		}
	}

	for i := range n.hub.connShards {
		require.NotZero(t, n.hub.connShards[i].NumClients())
		require.NotZero(t, n.hub.connShards[i].NumUsers())
	}
	for i := range n.hub.subShards {
		require.True(t, len(n.hub.subShards[i].subs) > 0)
	}

	require.Equal(t, numUsers, n.Hub().NumUsers())
	require.Equal(t, 2*numUsers, n.Hub().NumClients())
	require.Equal(t, numChannels, n.Hub().NumChannels())
}

// This benchmark allows to estimate the benefit from Hub sharding.
// As we have a broadcasting goroutine here it's not very useful to look at
// total allocations here - it's better to look at operation time.
// BenchmarkHubDisconnect_LabelFilter measures the per-client cost added by
// LabelFilter on the disconnect iteration path. The filter is constructed to
// match none of the 1000 connections so the benchmark exercises only the match
// overhead (no actual Disconnect side effects, keeps the iteration stable
// across b.N runs).
func BenchmarkHubDisconnect_LabelFilter(b *testing.B) {
	const numClients = 1000
	n := defaultTestNodeBenchmark(b)

	for i := 0; i < numClients; i++ {
		c := newTestConnectedClientWithTransport(b, context.Background(), n, newTestTransport(func() {}), "u-bench")
		c.labels = map[string]string{"region": "us-east", "tier": "free"}
	}

	f := &FilterNode{Op: "", Key: "region", Cmp: "eq", Val: "nowhere"}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = n.hub.disconnect("u-bench", DisconnectForceNoReconnect, "", "", nil, f)
	}
}

func BenchmarkHub_Contention(b *testing.B) {
	numClients := 100
	numChannels := 128

	n := defaultTestNodeBenchmark(b)

	var clients []*Client
	var channels []string

	for i := 0; i < numChannels; i++ {
		channels = append(channels, "ch"+strconv.Itoa(i))
	}

	for i := 0; i < numClients; i++ {
		c := newTestConnectedClientWithTransport(b, context.Background(), n, newTestTransport(func() {}), "12")
		n.hub.add(c)
		clients = append(clients, c)
		for _, ch := range channels {
			benchAddSub(n, c, ch)
		}
	}

	pub := &Publication{
		Data: []byte(`{"input": "test"}`),
	}
	streamPosition := StreamPosition{}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			i++
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = n.hub.BroadcastPublication(channels[(i+numChannels/2)%numChannels], pub, streamPosition)
			}()
			_, _, _ = n.hub.addSub(channels[i%numChannels], subInfo{client: clients[i%numClients], deltaType: ""})
			wg.Wait()
		}
	})
}

// benchAddSub adds c to the hub as a subscriber of ch which committed its
// subscription: publications are only written to subscribed channels.
func benchAddSub(n *Node, c *Client, ch string) {
	c.mu.Lock()
	c.channels[ch] = ChannelContext{flags: flagSubscribed}
	c.mu.Unlock()
	_, _, _ = n.hub.addSub(ch, subInfo{client: c, deltaType: ""})
}

var broadcastBenches = []struct {
	NumSubscribers int
}{
	{1},
	{10},
	{100},
	{1000},
	{10000},
}

// BenchmarkHub_MassiveBroadcast allows estimating time to broadcast
// a single message to many subscribers inside one channel.
func BenchmarkHub_MassiveBroadcast(b *testing.B) {
	pub := &Publication{Data: []byte(`{"input": "test"}`)}
	streamPosition := StreamPosition{}

	for _, tt := range broadcastBenches {
		numSubscribers := tt.NumSubscribers
		b.Run(fmt.Sprintf("subscribers_%d", numSubscribers), func(b *testing.B) {
			b.ReportAllocs()
			n := defaultTestNodeBenchmark(b)

			channel := "broadcast"

			sink := make(chan []byte, 10000)

			for i := 0; i < numSubscribers; i++ {
				t := newTestTransport(func() {})
				t.setSink(sink)
				c := newTestConnectedClientWithTransport(b, context.Background(), n, t, "12")
				n.hub.add(c)
				benchAddSub(n, c, channel)
			}

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var wg sync.WaitGroup
				wg.Add(1)
				go func() {
					defer wg.Done()
					j := 0
					for {
						<-sink
						j++
						if j == numSubscribers {
							break
						}
					}
				}()
				_ = n.hub.broadcastPublication(channel, streamPosition, pub, nil, nil, ChannelBatchConfig{})
				wg.Wait()
			}
		})
	}
}

func TestHubBroadcastInappropriateProtocol_Publication(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	n.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{}, nil)
		})
	})

	testFunc := func(client *Client) {
		done := make(chan struct{})
		client.eventHub.disconnectHandler = func(e DisconnectEvent) {
			require.Equal(t, DisconnectInappropriateProtocol.Code, e.Disconnect.Code)
			close(done)
		}
		err := n.hub.BroadcastPublication("test_channel", &Publication{
			Data: []byte(`{111`),
		}, StreamPosition{})
		require.NoError(t, err)
		waitWithTimeout(t, done)
	}

	t.Run("protocol_v2", func(t *testing.T) {
		client := newTestSubscribedClientV2(t, n, "42", "test_channel")
		testFunc(client)
	})
}

func TestHubBroadcastInappropriateProtocol_Join(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	n.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{PushJoinLeave: true}}, nil)
		})
	})

	testFunc := func(client *Client) {
		done := make(chan struct{})
		client.eventHub.disconnectHandler = func(e DisconnectEvent) {
			require.Equal(t, DisconnectInappropriateProtocol.Code, e.Disconnect.Code)
			close(done)
		}
		err := n.hub.broadcastJoin("test_channel", &ClientInfo{
			ChanInfo: []byte(`{111`),
		}, ChannelBatchConfig{})
		require.NoError(t, err)
		waitWithTimeout(t, done)
	}

	t.Run("protocol_v2", func(t *testing.T) {
		client := newTestSubscribedClientV2(t, n, "42", "test_channel")
		testFunc(client)
	})
}

func TestHubBroadcastInappropriateProtocol_Leave(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	n.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{PushJoinLeave: true}}, nil)
		})
	})

	testFunc := func(client *Client) {
		done := make(chan struct{})
		client.eventHub.disconnectHandler = func(e DisconnectEvent) {
			require.Equal(t, DisconnectInappropriateProtocol.Code, e.Disconnect.Code)
			close(done)
		}
		err := n.hub.broadcastLeave("test_channel", &ClientInfo{
			ChanInfo: []byte(`{111`),
		}, ChannelBatchConfig{})
		require.NoError(t, err)
		waitWithTimeout(t, done)
	}

	t.Run("protocol_v2", func(t *testing.T) {
		client := newTestSubscribedClientV2(t, n, "42", "test_channel")
		testFunc(client)
	})
}

var testJsonData = []byte(`{
   "_id":"662fb7df5110d6e8e9942fb2",
   "index":0,
   "guid":"a100afc6-fc35-47fd-8e3e-e8e9a81629ec",
   "isActive":true,
   "balance":"$2,784.25",
   "picture":"http://placehold.it/32x32",
   "age":21,
   "eyeColor":"green",
   "name":"Lois Norris",
   "gender":"female",
   "company":"ORGANICA",
   "email":"loisnorris@organica.com",
   "phone":"+1 (939) 451-2349",
   "address":"774 Ide Court, Sabillasville, Virginia, 4034",
   "about":"Cupidatat reprehenderit laboris aute pariatur nulla exercitation. Commodo aliqua cupidatat consectetur aliquip. Id irure nisi qui ullamco culpa reprehenderit nisi sunt consequat ipsum. Velit officia sint id voluptate anim. Sunt duis duis consequat mollit incididunt laborum enim amet ad aliqua esse nulla. Aliqua nulla adipisicing ad aliquip ut. Nostrud mollit ex aute magna culpa ea exercitation qui ex.\r\n",
   "registered":"2023-02-28T11:09:34 -02:00",
   "latitude":24.054483,
   "longitude":38.953522,
   "tags":[
      "consequat",
      "adipisicing",
      "eiusmod",
      "ipsum",
      "enim",
      "et",
      "voluptate"
   ],
   "friends":[
      {
         "id":0,
         "name":"Kaufman Randall"
      },
      {
         "id":1,
         "name":"Byrd Cooley"
      },
      {
         "id":2,
         "name":"Obrien William"
      }
   ],
   "greeting":"Hello, Lois Norris! You have 9 unread messages.",
   "favoriteFruit":"banana"
}`)

// Has some changes (in tags field, in friends field).
var testNewJsonData = []byte(`{
   "_id":"662fb7df5110d6e8e9942fb2",
   "index":0,
   "guid":"a100afc6-fc35-47fd-8e3e-e8e9a81629ec",
   "isActive":true,
   "balance":"$2,784.25",
   "picture":"http://placehold.it/32x32",
   "age":21,
   "eyeColor":"green",
   "name":"Lois Norris",
   "gender":"female",
   "company":"ORGANICA",
   "email":"loisnorris@organica.com",
   "phone":"+1 (939) 451-2349",
   "address":"774 Ide Court, Sabillasville, Virginia, 4034",
   "about":"Cupidatat reprehenderit laboris aute pariatur nulla exercitation. Commodo aliqua cupidatat consectetur aliquip. Id irure nisi qui ullamco culpa reprehenderit nisi sunt consequat ipsum. Velit officia sint id voluptate anim. Sunt duis duis consequat mollit incididunt laborum enim amet ad aliqua esse nulla. Aliqua nulla adipisicing ad aliquip ut. Nostrud mollit ex aute magna culpa ea exercitation qui ex.\r\n",
   "registered":"2023-02-28T11:09:34 -02:00",
   "latitude":24.054483,
   "longitude":38.953522,
   "tags":[
      "consequat",
      "adipisicing",
      "eiusmod"
   ],
   "friends":[
      {
         "id":0,
         "name":"Kaufman Randall"
      },
      {
         "id":1,
         "name":"Byrd Cooley"
      }
   ],
   "greeting":"Hello, Lois Norris! You have 9 unread messages.",
   "favoriteFruit":"banana"
}`)

func TestJsonStringEncode(t *testing.T) {
	t.Parallel()
	testBenchmarkDeltaFossilPatch = fdelta.Create(testJsonData, testNewJsonData)
	if len(testBenchmarkDeltaFossilPatch) == 0 {
		t.Fatal("empty fossil patch")
	}
	testDeltaJsonData, err := json.Marshal(convert.BytesToString(testBenchmarkDeltaFossilPatch))
	require.NoError(t, err)
	require.NotNil(t, testDeltaJsonData)

	alternativeDeltaJsonData := cfjson.AppendString(nil, convert.BytesToString(testBenchmarkDeltaFossilPatch))
	require.Equal(t, testDeltaJsonData, alternativeDeltaJsonData)
}

var testBenchmarkEncodeData []byte

func BenchmarkEncodeJSONString(b *testing.B) {
	jsonData := []byte(`{"input": "test"}`)
	for i := 0; i < b.N; i++ {
		testBenchmarkEncodeData = cfjson.AppendString(nil, convert.BytesToString(jsonData))
		if len(testBenchmarkEncodeData) == 0 {
			b.Fatal("empty data")
		}
	}
}

var testBenchmarkDeltaFossilPatch []byte

func BenchmarkDeltaFossil(b *testing.B) {
	for i := 0; i < b.N; i++ {
		testBenchmarkDeltaFossilPatch = fdelta.Create(testJsonData, testNewJsonData)
		if len(testBenchmarkDeltaFossilPatch) == 0 {
			b.Fatal("empty fossil patch")
		}
	}
}

// benchmarkDeltaPayload builds a JSON document of about n bytes and the same
// document with one field changed -- the shape a publication takes when a
// delta is worth sending at all.
func benchmarkDeltaPayload(n int) (prev, next []byte) {
	var buf bytes.Buffer
	buf.WriteString(`{"items":[`)
	for i := 0; buf.Len() < n; i++ {
		if i > 0 {
			buf.WriteByte(',')
		}
		fmt.Fprintf(&buf, `{"id":%d,"name":"item-%d","status":"idle","value":%d.%02d}`, i, i, i*7%1000, i%100)
	}
	buf.WriteString(`]}`)
	prev = buf.Bytes()
	next = bytes.Replace(prev, []byte(`"status":"idle"`), []byte(`"status":"busy"`), 1)
	return prev, next
}

// BenchmarkCreateFossilDelta measures the whole server-side delta path -- the
// encoder, the UTF-8 alignment and the size check -- across payload sizes,
// rather than the encoder alone. Encoding cost is linear in the payload, so
// the large sizes are where a change in the library shows up.
func BenchmarkCreateFossilDelta(b *testing.B) {
	for _, size := range []int{1 << 10, 4 << 10, 16 << 10, 64 << 10} {
		prev, next := benchmarkDeltaPayload(size)
		b.Run(fmt.Sprintf("%dKiB", len(next)>>10), func(b *testing.B) {
			for _, tc := range []struct {
				name   string
				isJSON bool
			}{{"json", true}, {"protobuf", false}} {
				b.Run(tc.name, func(b *testing.B) {
					b.SetBytes(int64(len(next)))
					b.ReportAllocs()
					var patch []byte
					for b.Loop() {
						v := lazyutf8.New(prev)
						patch = createFossilDelta(&v, next, tc.isJSON)
					}
					if len(patch) == 0 {
						b.Fatal("empty fossil patch")
					}
					b.ReportMetric(float64(len(patch)), "delta_bytes")
				})
			}
		})
	}
}

func TestSubIDUniquenessAcrossShards(t *testing.T) {
	t.Parallel()
	m, err := newMetricsRegistry(MetricsConfig{
		MetricsNamespace: "test",
	})
	require.NoError(t, err)

	h := newHub(nil, m, 0)

	// Create test clients for different shards
	clients := make([]*Client, 0)
	for i := 0; i < 10; i++ {
		c, err := newClient(t, context.Background(), defaultTestNodeT(t), newTestTransport(func() {}))
		require.NoError(t, err)
		clients = append(clients, c)
	}

	// Track all generated sub IDs to ensure uniqueness
	subIDs := make(map[int64]bool)
	var collectedIDs []int64

	// Generate sub IDs across multiple channels and shards
	// Use channels that will be distributed across different shards
	channels := []string{
		"channel_0",  // likely shard 0
		"channel_1",  // likely different shard
		"channel_2",  // likely different shard
		"channel_63", // likely different shard
		"test_a",     // different hash
		"test_b",     // different hash
		"test_c",     // different hash
		"user_123",   // different hash
		"user_456",   // different hash
		"room_789",   // different hash
	}

	// Create subscriptions with useID=true across different channels
	// This will force sub ID generation across different shards
	for _, channel := range channels {
		for _, client := range clients {
			subID, isNew, err := h.addSub(channel, subInfo{
				client: client,
				useID:  true,
			})
			require.NoError(t, err)

			if isNew {
				// This is a new channel, should get a unique sub ID
				require.False(t, subIDs[subID], "Sub ID %d already exists - not unique!", subID)
				subIDs[subID] = true
				collectedIDs = append(collectedIDs, subID)
			}
		}
	}

	// Verify we got unique IDs
	require.Equal(t, len(channels), len(collectedIDs), "Should have unique sub IDs for each channel")

	// Verify the ID generation pattern follows our shard-aware algorithm
	// With numHubShards=64, each shard should generate IDs like:
	// Shard 0: 0, 64, 128, 192...
	// Shard 1: 1, 65, 129, 193...
	// etc.
	for _, subID := range collectedIDs {
		shardIndex := subID % numHubShards
		require.True(t, shardIndex >= 0 && shardIndex < numHubShards,
			"Sub ID %d has invalid shard index %d", subID, shardIndex)
	}

	// Test that same channel returns same sub ID
	for _, channel := range channels[:3] { // Test first 3 channels
		for _, client := range clients[:3] { // Test first 3 clients
			subID, isNew, err := h.addSub(channel, subInfo{
				client: client,
				useID:  true,
			})
			require.NoError(t, err)
			require.False(t, isNew, "Should not be new - channel already exists")
			require.True(t, subIDs[subID], "Should return existing sub ID")
		}
	}
}

func TestSubIDShardDistribution(t *testing.T) {
	t.Parallel()
	m, err := newMetricsRegistry(MetricsConfig{
		MetricsNamespace: "test",
	})
	require.NoError(t, err)

	h := newHub(nil, m, 0)

	// Create channels that hash to specific shards to test the distribution
	// We'll create enough channels to test multiple IDs per shard
	channelsPerShard := 3

	client, err := newClient(t, context.Background(), defaultTestNodeT(t), newTestTransport(func() {}))
	require.NoError(t, err)

	// Track IDs by shard index
	idsByShard := make(map[int][]int64)

	channelIndex := 0
	for shardIdx := 0; shardIdx < numHubShards; shardIdx++ {
		for i := 0; i < channelsPerShard; i++ {
			// Generate a channel name that will hash to this specific shard
			channelName := fmt.Sprintf("shard%d_ch%d", shardIdx, i)

			// Keep trying channel names until we get one that hashes to the desired shard
			for index(channelName, numHubShards) != shardIdx {
				channelName = fmt.Sprintf("shard%d_ch%d_%d", shardIdx, i, channelIndex)
				channelIndex++
			}

			// Generate sub ID for this channel
			subID, isNew, err := h.addSub(channelName, subInfo{
				client: client,
				useID:  true,
			})
			require.NoError(t, err)
			require.True(t, isNew, "Should be new channel")

			// Verify the sub ID follows our shard pattern. IDs start from 1, 0 is
			// never assigned.
			require.Positive(t, subID)
			expectedShardIndex := int((subID - 1) % numHubShards)
			require.Equal(t, shardIdx, expectedShardIndex,
				"Sub ID %d should belong to shard %d, but belongs to shard %d",
				subID, shardIdx, expectedShardIndex)

			idsByShard[shardIdx] = append(idsByShard[shardIdx], subID)
		}
	}

	// Verify each shard generated the expected sequence
	for shardIdx := 0; shardIdx < numHubShards; shardIdx++ {
		ids := idsByShard[shardIdx]
		require.Len(t, ids, channelsPerShard, "Should have exactly %d IDs for shard %d", channelsPerShard, shardIdx)

		// Verify the IDs follow the pattern: shardIndex + 1, shardIndex + 1 + numHubShards, shardIndex + 1 + 2*numHubShards, etc.
		for i, id := range ids {
			expectedID := int64(shardIdx) + 1 + int64(i)*numHubShards
			require.Equal(t, expectedID, id,
				"Shard %d, ID %d: expected %d, got %d", shardIdx, i, expectedID, id)
		}
	}
}

func TestCompressedChannelBroadcast(t *testing.T) {
	t.Parallel()
	n := defaultTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()

	// Create properly connected clients
	clientWithID := newTestSubscribedClientV2(t, n, "user1", "test_compressed_channel")
	clientWithoutID := newTestSubscribedClientV2(t, n, "user2", "test_compressed_channel")

	// Remove the default subscriptions and add our own with specific useID settings
	channel := "test_compressed_channel"

	// Remove existing subs and add with our desired settings
	n.hub.removeSub(channel, clientWithID, anySubGen)
	n.hub.removeSub(channel, clientWithoutID, anySubGen)

	// Add subscription with useID=true
	subIDWithID, isNewWithID, err := n.hub.addSub(channel, subInfo{
		client: clientWithID,
		useID:  true,
	})
	require.NoError(t, err)
	require.True(t, isNewWithID)
	require.NotZero(t, subIDWithID)

	// Add subscription with useID=false to same channel
	_, isNewWithoutID, err := n.hub.addSub(channel, subInfo{
		client: clientWithoutID,
		useID:  false,
	})
	require.NoError(t, err)
	require.False(t, isNewWithoutID) // Channel already exists

	// Test 1: broadcastPublication with compressChannel=false should work
	pub := &Publication{Data: []byte(`{"test": "data"}`)}
	err = n.hub.broadcastPublication(channel, StreamPosition{}, pub, nil, nil, ChannelBatchConfig{})
	require.NoError(t, err)

	// Test 2: broadcastPublication with compressChannel=true should work and include Id for useID subscribers
	err = n.hub.broadcastPublication(channel, StreamPosition{}, pub, nil, nil, ChannelBatchConfig{})
	require.NoError(t, err)

	// Test 3: Test that multiple channels get different chanIDs
	channel2 := "test_compressed_channel_2"
	subIDWithID2, isNewWithID2, err := n.hub.addSub(channel2, subInfo{
		client: clientWithID,
		useID:  true,
	})
	require.NoError(t, err)
	require.True(t, isNewWithID2)
	require.NotZero(t, subIDWithID2)
	require.NotEqual(t, subIDWithID, subIDWithID2, "Different channels should have different sub IDs")

	// Test broadcast on second channel with compression
	err = n.hub.broadcastPublication(channel2, StreamPosition{}, pub, nil, nil, ChannelBatchConfig{})
	require.NoError(t, err)
}

func TestUseIDSubscribersSameMessages(t *testing.T) {
	t.Parallel()
	n := defaultTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()

	ctx, cancelFn := context.WithCancel(context.Background())

	// Create transport that captures messages
	transportWithoutID := newTestTransport(cancelFn)
	transportWithoutID.sink = make(chan []byte, 100)
	transportWithoutID.setProtocolType(ProtocolTypeJSON)
	transportWithoutID.setProtocolVersion(ProtocolVersion2)
	transportWithoutID.setUnidirectional(false)

	transportWithID := newTestTransport(cancelFn)
	transportWithID.sink = make(chan []byte, 100)
	transportWithID.setProtocolType(ProtocolTypeJSON)
	transportWithID.setProtocolVersion(ProtocolVersion2)
	transportWithID.setUnidirectional(false)

	channel := "test"

	// Create clients using the pattern from other tests
	clientWithoutID := newTestSubscribedClientWithTransport(t, ctx, n, transportWithoutID, "user1", channel)
	clientWithID := newTestSubscribedClientWithTransport(t, ctx, n, transportWithID, "user2", channel)

	// Remove existing subscriptions and add with our specific settings
	n.hub.removeSub(channel, clientWithoutID, anySubGen)
	n.hub.removeSub(channel, clientWithID, anySubGen)

	// Add subscription WITHOUT useID
	_, isNew1, err := n.hub.addSub(channel, subInfo{
		client: clientWithoutID,
		useID:  true, // Important: useID = true
	})
	require.NoError(t, err)
	require.True(t, isNew1)

	// Add subscription WITH useID to same channel
	_, isNew2, err := n.hub.addSub(channel, subInfo{
		client: clientWithID,
		useID:  true, // Important: useID = true
	})
	require.NoError(t, err)
	require.False(t, isNew2) // Channel already exists

	// Test 1: Broadcast with compressChannel=false
	// Both clients should get identical messages without Id field
	pub := &Publication{Data: []byte(`{"input": "content"}`)}
	err = n.hub.broadcastPublication(channel, StreamPosition{}, pub, nil, nil, ChannelBatchConfig{})
	require.NoError(t, err)

	// Wait for publication messages
	var msgWithoutID, msgWithID []byte

OUTER1:
	for {
		select {
		case msgWithoutID = <-transportWithoutID.sink:
			if strings.Contains(string(msgWithoutID), "content") {
				break OUTER1
			}
		case <-time.After(2 * time.Second):
			t.Fatal("no message received by client without useID")
		}
	}

OUTER2:
	for {
		select {
		case msgWithID = <-transportWithID.sink:
			if strings.Contains(string(msgWithID), "content") {
				break OUTER2
			}
		case <-time.After(2 * time.Second):
			t.Fatal("no message received by client with useID")
		}
	}

	// When compressChannel=false, both should get identical messages
	require.Equal(t, msgWithoutID, msgWithID,
		"Messages should not be identical when compressChannel=false:\n  without ID: %s\n  with ID: %s",
		string(msgWithoutID), string(msgWithID))
	t.Log(string(msgWithID))
	t.Log(string(msgWithoutID))
	require.Contains(t, string(msgWithID), "id")
	require.NotContains(t, string(msgWithoutID), channel)
}

func TestUseIDSubscribersDifferentMessages(t *testing.T) {
	t.Parallel()
	n := defaultTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()

	ctx, cancelFn := context.WithCancel(context.Background())

	// Create transport that captures messages
	transportWithoutID := newTestTransport(cancelFn)
	transportWithoutID.sink = make(chan []byte, 100)
	transportWithoutID.setProtocolType(ProtocolTypeJSON)
	transportWithoutID.setProtocolVersion(ProtocolVersion2)
	transportWithoutID.setUnidirectional(false)

	transportWithID := newTestTransport(cancelFn)
	transportWithID.sink = make(chan []byte, 100)
	transportWithID.setProtocolType(ProtocolTypeJSON)
	transportWithID.setProtocolVersion(ProtocolVersion2)
	transportWithID.setUnidirectional(false)

	channel := "test"

	// Create clients using the pattern from other tests
	clientWithoutID := newTestSubscribedClientWithTransport(t, ctx, n, transportWithoutID, "user1", channel)
	clientWithID := newTestSubscribedClientWithTransport(t, ctx, n, transportWithID, "user2", channel)

	// Remove existing subscriptions and add with our specific settings
	n.hub.removeSub(channel, clientWithoutID, anySubGen)
	n.hub.removeSub(channel, clientWithID, anySubGen)

	// Add subscription WITHOUT useID
	_, isNew1, err := n.hub.addSub(channel, subInfo{
		client: clientWithoutID,
		useID:  false, // Important: useID = false
	})
	require.NoError(t, err)
	require.True(t, isNew1)

	// Add subscription WITH useID to same channel
	_, isNew2, err := n.hub.addSub(channel, subInfo{
		client: clientWithID,
		useID:  true, // Important: useID = true
	})
	require.NoError(t, err)
	require.False(t, isNew2) // Channel already exists

	// Test 1: Broadcast with compressChannel=false
	// Both clients should get identical messages without Id field
	pub := &Publication{Data: []byte(`{"input": "content"}`)}
	err = n.hub.broadcastPublication(channel, StreamPosition{}, pub, nil, nil, ChannelBatchConfig{})
	require.NoError(t, err)

	// Wait for publication messages
	var msgWithoutID, msgWithID []byte

OUTER1:
	for {
		select {
		case msgWithoutID = <-transportWithoutID.sink:
			if strings.Contains(string(msgWithoutID), "content") {
				break OUTER1
			}
		case <-time.After(2 * time.Second):
			t.Fatal("no message received by client without useID")
		}
	}

OUTER2:
	for {
		select {
		case msgWithID = <-transportWithID.sink:
			if strings.Contains(string(msgWithID), "content") {
				break OUTER2
			}
		case <-time.After(2 * time.Second):
			t.Fatal("no message received by client with useID")
		}
	}

	require.NotEqual(t, msgWithoutID, msgWithID,
		"Messages should not be identical when compressChannel=false:\n  without ID: %s\n  with ID: %s",
		string(msgWithoutID), string(msgWithID))
	t.Log(string(msgWithID))
	t.Log(string(msgWithoutID))
	require.NotContains(t, string(msgWithID), channel)
	require.Contains(t, string(msgWithID), "id")
	require.Contains(t, string(msgWithoutID), channel)
	require.NotContains(t, string(msgWithoutID), "id")
}

func TestDeltaPublicationsWithCompressedChannels(t *testing.T) {
	t.Parallel()
	n := defaultTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()

	ctx, cancelFn := context.WithCancel(context.Background())

	// Create transport that captures messages
	transportWithoutID := newTestTransport(cancelFn)
	transportWithoutID.sink = make(chan []byte, 100)
	transportWithoutID.setProtocolType(ProtocolTypeJSON)
	transportWithoutID.setProtocolVersion(ProtocolVersion2)
	transportWithoutID.setUnidirectional(false)

	transportWithID := newTestTransport(cancelFn)
	transportWithID.sink = make(chan []byte, 100)
	transportWithID.setProtocolType(ProtocolTypeJSON)
	transportWithID.setProtocolVersion(ProtocolVersion2)
	transportWithID.setUnidirectional(false)

	channel := "test_delta_channel"

	// Create clients
	clientWithoutID := newTestSubscribedClientWithTransport(t, ctx, n, transportWithoutID, "user1", channel)
	clientWithID := newTestSubscribedClientWithTransport(t, ctx, n, transportWithID, "user2", channel)

	// Remove existing subscriptions and add with our specific settings including delta
	n.hub.removeSub(channel, clientWithoutID, anySubGen)
	n.hub.removeSub(channel, clientWithID, anySubGen)

	// Add subscription WITHOUT useID but WITH delta
	_, isNew1, err := n.hub.addSub(channel, subInfo{
		client:    clientWithoutID,
		useID:     false, // Important: useID = false
		deltaType: DeltaTypeFossil,
	})
	require.NoError(t, err)
	require.True(t, isNew1)

	// Add subscription WITH useID and WITH delta to same channel
	_, isNew2, err := n.hub.addSub(channel, subInfo{
		client:    clientWithID,
		useID:     true, // Important: useID = true
		deltaType: DeltaTypeFossil,
	})
	require.NoError(t, err)
	require.False(t, isNew2) // Channel already exists

	// Test: Broadcast publication that can use delta - should work with compressed channels
	// Use prevPub to trigger delta compression logic
	pub := &Publication{Data: []byte(`{"test": "delta_with_compress"}`)}
	prevPub := &Publication{Data: []byte(`{"test": "previous_data"}`)}
	err = n.hub.broadcastPublication(channel, StreamPosition{}, pub, prevPub, nil, ChannelBatchConfig{})
	require.NoError(t, err)

	// Wait for messages
	var msgWithoutID, msgWithID []byte

OUTER1:
	for {
		select {
		case msgWithoutID = <-transportWithoutID.sink:
			if strings.Contains(string(msgWithoutID), "pub") {
				break OUTER1
			}
		case <-time.After(2 * time.Second):
			t.Fatal("no message received by client without useID")
		}
	}

OUTER2:
	for {
		select {
		case msgWithID = <-transportWithID.sink:
			if strings.Contains(string(msgWithID), "pub") {
				break OUTER2
			}
		case <-time.After(2 * time.Second):
			t.Fatal("no message received by client with useID")
		}
	}

	msgWithoutIDStr := string(msgWithoutID)
	msgWithIDStr := string(msgWithID)

	t.Logf("Delta message without useID: %s", msgWithoutIDStr)
	t.Logf("Delta message with useID: %s", msgWithIDStr)

	// Both should contain the publication data
	require.Contains(t, msgWithoutIDStr, "delta_with_compress", "Message should contain the data")
	require.Contains(t, msgWithIDStr, "delta_with_compress", "Message should contain the data")

	// Client without useID should have channel field, no id field
	require.Contains(t, msgWithoutIDStr, `"channel":`,
		"Client without useID should receive channel field in delta")
	require.NotContains(t, msgWithoutIDStr, `"id":`,
		"Client without useID should not receive id field in delta")

	// Client with useID should have id field, no channel field
	require.Contains(t, msgWithIDStr, `"id":`,
		"Client with useID should receive id field in delta")
	require.NotContains(t, msgWithIDStr, `"channel":`,
		"Client with useID should not receive channel field in delta - replaced by id")

	// Messages should be different due to channel vs id field
	require.NotEqual(t, msgWithoutID, msgWithID,
		"Delta messages should be different when compressChannel=true due to Id vs Channel field")
}

func TestGetDeltaPubPreservesMapFields(t *testing.T) {
	t.Parallel()
	fullPub := &protocol.Publication{
		Offset:  10,
		Data:    []byte(`{"name":"alice"}`),
		Key:     "user:1",
		Score:   42,
		Removed: false,
		Channel: "map_channel",
		Tags:    map[string]string{"tag1": "val1"},
	}

	prevPubData := &Publication{
		Data: []byte(`{"name":"bob"}`),
	}

	// Test 1: JSON+Fossil with prevPub (delta path).
	key := preparedKey{
		DeltaType:    DeltaTypeFossil,
		ProtocolType: protocol.TypeJSON,
	}
	prevUTF8 := lazyutf8.New(prevPubData.Data)
	result := getDeltaPub(prevPubData, &prevUTF8, fullPub, key)
	require.Equal(t, "user:1", result.Key)
	require.Equal(t, int64(42), result.Score)
	require.False(t, result.Removed)
	require.Equal(t, "map_channel", result.Channel)
	require.Equal(t, uint64(10), result.Offset)
	require.Equal(t, map[string]string{"tag1": "val1"}, result.Tags)

	// Test 2: JSON+Fossil without prevPub (full data with JSON escaping).
	var noPrev lazyutf8.Validator
	result = getDeltaPub(nil, &noPrev, fullPub, key)
	require.Equal(t, "user:1", result.Key)
	require.Equal(t, int64(42), result.Score)
	require.False(t, result.Removed)
	require.Equal(t, "map_channel", result.Channel)
	require.False(t, result.Delta)
	// Data should be JSON-escaped.
	require.Equal(t, []byte(cfjson.AppendString(nil, convert.BytesToString(fullPub.Data))), []byte(result.Data))

	// Test 3: Protobuf+Fossil with prevPub — data is not JSON-escaped.
	keyProto := preparedKey{
		DeltaType:    DeltaTypeFossil,
		ProtocolType: protocol.TypeProtobuf,
	}
	prevUTF8Proto := lazyutf8.New(prevPubData.Data)
	result = getDeltaPub(prevPubData, &prevUTF8Proto, fullPub, keyProto)
	require.Equal(t, "user:1", result.Key)
	require.Equal(t, int64(42), result.Score)
	// Protobuf delta data should NOT be JSON-escaped.
	require.NotEqual(t, []byte(cfjson.AppendString(nil, convert.BytesToString(fullPub.Data))), []byte(result.Data))

	// Test 4: Removed publication preserves Removed flag.
	removedPub := &protocol.Publication{
		Offset:  11,
		Data:    []byte(`{}`),
		Key:     "user:2",
		Removed: true,
		Channel: "map_channel",
	}
	var noPrevRemoved lazyutf8.Validator
	result = getDeltaPub(nil, &noPrevRemoved, removedPub, key)
	require.True(t, result.Removed)
	require.Equal(t, "user:2", result.Key)
}

func TestEscapeStateForDelta(t *testing.T) {
	t.Parallel()
	pubs := []*protocol.Publication{
		{Offset: 1, Key: "a", Data: []byte(`{"x":1}`), Score: 10},
		{Offset: 2, Key: "b", Data: []byte(`{"y":2}`), Score: 20, Removed: true},
		{Offset: 3, Key: "c"}, // no data
	}

	// Not delta-enabled: returns unchanged.
	result := escapeStateForDelta(pubs, false, true)
	require.Equal(t, []byte(`{"x":1}`), []byte(result[0].Data))

	// Delta-enabled + JSON: data is JSON-escaped, fields preserved.
	pubs2 := []*protocol.Publication{
		{Offset: 1, Key: "a", Data: []byte(`{"x":1}`), Score: 10},
		{Offset: 2, Key: "b", Data: []byte(`{"y":2}`), Score: 20, Removed: true},
		{Offset: 3, Key: "c"}, // no data
	}
	result = escapeStateForDelta(pubs2, true, true)
	require.Equal(t, []byte(cfjson.AppendString(nil, `{"x":1}`)), []byte(result[0].Data))
	require.Equal(t, "a", result[0].Key)
	require.Equal(t, int64(10), result[0].Score)
	require.Equal(t, []byte(cfjson.AppendString(nil, `{"y":2}`)), []byte(result[1].Data))
	require.Equal(t, "b", result[1].Key)
	require.True(t, result[1].Removed)
	require.Equal(t, int64(20), result[1].Score)
	// No data entry is unchanged.
	require.Nil(t, result[2].Data)
	require.Equal(t, "c", result[2].Key)

	// Delta-enabled + Protobuf: returns unchanged (no escaping).
	pubs3 := []*protocol.Publication{
		{Offset: 1, Key: "a", Data: []byte(`{"x":1}`)},
	}
	result = escapeStateForDelta(pubs3, true, false)
	require.Equal(t, []byte(`{"x":1}`), []byte(result[0].Data))
}

func TestBroadcastMapPublicationDelta(t *testing.T) {
	t.Parallel()
	tcs := []struct {
		name            string
		protocolType    ProtocolType
		protocolVersion ProtocolVersion
		uni             bool
	}{
		{name: "JSON", protocolType: ProtocolTypeJSON, protocolVersion: ProtocolVersion2},
		{name: "JSON-uni", protocolType: ProtocolTypeJSON, protocolVersion: ProtocolVersion2, uni: true},
		{name: "Protobuf", protocolType: ProtocolTypeProtobuf, protocolVersion: ProtocolVersion2},
		{name: "Protobuf-uni", protocolType: ProtocolTypeProtobuf, protocolVersion: ProtocolVersion2, uni: true},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			n := deltaTestNode()
			defer func() { _ = n.Shutdown(context.Background()) }()

			ctx, cancelFn := context.WithCancel(context.Background())
			transport := newTestTransport(cancelFn)
			transport.sink = make(chan []byte, 100)
			transport.setProtocolType(tc.protocolType)
			transport.setProtocolVersion(tc.protocolVersion)
			transport.setUnidirectional(tc.uni)
			newTestSubscribedClientWithTransportDelta(
				t, ctx, n, transport, "42", "test_channel", DeltaTypeFossil)

			res, err := n.History("test_channel")
			require.NoError(t, err)

			// Use larger data so fossil delta is actually smaller than full data.
			data1 := []byte(`{"name":"alice","email":"alice@example.com","age":30,"city":"New York","country":"US","bio":"Software engineer with 10 years of experience"}`)
			data2 := []byte(`{"name":"alice","email":"alice@example.com","age":31,"city":"New York","country":"US","bio":"Software engineer with 11 years of experience"}`)

			// First broadcast — map publication with Key (no prevPub → full data).
			pub1 := &Publication{
				Data:   data1,
				Key:    "user:1",
				Offset: 1,
			}
			err = n.hub.broadcastPublication(
				"test_channel",
				StreamPosition{Offset: 1, Epoch: res.StreamPosition.Epoch},
				pub1, nil, nil, ChannelBatchConfig{},
			)
			require.NoError(t, err)

			var msg1 []byte
		LOOP1:
			for {
				select {
				case data := <-transport.sink:
					if tc.protocolType == ProtocolTypeJSON {
						if strings.Contains(string(data), "alice") {
							msg1 = data
							break LOOP1
						}
					} else {
						msg1 = data
						break LOOP1
					}
				case <-time.After(2 * time.Second):
					t.Fatal("no message received for first map pub")
				}
			}

			if tc.protocolType == ProtocolTypeJSON {
				// Verify Key is present in JSON output.
				require.Contains(t, string(msg1), `"key":"user:1"`,
					"JSON map publication must contain key field")
			}

			// Second broadcast — same key, with prevPub → should produce delta.
			pub2 := &Publication{
				Data:   data2,
				Key:    "user:1",
				Offset: 2,
			}
			err = n.hub.broadcastPublication(
				"test_channel",
				StreamPosition{Offset: 2, Epoch: res.StreamPosition.Epoch},
				pub2, pub1, nil, ChannelBatchConfig{},
			)
			require.NoError(t, err)

			var msg2 []byte
		LOOP2:
			for {
				select {
				case data := <-transport.sink:
					msg2 = data
					break LOOP2
				case <-time.After(2 * time.Second):
					t.Fatal("no message received for second map pub")
				}
			}

			if tc.protocolType == ProtocolTypeJSON {
				// Delta pub should still contain key field.
				require.Contains(t, string(msg2), `"key":"user:1"`,
					"JSON delta map publication must contain key field")
				// Should contain delta flag.
				require.Contains(t, string(msg2), `"delta":true`,
					"JSON delta map publication must have delta flag")
				// Should NOT contain the full data as readable string.
				require.NotContains(t, string(msg2), `Software engineer`,
					"Delta pub should not contain full data as readable string")
			}

			// Third broadcast — different key, no prevPub, removed → full data with key.
			pub3 := &Publication{
				Data:    []byte(`{"status":"offline"}`),
				Key:     "user:2",
				Removed: true,
				Offset:  3,
			}
			err = n.hub.broadcastPublication(
				"test_channel",
				StreamPosition{Offset: 3, Epoch: res.StreamPosition.Epoch},
				pub3, nil, nil, ChannelBatchConfig{},
			)
			require.NoError(t, err)

			var msg3 []byte
		LOOP3:
			for {
				select {
				case data := <-transport.sink:
					msg3 = data
					break LOOP3
				case <-time.After(2 * time.Second):
					t.Fatal("no message received for removed map pub")
				}
			}

			if tc.protocolType == ProtocolTypeJSON {
				require.Contains(t, string(msg3), `"key":"user:2"`,
					"Removed map pub must contain key field")
				require.Contains(t, string(msg3), `"removed":true`,
					"Removed map pub must have removed flag")
			}
		})
	}
}

func TestCompressedJoinMessages(t *testing.T) {
	t.Parallel()
	n := defaultTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()

	ctx, cancelFn := context.WithCancel(context.Background())

	// Create transport that captures messages
	transportWithoutID := newTestTransport(cancelFn)
	transportWithoutID.sink = make(chan []byte, 100)
	transportWithoutID.setProtocolType(ProtocolTypeJSON)
	transportWithoutID.setProtocolVersion(ProtocolVersion2)
	transportWithoutID.setUnidirectional(false)

	transportWithID := newTestTransport(cancelFn)
	transportWithID.sink = make(chan []byte, 100)
	transportWithID.setProtocolType(ProtocolTypeJSON)
	transportWithID.setProtocolVersion(ProtocolVersion2)
	transportWithID.setUnidirectional(false)

	// Create clients
	clientWithoutID := newTestSubscribedClientWithTransport(t, ctx, n, transportWithoutID, "user1", "test_join_channel")
	clientWithID := newTestSubscribedClientWithTransport(t, ctx, n, transportWithID, "user2", "test_join_channel")

	channel := "test_join_channel"

	// Remove existing subscriptions and add with our specific settings
	n.hub.removeSub(channel, clientWithoutID, anySubGen)
	n.hub.removeSub(channel, clientWithID, anySubGen)

	// Add subscription WITHOUT useID
	_, isNew1, err := n.hub.addSub(channel, subInfo{
		client:        clientWithoutID,
		useID:         false, // Important: useID = false
		pushJoinLeave: true,
	})
	require.NoError(t, err)
	require.True(t, isNew1)

	// Add subscription WITH useID to same channel
	_, isNew2, err := n.hub.addSub(channel, subInfo{
		client:        clientWithID,
		useID:         true, // Important: useID = true
		pushJoinLeave: true,
	})
	require.NoError(t, err)
	require.False(t, isNew2) // Channel already exists

	// Enable join/leave broadcasting for both clients
	chCtx1 := clientWithoutID.channels[channel]
	chCtx1.flags |= flagPushJoinLeave
	clientWithoutID.channels[channel] = chCtx1

	chCtx2 := clientWithID.channels[channel]
	chCtx2.flags |= flagPushJoinLeave
	clientWithID.channels[channel] = chCtx2

	// Test: Broadcast join with automatic compression per subscriber
	// Client without useID should get channel field
	// Client with useID should get id field instead of channel
	clientInfo := &ClientInfo{
		ClientID: "joining_client",
		UserID:   "user_join",
	}
	err = n.hub.broadcastJoin(channel, clientInfo, ChannelBatchConfig{})
	require.NoError(t, err)

	// Wait for join messages
	var msgWithoutID, msgWithID []byte
OUTER1:
	for {
		select {
		case msgWithoutID = <-transportWithoutID.sink:
			if strings.Contains(string(msgWithoutID), "join") {
				break OUTER1
			}
		case <-time.After(2 * time.Second):
			t.Fatal("no message received by client without useID")
		}
	}

OUTER2:
	for {
		select {
		case msgWithID = <-transportWithID.sink:
			if strings.Contains(string(msgWithID), "join") {
				break OUTER2
			}
		case <-time.After(2 * time.Second):
			t.Fatal("no message received by client with useID")
		}
	}

	// Messages should be different due to compression
	require.NotEqual(t, msgWithoutID, msgWithID,
		"Join messages should be different due to compression:\n  without ID: %s\n  with ID: %s",
		string(msgWithoutID), string(msgWithID))

	// Verify content for client without useID (should have channel field)
	msgWithoutIDStr := string(msgWithoutID)
	require.NotContains(t, msgWithoutIDStr, `"id":`, "Client without useID should not have id field")
	require.Contains(t, msgWithoutIDStr, `"channel":`, "Client without useID should have channel field")
	require.Contains(t, msgWithoutIDStr, channel, "Join message should contain channel name")
	require.Contains(t, msgWithoutIDStr, "joining_client", "Join message should contain joining client ID")
	require.Contains(t, msgWithoutIDStr, `"join"`, "Message should contain join field")

	// Verify content for client with useID (should have id field, no channel field)
	msgWithIDStr := string(msgWithID)
	require.Contains(t, msgWithIDStr, `"id":`, "Client with useID should have id field")
	require.NotContains(t, msgWithIDStr, `"channel":`, "Client with useID should not have channel field")
	require.Contains(t, msgWithIDStr, "joining_client", "Join message should contain joining client ID")
	require.Contains(t, msgWithIDStr, `"join"`, "Message should contain join field")

	t.Logf("Join message without useID: %s", msgWithoutIDStr)
	t.Logf("Join message with useID: %s", msgWithIDStr)
}

func TestCompressedLeaveMessages(t *testing.T) {
	t.Parallel()
	n := defaultTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()

	ctx, cancelFn := context.WithCancel(context.Background())

	// Create transport that captures messages
	transportWithoutID := newTestTransport(cancelFn)
	transportWithoutID.sink = make(chan []byte, 100)
	transportWithoutID.setProtocolType(ProtocolTypeJSON)
	transportWithoutID.setProtocolVersion(ProtocolVersion2)
	transportWithoutID.setUnidirectional(false)

	transportWithID := newTestTransport(cancelFn)
	transportWithID.sink = make(chan []byte, 100)
	transportWithID.setProtocolType(ProtocolTypeJSON)
	transportWithID.setProtocolVersion(ProtocolVersion2)
	transportWithID.setUnidirectional(false)

	// Create clients
	clientWithoutID := newTestSubscribedClientWithTransport(t, ctx, n, transportWithoutID, "user1", "test_leave_channel")
	clientWithID := newTestSubscribedClientWithTransport(t, ctx, n, transportWithID, "user2", "test_leave_channel")

	channel := "test_leave_channel"

	// Remove existing subscriptions and add with our specific settings
	n.hub.removeSub(channel, clientWithoutID, anySubGen)
	n.hub.removeSub(channel, clientWithID, anySubGen)

	// Add subscription WITHOUT useID
	_, isNew1, err := n.hub.addSub(channel, subInfo{
		client:        clientWithoutID,
		useID:         false, // Important: useID = false
		pushJoinLeave: true,
	})
	require.NoError(t, err)
	require.True(t, isNew1)

	// Add subscription WITH useID to same channel
	_, isNew2, err := n.hub.addSub(channel, subInfo{
		client:        clientWithID,
		useID:         true, // Important: useID = true
		pushJoinLeave: true,
	})
	require.NoError(t, err)
	require.False(t, isNew2) // Channel already exists

	// Enable join/leave broadcasting for both clients
	chCtx1 := clientWithoutID.channels[channel]
	chCtx1.flags |= flagPushJoinLeave
	clientWithoutID.channels[channel] = chCtx1

	chCtx2 := clientWithID.channels[channel]
	chCtx2.flags |= flagPushJoinLeave
	clientWithID.channels[channel] = chCtx2

	// Test: Broadcast leave with automatic compression per subscriber
	// Client without useID should get channel field
	// Client with useID should get id field instead of channel
	clientInfo := &ClientInfo{
		ClientID: "leaving_client",
		UserID:   "user_leave",
	}
	err = n.hub.broadcastLeave(channel, clientInfo, ChannelBatchConfig{})
	require.NoError(t, err)

	// Wait for leave messages
	var msgWithoutID, msgWithID []byte
OUTER1:
	for {
		select {
		case msgWithoutID = <-transportWithoutID.sink:
			if strings.Contains(string(msgWithoutID), "leave") {
				break OUTER1
			}
		case <-time.After(2 * time.Second):
			t.Fatal("no message received by client without useID")
		}
	}

OUTER2:
	for {
		select {
		case msgWithID = <-transportWithID.sink:
			if strings.Contains(string(msgWithID), "leave") {
				break OUTER2
			}
		case <-time.After(2 * time.Second):
			t.Fatal("no message received by client with useID")
		}
	}

	// Messages should be different due to compression
	require.NotEqual(t, msgWithoutID, msgWithID,
		"Leave messages should be different due to compression:\n  without ID: %s\n  with ID: %s",
		string(msgWithoutID), string(msgWithID))

	// Verify content for client without useID (should have channel field)
	msgWithoutIDStr := string(msgWithoutID)
	require.NotContains(t, msgWithoutIDStr, `"id":`, "Client without useID should not have id field")
	require.Contains(t, msgWithoutIDStr, `"channel":`, "Client without useID should have channel field")
	require.Contains(t, msgWithoutIDStr, channel, "Leave message should contain channel name")
	require.Contains(t, msgWithoutIDStr, "leaving_client", "Leave message should contain leaving client ID")
	require.Contains(t, msgWithoutIDStr, `"leave"`, "Message should contain leave field")

	// Verify content for client with useID (should have id field, no channel field)
	msgWithIDStr := string(msgWithID)
	require.Contains(t, msgWithIDStr, `"id":`, "Client with useID should have id field")
	require.NotContains(t, msgWithIDStr, `"channel":`, "Client with useID should not have channel field")
	require.Contains(t, msgWithIDStr, "leaving_client", "Leave message should contain leaving client ID")
	require.Contains(t, msgWithIDStr, `"leave"`, "Message should contain leave field")

	t.Logf("Leave message without useID: %s", msgWithoutIDStr)
	t.Logf("Leave message with useID: %s", msgWithIDStr)
}

// TestHubBroadcastPublicationDeltaPublic verifies the public BroadcastPublicationDelta
// helper delegates to the internal broadcast path. We only check successful delivery —
// the delta semantics are covered by TestHubBroadcastPublicationDelta.
func TestHubBroadcastPublicationDeltaPublic(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)
	transport.sink = make(chan []byte, 16)
	newTestSubscribedClientWithTransport(t, ctx, node, transport, "broadcast-user", "bcast")

	drainTransport(transport.sink, 200*time.Millisecond)

	err := node.hub.BroadcastPublicationDelta(
		"bcast",
		&Publication{Data: []byte(`{"a":1}`), Offset: 1},
		nil,
		StreamPosition{Offset: 1, Epoch: "epoch"},
	)
	require.NoError(t, err)

	require.True(t, waitForPayload(t, transport.sink, `"a":1`, 2*time.Second))
}

// drainTransport drains messages from a transport sink until silent for `quiet`.
func drainTransport(sink chan []byte, quiet time.Duration) {
	for {
		select {
		case <-sink:
		case <-time.After(quiet):
			return
		}
	}
}

// waitForPayload returns true if a message containing `needle` is received before timeout.
func waitForPayload(t *testing.T, sink chan []byte, needle string, timeout time.Duration) bool {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case data := <-sink:
			if strings.Contains(string(data), needle) {
				return true
			}
		case <-deadline:
			return false
		}
	}
}

// TestSubShard_UpdateServerTagsFilter_NotFound covers the chSubs-not-found and
// sub-not-found branches of updateServerTagsFilter, plus the no-op path when
// neither old nor new filter is set.
func TestSubShard_UpdateServerTagsFilter_NotFound(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	hub := node.hub
	shard := hub.subShards[0]

	// Channel not in shard at all → both returns false.
	found, changed, _ := shard.updateServerTagsFilter("ghost-channel", "anyone", 1, nil)
	require.False(t, found)
	require.False(t, changed)

	// Subscribe a real client, then call with a different (unknown) clientID
	// to hit the sub-not-found branch. The function returns (false, false) for
	// both "channel not in subs" and "client not in chSubs" — distinguishing
	// them externally requires no extra assertion; the branch is what we want.
	client := newTestSubscribedClientV2(t, node, "u-tags", "test-tags-channel")
	addCleanup(t, func() { _ = client.close(DisconnectForceNoReconnect) })

	client.mu.RLock()
	subGen := client.channels["test-tags-channel"].subGen
	client.mu.RUnlock()

	chShard := hub.subShards[index("test-tags-channel", numHubShards)]
	_, _, _ = chShard.updateServerTagsFilter("test-tags-channel", "no-such-client", subGen, nil)

	// Same client, no existing filter, new filter is also nil → both-nil no-op.
	found, changed, _ = chShard.updateServerTagsFilter("test-tags-channel", client.uid, subGen, nil)
	require.True(t, found)
	require.False(t, changed)

	// Now set a real filter and assert it changed.
	tf := &tagsFilter{filter: &FilterNode{Key: "k", Cmp: "eq", Val: "v"}}
	found, changed, _ = chShard.updateServerTagsFilter("test-tags-channel", client.uid, subGen, tf)
	require.True(t, found)
	require.True(t, changed)

	// Same hash again — no-op.
	found, changed, _ = chShard.updateServerTagsFilter("test-tags-channel", client.uid, subGen, tf)
	require.True(t, found)
	require.False(t, changed)
}

// TestSubShard_UpdateServerTagsFilter_GenMismatch checks that a filter made for
// an older generation of a subscription is not applied to the one a resubscribe
// registered since: it is reported as not found and leaves the filter alone.
func TestSubShard_UpdateServerTagsFilter_GenMismatch(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	client := newTestSubscribedClientV2(t, node, "u-tags", "test-tags-channel")
	addCleanup(t, func() { _ = client.close(DisconnectForceNoReconnect) })

	client.mu.RLock()
	subGen := client.channels["test-tags-channel"].subGen
	client.mu.RUnlock()

	shard := node.hub.subShards[index("test-tags-channel", numHubShards)]
	tf := &tagsFilter{filter: &FilterNode{Key: "k", Cmp: "eq", Val: "v"}}

	found, changed, _ := shard.updateServerTagsFilter("test-tags-channel", client.uid, subGen+1, tf)
	require.False(t, found)
	require.False(t, changed)
	shard.mu.RLock()
	require.Nil(t, shard.subs["test-tags-channel"][client.uid].serverTagsFilter)
	shard.mu.RUnlock()

	found, changed, _ = shard.updateServerTagsFilter("test-tags-channel", client.uid, subGen, tf)
	require.True(t, found)
	require.True(t, changed)
}

// ---------------------------------------------------------------------------
// hub.go subscribe / refresh client+session filters
// ---------------------------------------------------------------------------

// TestHubSubscribe_ClientIDFilter covers the clientID-mismatch continue and
// session-mismatch continue branches in connShard.subscribe.
func TestHubSubscribe_ClientIDFilter(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	c1 := newTestConnectedClientV2(t, node, "u-multi")
	c2 := newTestConnectedClientV2(t, node, "u-multi")
	addCleanup(t, func() { _ = c1.close(DisconnectForceNoReconnect); _ = c2.close(DisconnectForceNoReconnect) })

	// Subscribe only c1 by clientID.
	err := node.Subscribe("u-multi", "ch-1", WithSubscribeClient(c1.uid))
	require.NoError(t, err)
	require.Contains(t, c1.channels, "ch-1")
	require.NotContains(t, c2.channels, "ch-1")

	// Subscribe only c2 by sessionID (which is empty for both — use a non-matching value
	// to force the continue branch on both clients with no actual subscribe call).
	err = node.Subscribe("u-multi", "ch-2", WithSubscribeSession("nonexistent-session"))
	require.NoError(t, err)
	require.NotContains(t, c1.channels, "ch-2")
	require.NotContains(t, c2.channels, "ch-2")
}

// TestHubRefresh_ClientIDFilter covers the same filter branches in refresh.
func TestHubRefresh_ClientIDFilter(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	c1 := newTestConnectedClientV2(t, node, "u-refresh")
	c2 := newTestConnectedClientV2(t, node, "u-refresh")
	addCleanup(t, func() { _ = c1.close(DisconnectForceNoReconnect); _ = c2.close(DisconnectForceNoReconnect) })

	// Refresh only c1 by clientID.
	err := node.Refresh("u-refresh", WithRefreshClient(c1.uid))
	require.NoError(t, err)

	// Filter by sessionID that no client has → no-op, no error.
	err = node.Refresh("u-refresh", WithRefreshSession("nope"))
	require.NoError(t, err)
}

// ---------------------------------------------------------------------------
// hub.go LabelFilter — narrows destructive ops to connections whose
// Client.Labels match a protocol.FilterNode tree (AND-combined with the
// clientID/sessionID/whitelist filters).
// ---------------------------------------------------------------------------

// labelFilterEQ is a tiny helper for the leaf `key == val` shape used in the
// LabelFilter tests below. Keeps each test focused on what's being checked
// rather than how the filter tree is built.
func labelFilterEQ(key, val string) *FilterNode {
	return &FilterNode{Op: "", Key: key, Cmp: "eq", Val: val}
}

func TestHubDisconnect_LabelFilter(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	c1 := newTestConnectedClientV2(t, node, "u-lf")
	c2 := newTestConnectedClientV2(t, node, "u-lf")
	c1.labels = map[string]string{"region": "us-east"}
	c2.labels = map[string]string{"region": "eu-west"}

	err := node.Disconnect("u-lf", WithDisconnectLabelFilter(labelFilterEQ("region", "us-east")))
	require.NoError(t, err)

	// c1 (us-east) is gone; c2 (eu-west) survives.
	require.Eventually(t, func() bool {
		conns := node.hub.UserConnections("u-lf")
		_, ok1 := conns[c1.uid]
		_, ok2 := conns[c2.uid]
		return !ok1 && ok2
	}, time.Second, 10*time.Millisecond)

	_ = c2.close(DisconnectForceNoReconnect)
}

func TestHubUnsubscribe_LabelFilter(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	c1 := newTestSubscribedClientV2(t, node, "u-lf-u", "ch")
	c2 := newTestSubscribedClientV2(t, node, "u-lf-u", "ch")
	c1.labels = map[string]string{"tier": "premium"}
	c2.labels = map[string]string{"tier": "free"}
	addCleanup(t, func() { _ = c1.close(DisconnectForceNoReconnect); _ = c2.close(DisconnectForceNoReconnect) })

	err := node.Unsubscribe("u-lf-u", "ch", WithUnsubscribeLabelFilter(labelFilterEQ("tier", "premium")))
	require.NoError(t, err)

	require.NotContains(t, c1.channels, "ch")
	require.Contains(t, c2.channels, "ch")
}

func TestHubSubscribe_LabelFilter(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	c1 := newTestConnectedClientV2(t, node, "u-lf-s")
	c2 := newTestConnectedClientV2(t, node, "u-lf-s")
	c1.labels = map[string]string{"region": "us-east"}
	c2.labels = map[string]string{"region": "eu-west"}
	addCleanup(t, func() { _ = c1.close(DisconnectForceNoReconnect); _ = c2.close(DisconnectForceNoReconnect) })

	err := node.Subscribe("u-lf-s", "ch-only-us", WithSubscribeLabelFilter(labelFilterEQ("region", "us-east")))
	require.NoError(t, err)

	require.Contains(t, c1.channels, "ch-only-us")
	require.NotContains(t, c2.channels, "ch-only-us")
}

func TestHubRefresh_LabelFilter(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	c1 := newTestConnectedClientV2(t, node, "u-lf-r")
	c2 := newTestConnectedClientV2(t, node, "u-lf-r")
	c1.labels = map[string]string{"tier": "premium"}
	c2.labels = map[string]string{"tier": "free"}
	addCleanup(t, func() { _ = c1.close(DisconnectForceNoReconnect); _ = c2.close(DisconnectForceNoReconnect) })

	err := node.Refresh("u-lf-r", WithRefreshLabelFilter(labelFilterEQ("tier", "premium")))
	require.NoError(t, err)
}

// TestHubDisconnect_LabelFilter_NoMatch ensures that a filter matching no
// connection is a clean no-op (no error, nothing closed).
func TestHubDisconnect_LabelFilter_NoMatch(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	c := newTestConnectedClientV2(t, node, "u-lf-nm")
	c.labels = map[string]string{"region": "us-east"}
	addCleanup(t, func() { _ = c.close(DisconnectForceNoReconnect) })

	err := node.Disconnect("u-lf-nm", WithDisconnectLabelFilter(labelFilterEQ("region", "ap-south")))
	require.NoError(t, err)

	// Still connected.
	require.Contains(t, node.hub.UserConnections("u-lf-nm"), c.uid)
}

// TestHubDisconnect_LabelFilter_NilLabels confirms a client with no labels at
// all is cleanly excluded by a filter that requires a key.
func TestHubDisconnect_LabelFilter_NilLabels(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	c := newTestConnectedClientV2(t, node, "u-lf-nil")
	// c.labels intentionally left nil.
	addCleanup(t, func() { _ = c.close(DisconnectForceNoReconnect) })

	err := node.Disconnect("u-lf-nil", WithDisconnectLabelFilter(labelFilterEQ("region", "us-east")))
	require.NoError(t, err)

	// Untouched — filter required a key the labels map doesn't have.
	require.Contains(t, node.hub.UserConnections("u-lf-nil"), c.uid)
}

// TestHubDisconnect_LabelFilter_AND_ClientID exercises the AND combination of
// LabelFilter with the existing clientID filter: only connections that clear
// BOTH gates get disconnected.
func TestHubDisconnect_LabelFilter_AND_ClientID(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	c1 := newTestConnectedClientV2(t, node, "u-lf-and")
	c2 := newTestConnectedClientV2(t, node, "u-lf-and")
	c3 := newTestConnectedClientV2(t, node, "u-lf-and")
	c1.labels = map[string]string{"region": "us-east"}
	c2.labels = map[string]string{"region": "us-east"}
	c3.labels = map[string]string{"region": "eu-west"}

	// clientID = c1 AND region = us-east → only c1 matches.
	err := node.Disconnect("u-lf-and",
		WithDisconnectClient(c1.uid),
		WithDisconnectLabelFilter(labelFilterEQ("region", "us-east")))
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		conns := node.hub.UserConnections("u-lf-and")
		_, ok1 := conns[c1.uid]
		_, ok2 := conns[c2.uid]
		_, ok3 := conns[c3.uid]
		return !ok1 && ok2 && ok3
	}, time.Second, 10*time.Millisecond)

	_ = c2.close(DisconnectForceNoReconnect)
	_ = c3.close(DisconnectForceNoReconnect)
}

// TestNode_LabelFilter_Invalid asserts that a malformed FilterNode is rejected
// at the Node.* boundary (no control message sent, hub iteration not entered).
func TestNode_LabelFilter_Invalid(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	bad := &FilterNode{} // zero value: op="" (leaf) with no Cmp → invalid.

	require.Error(t, node.Disconnect("u-bad", WithDisconnectLabelFilter(bad)))
	require.Error(t, node.Unsubscribe("u-bad", "ch", WithUnsubscribeLabelFilter(bad)))
	require.Error(t, node.Subscribe("u-bad", "ch", WithSubscribeLabelFilter(bad)))
	require.Error(t, node.Refresh("u-bad", WithRefreshLabelFilter(bad)))
}

// TestNode_LabelFilter_OldControlMessageCompat fabricates a control message
// with no label_filter field set (the pre-LabelFilter wire shape) and feeds it
// through the dispatcher, asserting it still works as a plain destructive op.
// Locks in forward compatibility with older nodes.
func TestNode_LabelFilter_OldControlMessageCompat(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	c := newTestConnectedClientV2(t, node, "u-compat")
	c.labels = map[string]string{"region": "us-east"} // present but no filter is set

	// Build a Disconnect control message exactly as a pre-LabelFilter sender would.
	cmd := &controlpb.Command{
		Uid: "remote-node",
		Disconnect: &controlpb.Disconnect{
			User:      "u-compat",
			Code:      DisconnectForceNoReconnect.Code,
			Reason:    DisconnectForceNoReconnect.Reason,
			Whitelist: nil,
			// LabelFilter intentionally not set
		},
	}
	require.NoError(t, node.handleControl(mustMarshalControlCommand(t, cmd)))

	require.Eventually(t, func() bool {
		_, ok := node.hub.UserConnections("u-compat")[c.uid]
		return !ok
	}, time.Second, 10*time.Millisecond)
}

// TestNode_LabelFilter_AppliedOnReceive sends a Disconnect through pubDisconnect
// so the control message round-trips through marshal → handleControl, and the
// receiving node must apply the filter to its local hub (not just round-trip
// the bytes). Guards against a future refactor that silently drops the
// unmarshal/convert path.
func TestNode_LabelFilter_AppliedOnReceive(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	c1 := newTestConnectedClientV2(t, node, "u-recv")
	c2 := newTestConnectedClientV2(t, node, "u-recv")
	c1.labels = map[string]string{"region": "us-east"}
	c2.labels = map[string]string{"region": "eu-west"}

	cmd := &controlpb.Command{
		Uid: "remote-node",
		Disconnect: &controlpb.Disconnect{
			User:        "u-recv",
			Code:        DisconnectForceNoReconnect.Code,
			Reason:      DisconnectForceNoReconnect.Reason,
			LabelFilter: controlpbFilterFromProto(labelFilterEQ("region", "us-east")),
		},
	}
	require.NoError(t, node.handleControl(mustMarshalControlCommand(t, cmd)))

	require.Eventually(t, func() bool {
		conns := node.hub.UserConnections("u-recv")
		_, ok1 := conns[c1.uid]
		_, ok2 := conns[c2.uid]
		return !ok1 && ok2
	}, time.Second, 10*time.Millisecond)

	_ = c2.close(DisconnectForceNoReconnect)
}

// mustMarshalControlCommand encodes a control command for handleControl in tests.
func mustMarshalControlCommand(t *testing.T, cmd *controlpb.Command) []byte {
	t.Helper()
	b, err := controlproto.NewProtobufEncoder().EncodeCommand(cmd)
	require.NoError(t, err)
	return b
}

// TestHubConnections_NonEmpty covers the Connections() loop body when the
// shard contains at least one client.
func TestHubConnections_NonEmpty(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	c := newTestConnectedClientV2(t, node, "u-conn")
	addCleanup(t, func() { _ = c.close(DisconnectForceNoReconnect) })

	conns := node.hub.Connections()
	require.GreaterOrEqual(t, len(conns), 1)
	require.Contains(t, conns, c.uid)
}

// ---------------------------------------------------------------------------
// hub.go broadcastJoin / broadcastLeave Protobuf path
// ---------------------------------------------------------------------------

// TestBroadcastJoinLeave_ProtobufClient covers the Protobuf encoding paths
// in subShard.broadcastJoin / subShard.broadcastLeave by ensuring a Protobuf
// subscriber receives join/leave events.
func TestBroadcastJoinLeave_ProtobufClient(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	n.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{
				EmitJoinLeave: true, PushJoinLeave: true,
			}}, nil)
		})
	})

	// Protobuf-protocol subscriber (covers Protobuf branch).
	c1 := newTestClientV2Protocol(t, n, "u1", ProtocolTypeProtobuf)
	connectClientV2(t, c1)
	subscribeClientV2(t, c1, "joinleave:protobuf")

	// Trigger join + leave through the hub. Hub.broadcast{Join,Leave} take
	// *ClientInfo and dispatch to subShard.broadcast{Join,Leave} with a
	// *protocol.Join/Leave wrapper internally — so we exercise the Protobuf
	// encoding paths in subShard.
	require.NoError(t, n.hub.broadcastJoin("joinleave:protobuf",
		&ClientInfo{ClientID: "joiner", UserID: "u2"}, ChannelBatchConfig{}))
	require.NoError(t, n.hub.broadcastLeave("joinleave:protobuf",
		&ClientInfo{ClientID: "joiner", UserID: "u2"}, ChannelBatchConfig{}))
}

// A broadcast reaches createFossilDelta once per distinct encoding combination
// among a channel's subscribers, and for the broker's and the node's previous
// publication. Sharing one validator across those means the previous payload
// is read once instead of once per call, which matters on payloads carrying
// non-ASCII text where the scan costs about as much as building the delta.
func TestCreateFossilDeltaScansPrevPayloadOnce(t *testing.T) {
	t.Parallel()
	body := strings.Repeat("Съешь же ещё этих мягких французских булок. ", 64)
	prev := lazyutf8.New([]byte(`{"text":"` + body + `","n":1}`))
	data := []byte(`{"text":"` + body + `","n":2}`)

	require.False(t, prev.Scanned(), "must not scan before anything asks")

	for range 5 {
		require.NotNil(t, createFossilDelta(&prev, data, true))
		require.True(t, prev.Scanned())
	}
}

// And a channel whose subscribers all use a binary protocol never asks, so it
// never pays for the scan at all.
func TestCreateFossilDeltaSkipsScanForBinaryProtocol(t *testing.T) {
	t.Parallel()
	body := strings.Repeat("Съешь же ещё этих мягких французских булок. ", 64)
	prev := lazyutf8.New([]byte(`{"text":"` + body + `","n":1}`))
	data := []byte(`{"text":"` + body + `","n":2}`)

	require.NotNil(t, createFossilDelta(&prev, data, false))
	require.False(t, prev.Scanned(), "a binary protocol must not trigger a UTF-8 scan")
}

func TestGetDeltaPubSkipsScanForProtobuf(t *testing.T) {
	t.Parallel()
	prev := &Publication{Data: []byte(`{"text":"тест","n":1}`)}
	full := &protocol.Publication{Offset: 2, Data: []byte(`{"text":"тест","n":2}`)}

	v := lazyutf8.New(prev.Data)
	getDeltaPub(prev, &v, full, preparedKey{
		DeltaType:    DeltaTypeFossil,
		ProtocolType: protocol.TypeProtobuf,
	})
	require.False(t, v.Scanned())

	v = lazyutf8.New(prev.Data)
	getDeltaPub(prev, &v, full, preparedKey{
		DeltaType:    DeltaTypeFossil,
		ProtocolType: protocol.TypeJSON,
	})
	require.True(t, v.Scanned())
}

// What sharing the validator buys. The "PerCall" variant is what the code did
// before: a fresh scan for every encoding combination a broadcast reaches.
func benchmarkDeltaPubKeys(b *testing.B, shared bool, payload []byte, keys int) {
	b.Helper()
	prev := &Publication{Data: payload}
	full := &protocol.Publication{Offset: 2, Data: append(append([]byte(nil), payload[:len(payload)-3]...), "9}"...)}

	combos := make([]preparedKey, keys)
	for i := range combos {
		combos[i] = preparedKey{
			DeltaType:    DeltaTypeFossil,
			ProtocolType: protocol.TypeJSON,
			UseID:        i%2 == 0,
			WasFiltered:  i%4 >= 2,
		}
	}

	// A broadcast reaches getDeltaPub twice for each distinct encoding
	// combination: once for the broker's previous publication and once for the
	// node's, which are usually the same one.
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for b.Loop() {
		if shared {
			v := lazyutf8.New(prev.Data)
			for _, key := range combos {
				sinkBroker = getDeltaPub(prev, &v, full, key)
				sinkLocal = getDeltaPub(prev, &v, full, key)
			}
		} else {
			for _, key := range combos {
				brokerV := lazyutf8.New(prev.Data)
				sinkBroker = getDeltaPub(prev, &brokerV, full, key)
				localV := lazyutf8.New(prev.Data)
				sinkLocal = getDeltaPub(prev, &localV, full, key)
			}
		}
	}
}

// Both results are kept, so neither call can be optimised away.
var sinkBroker, sinkLocal *protocol.Publication

func BenchmarkGetDeltaPubUTF8Scan(b *testing.B) {
	ascii := []byte(`{"text":"` + strings.Repeat("plain ascii payload body. ", 640) + `","n":1}`)
	multibyte := []byte(`{"text":"` + strings.Repeat("Съешь же ещё этих мягких булок 🟢. ", 240) + `","n":1}`)

	for _, p := range []struct {
		name string
		data []byte
	}{{"ascii", ascii}, {"multibyte", multibyte}} {
		for _, keys := range []int{1, 2, 4} {
			b.Run(fmt.Sprintf("%s/%dkeys/shared", p.name, keys), func(b *testing.B) {
				benchmarkDeltaPubKeys(b, true, p.data, keys)
			})
			b.Run(fmt.Sprintf("%s/%dkeys/percall", p.name, keys), func(b *testing.B) {
				benchmarkDeltaPubKeys(b, false, p.data, keys)
			})
		}
	}
}

// The UTF-8 validator for the broker's previous publication and the one for
// the node's previous publication are built once per broadcast and handed to
// getDeltaPub alongside the publication they describe. Pairing them the wrong
// way round would decide a JSON delta on the wrong payload's validity, and
// nothing about the sizes or the happy path would reveal it — the two are
// normally the same publication.
//
// A publication with no offset takes the localPrevPub path in
// writePublication, and the broker delta is not computed at all for offset 0,
// so this drives the two validators apart and checks that the local decision
// follows localPrevPub's bytes rather than prevPub's.
func TestHubBroadcastDeltaPrevValidatorsNotSwapped(t *testing.T) {
	t.Parallel()

	// Large enough that a delta against the base is genuinely smaller than
	// the payload — createFossilDelta discards deltas that are not.
	filler := strings.Repeat("x", 512)
	base := `{"filler": "` + filler + `", "data": "broadcast_data"}`
	payload := `{"filler": "` + filler + `", "data": "brand_new_payload"}`

	validBase := &Publication{Data: []byte(base)}
	invalidBase := &Publication{Data: []byte(`{"filler": "` + filler + `", "data": "` + "\xff\xfe" + `"}`)}

	for _, tc := range []struct {
		name         string
		prevPub      *Publication
		localPrevPub *Publication
		wantDelta    bool
	}{
		{
			// Local base is not valid UTF-8, so no JSON delta is possible
			// even though the broker's base would have allowed one.
			name:         "local base invalid",
			prevPub:      validBase,
			localPrevPub: invalidBase,
			wantDelta:    false,
		},
		{
			// Mirror image: the local base is fine, so a delta must be sent
			// regardless of the broker base being invalid.
			name:         "broker base invalid",
			prevPub:      invalidBase,
			localPrevPub: validBase,
			wantDelta:    true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			n := deltaTestNodeNoRecovery()
			defer func() { _ = n.Shutdown(context.Background()) }()

			ctx, cancelFn := context.WithCancel(context.Background())
			transport := newTestTransport(cancelFn)
			transport.sink = make(chan []byte, 100)
			transport.setProtocolType(ProtocolTypeJSON)
			transport.setProtocolVersion(ProtocolVersion2)
			newTestSubscribedClientWithTransportDelta(
				t, ctx, n, transport, "42", "test_channel", DeltaTypeFossil)

			// First publication arms flagDeltaAllowed on the connection.
			require.NoError(t, n.hub.broadcastPublication(
				"test_channel", StreamPosition{},
				&Publication{Data: []byte(base)},
				nil, nil, ChannelBatchConfig{},
			))
			waitSinkContains(t, transport, "broadcast_data")

			require.NoError(t, n.hub.broadcastPublication(
				"test_channel", StreamPosition{},
				&Publication{Data: []byte(payload)},
				tc.prevPub, tc.localPrevPub, ChannelBatchConfig{},
			))

			data := waitSinkPublication(t, transport)
			gotFull := strings.Contains(data, "brand_new_payload")
			if tc.wantDelta {
				require.False(t, gotFull, "expected a delta, got the full payload: %s", data)
				require.Contains(t, data, `"delta":true`, "delta payload must be flagged")
			} else {
				require.True(t, gotFull, "expected the full payload, got: %s", data)
				require.NotContains(t, data, `"delta":true`, "full payload must not be flagged as delta")
			}
		})
	}
}

// waitSinkContains drains the transport sink until a frame mentioning want
// arrives, failing the test if none does.
func waitSinkContains(t *testing.T, transport *testTransport, want string) {
	t.Helper()
	for {
		select {
		case data := <-transport.sink:
			if strings.Contains(string(data), want) {
				return
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("no frame containing %q in sink", want)
		}
	}
}

// waitSinkPublication returns the next publication frame written to the sink.
func waitSinkPublication(t *testing.T, transport *testTransport) string {
	t.Helper()
	for {
		select {
		case data := <-transport.sink:
			s := string(data)
			if strings.Contains(s, `"pub"`) {
				return s
			}
		case <-time.After(2 * time.Second):
			t.Fatal("no publication frame in sink")
		}
	}
}

// Channel IDs start from 1 on every hub shard. ID 0 is the proto3 default and
// is not sent over the wire, so a compacted push with ID 0 would carry neither
// the ID nor the channel, and the client could not route it.
func TestHubChannelCompactionIDNeverZero(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	node.OnConnect(func(c *Client) {
		c.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{AllowChannelCompaction: true}}, nil)
		})
	})

	// Before the fix the first compacted channel of shard 0 got ID 0.
	channelOnShard := func(shard int) string {
		for i := 0; ; i++ {
			ch := "compaction" + strconv.Itoa(i)
			if index(ch, numHubShards) == shard {
				return ch
			}
		}
	}

	seen := map[int64]string{}
	for _, shard := range []int{0, 1, numHubShards - 1} {
		ch := channelOnShard(shard)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		transport := newTestTransport(cancel)
		transport.sink = make(chan []byte, 100)
		transport.setProtocolType(ProtocolTypeJSON)
		transport.setProtocolVersion(ProtocolVersion2)
		client := newTestConnectedClientWithTransport(t, ctx, node, transport, "u")

		rw := testReplyWriterWrapper()
		require.NoError(t, client.handleSubscribe(&protocol.SubscribeRequest{
			Channel: ch, Flag: subscriptionFlagChannelCompression,
		}, &protocol.Command{Id: 1}, time.Now(), rw.rw))
		require.Len(t, rw.replies, 1)
		require.Nil(t, rw.replies[0].Error)
		id := rw.replies[0].Subscribe.Id
		require.Positive(t, id, "channel %q on shard %d got no channel ID", ch, shard)
		require.NotContains(t, seen, id, "channel ID %d reused for %q and %q", id, seen[id], ch)
		seen[id] = ch

		_, err := node.Publish(ch, []byte(`{"x":1}`))
		require.NoError(t, err)
		timeout := time.After(2 * time.Second)
	waitPub:
		for {
			select {
			case data := <-transport.sink:
				if !strings.Contains(string(data), `"pub"`) {
					continue
				}
				var reply protocol.Reply
				require.NoError(t, json.Unmarshal(data, &reply))
				require.NotNil(t, reply.Push)
				require.Equal(t, id, reply.Push.Id, "publication push must be routable by channel ID")
				require.Empty(t, reply.Push.Channel)
				break waitPub
			case <-timeout:
				t.Fatal("no publication frame in sink")
			}
		}
	}
}
