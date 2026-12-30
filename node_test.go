package centrifuge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/centrifugal/centrifuge/internal/controlpb"
	"github.com/centrifugal/centrifuge/internal/controlproto"
	"github.com/centrifugal/protocol"
	"github.com/centrifugal/protocol/cfprotobuf"
	"github.com/stretchr/testify/require"
)

type TestController struct {
	errorOnRegister       bool
	errorOnPublishControl bool
	publishControlCount   int32
}

func NewTestController() *TestController {
	return &TestController{}
}

func (e *TestController) RegisterControlEventHandler(_ ControlEventHandler) error {
	if e.errorOnRegister {
		return errors.New("boom")
	}
	return nil
}

func (e *TestController) PublishControl(_ []byte, _, _ string) error {
	atomic.AddInt32(&e.publishControlCount, 1)
	if e.errorOnPublishControl {
		return errors.New("boom")
	}
	return nil
}

type TestBroker struct {
	errorOnRegister       bool
	errorOnSubscribe      bool
	errorOnUnsubscribe    bool
	errorOnPublish        bool
	errorOnPublishControl bool
	errorOnHistory        bool
	errorOnRemoveHistory  bool

	publishCount        int32
	publishControlCount int32

	historyFunc func(_ string, _ HistoryOptions) ([]*Publication, StreamPosition, error)
}

func NewTestBroker() *TestBroker {
	return &TestBroker{}
}

func (e *TestBroker) RegisterEventHandler(_ BrokerEventHandler) error {
	if e.errorOnRegister {
		return errors.New("boom")
	}
	return nil
}

func (e *TestBroker) Publish(ctx context.Context, _ string, _ []byte, _ PublishOptions) (PublishResult, error) {
	atomic.AddInt32(&e.publishCount, 1)
	if e.errorOnPublish {
		return PublishResult{}, errors.New("boom")
	}
	return PublishResult{}, nil
}

func (e *TestBroker) PublishControl(_ []byte, _, _ string) error {
	atomic.AddInt32(&e.publishControlCount, 1)
	if e.errorOnPublishControl {
		return errors.New("boom")
	}
	return nil
}

func (e *TestBroker) Subscribe(_ ...string) error {
	if e.errorOnSubscribe {
		return errors.New("boom")
	}
	return nil
}

func (e *TestBroker) Unsubscribe(_ ...string) error {
	if e.errorOnUnsubscribe {
		return errors.New("boom")
	}
	return nil
}

func (e *TestBroker) History(ctx context.Context, ch string, opts HistoryOptions) ([]*Publication, StreamPosition, error) {
	if e.historyFunc != nil {
		return e.historyFunc(ch, opts)
	}
	if e.errorOnHistory {
		return nil, StreamPosition{}, errors.New("boom")
	}
	return nil, StreamPosition{}, nil
}

func (e *TestBroker) RemoveHistory(ctx context.Context, _ string) error {
	if e.errorOnRemoveHistory {
		return errors.New("boom")
	}
	return nil
}

type TestPresenceManager struct {
	errorOnPresence       bool
	errorOnPresenceStats  bool
	errorOnAddPresence    bool
	errorOnRemovePresence bool

	joinCount  int32
	leaveCount int32
}

func NewTestPresenceManager() *TestPresenceManager {
	return &TestPresenceManager{}
}

func (e *TestPresenceManager) RegisterEventHandler(_ PresenceEventHandler) error { return nil }
func (e *TestPresenceManager) Subscribe(_ ...string) error                       { return nil }
func (e *TestPresenceManager) Unsubscribe(_ ...string) error                     { return nil }

// AddPresence counts every EmitJoin as a published join.
func (e *TestPresenceManager) AddPresence(ctx context.Context, _ string, _ *ClientInfo, opts AddPresenceOptions) (AddPresenceResult, error) {
	if e.errorOnAddPresence {
		return AddPresenceResult{}, errors.New("boom")
	}
	if opts.EmitJoin {
		atomic.AddInt32(&e.joinCount, 1)
	}
	return AddPresenceResult{Joined: opts.EmitJoin}, nil
}

// RemovePresence counts every EmitLeave as a published leave.
func (e *TestPresenceManager) RemovePresence(ctx context.Context, _ string, _ *ClientInfo, opts RemovePresenceOptions) (RemovePresenceResult, error) {
	if e.errorOnRemovePresence {
		return RemovePresenceResult{}, errors.New("boom")
	}
	if opts.EmitLeave {
		atomic.AddInt32(&e.leaveCount, 1)
	}
	return RemovePresenceResult{Left: opts.EmitLeave}, nil
}

func (e *TestPresenceManager) Presence(ctx context.Context, _ string, _ PresenceOptions) (PresenceResult, error) {
	if e.errorOnPresence {
		return PresenceResult{}, errors.New("boom")
	}
	return PresenceResult{}, nil
}

func (e *TestPresenceManager) PresenceStats(ctx context.Context, _ string) (PresenceStats, error) {
	if e.errorOnPresenceStats {
		return PresenceStats{}, errors.New("boom")
	}
	return PresenceStats{}, nil
}

func nodeWithBroker(broker Broker) *Node {
	c := Config{}
	n, err := New(c)
	if err != nil {
		panic(err)
	}
	n.SetBroker(broker)
	err = n.Run()
	if err != nil {
		panic(err)
	}
	return n
}

func nodeWithTestBroker() *Node {
	return nodeWithBroker(NewTestBroker())
}

func nodeWithTestPresenceManager() *Node {
	n, err := New(Config{})
	if err != nil {
		panic(err)
	}
	n.SetPresenceManager(NewTestPresenceManager())
	if err := n.Run(); err != nil {
		panic(err)
	}
	return n
}

func nodeWithTestController() *Node {
	c := Config{}
	n, err := New(c)
	if err != nil {
		panic(err)
	}
	controller := NewTestController()
	n.SetController(controller)
	err = n.Run()
	if err != nil {
		panic(err)
	}
	return n
}

func nodeWithPresenceManager(presenceManager PresenceManager) *Node {
	c := Config{}
	n, err := New(c)
	if err != nil {
		panic(err)
	}
	n.SetPresenceManager(presenceManager)
	err = n.Run()
	if err != nil {
		panic(err)
	}
	return n
}

func defaultNodeNoHandlers() *Node {
	n, err := New(Config{
		LogLevel:                        LogLevelTrace,
		LogHandler:                      func(entry LogEntry) {},
		ClientChannelPositionMaxTimeLag: 5 * time.Second,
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

func defaultTestNodeBenchmark(b *testing.B) *Node {
	c := Config{
		LogLevel: LogLevelError,
		LogHandler: func(entry LogEntry) {
			b.Fatal(entry.Message, entry.Fields)
		},
	}
	n, err := New(c)
	if err != nil {
		panic(err)
	}
	n.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{}, nil)
		})
		client.OnPublish(func(e PublishEvent, cb PublishCallback) {
			cb(PublishReply{}, nil)
		})
	})
	err = n.Run()
	if err != nil {
		panic(err)
	}
	return n
}

func defaultTestNode() *Node {
	n := defaultNodeNoHandlers()
	n.OnCommandProcessed(func(client *Client, event CommandProcessedEvent) {})
	n.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{}, nil)
		})
		client.OnPublish(func(e PublishEvent, cb PublishCallback) {
			cb(PublishReply{}, nil)
		})
	})
	return n
}

// defaultTestNodeT is defaultTestNode shut down when the test ends.
func defaultTestNodeT(tb testing.TB) *Node {
	n := defaultTestNode()
	addCleanup(tb, func() { _ = n.Shutdown(context.Background()) })
	return n
}

// closeReplaced closes a broker of a node that ran, before a test sets another
// one in its place: Node.Shutdown closes only the node's current brokers, so
// the replaced one would run its workers, and keep its node in memory, until
// the process ends.
func closeReplaced(b any) {
	if c, ok := b.(Closer); ok {
		_ = c.Close(context.Background())
	}
}

func TestErrorMessage(t *testing.T) {
	t.Parallel()
	errMessage := ErrorTooManyRequests.Error()
	require.Equal(t, "111: too many requests", errMessage)
}

func TestNode_Shutdown(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	require.NoError(t, n.Shutdown(context.Background()))
	require.True(t, n.shutdown)
	// Test second call does not return error.
	require.NoError(t, n.Shutdown(context.Background()))
}

func TestNode_shutdownCmd(t *testing.T) {
	t.Parallel()
	// Testing that shutdownCmd removes node from nodes registry.
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()
	require.NoError(t, n.shutdownCmd(n.ID()))
	require.True(t, len(n.nodes.list()) == 0)
	require.True(t, n.nodes.size() == 0)
}

func TestClientEventHub(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()
	n.OnConnect(func(_ *Client) {})
	require.NotNil(t, n.clientEvents.connectHandler)
}

func TestNodeRegistry(t *testing.T) {
	t.Parallel()
	registry := newNodeRegistry("node1")
	nodeInfo1 := controlpb.Node{Uid: "node1"}
	nodeInfo2 := controlpb.Node{Uid: "node2"}
	registry.add(&nodeInfo1)
	registry.add(&nodeInfo1) // Make sure update works.
	registry.add(&nodeInfo2)
	require.Equal(t, 2, len(registry.list()))
	require.Equal(t, 2, registry.size())
	info, ok := registry.get("node1")
	require.True(t, ok)
	require.Equal(t, "node1", info.Uid)
	registry.clean(10 * time.Second)
	time.Sleep(2 * time.Second)
	registry.clean(time.Second)
	// Current node info should still be in node registry - we never delete it.
	require.Equal(t, 1, len(registry.list()))
	require.Equal(t, 1, registry.size())
}

func TestNodeLogHandler(t *testing.T) {
	t.Parallel()
	doneCh := make(chan struct{})
	n, _ := New(Config{
		LogLevel: LogLevelInfo,
		LogHandler: func(entry LogEntry) {
			require.Equal(t, LogLevelInfo, entry.Level)
			require.Equal(t, "test2", entry.Message)
			close(doneCh)
		},
	})
	// Debug should not be logged.
	n.logger.log(newLogEntry(LogLevelDebug, "test1", nil))
	n.logger.log(newLogEntry(LogLevelInfo, "test2", nil))
	select {
	case <-doneCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout processing log in handler")
	}
}

func TestNode_SetBroker(t *testing.T) {
	t.Parallel()
	n, _ := New(Config{})
	broker := testMemoryBroker()
	addCleanup(t, func() { _ = broker.node.Shutdown(context.Background()) })
	n.SetBroker(broker)
	require.Equal(t, n.broker, broker)
}

func TestNode_SetPresenceManager_NilPresenceManager(t *testing.T) {
	t.Parallel()
	n, _ := New(Config{})
	n.SetPresenceManager(nil)
	require.NoError(t, n.addPresence("test", &ClientInfo{ClientID: "uid"}, AddPresenceOptions{EmitJoin: true}))
	require.NoError(t, n.removePresence("test", &ClientInfo{ClientID: "uid"}, RemovePresenceOptions{EmitLeave: true}))
	_, err := n.Presence("test", PresenceOptions{})
	require.Equal(t, ErrorNotAvailable, err)
	_, err = n.PresenceStats("test")
	require.Equal(t, ErrorNotAvailable, err)
}

func TestNode_LogEnabled(t *testing.T) {
	t.Parallel()
	n, _ := New(Config{
		LogLevel:   LogLevelInfo,
		LogHandler: func(entry LogEntry) {},
	})
	require.False(t, n.logEnabled(LogLevelDebug))
	require.True(t, n.logEnabled(LogLevelInfo))
}

func TestNode_RunError(t *testing.T) {
	t.Parallel()
	broker := NewTestBroker()
	broker.errorOnRegister = true
	node, err := New(Config{})
	require.NoError(t, err)
	node.SetBroker(broker)
	defer func() { _ = node.Shutdown(context.Background()) }()
	require.Error(t, node.Run())
}

func TestNode_RunPubControlError(t *testing.T) {
	t.Parallel()
	controller := NewTestController()
	controller.errorOnPublishControl = true
	node, err := New(Config{})
	require.NoError(t, err)
	node.SetController(controller)
	defer func() { _ = node.Shutdown(context.Background()) }()
	require.Error(t, node.Run())
}

func TestNode_SetPresenceManager(t *testing.T) {
	t.Parallel()
	n, _ := New(Config{})
	presenceManager := testMemoryPresenceManager(t)
	addCleanup(t, func() { _ = presenceManager.node.Shutdown(context.Background()) })
	n.SetPresenceManager(presenceManager)
	require.Equal(t, n.presenceManager, presenceManager)
}

func TestNode_Info(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()
	info, err := n.Info()
	require.NoError(t, err)
	require.Len(t, info.Nodes, 1)
}

func TestNode_handleJoin(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()
	err := n.handleJoin("test", &ClientInfo{})
	require.NoError(t, err)
}

func TestNode_handleLeave(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()
	err := n.handleLeave("test", &ClientInfo{})
	require.NoError(t, err)
}

func TestNode_Subscribe(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	done := make(chan struct{})
	n.OnConnect(func(client *Client) {
		client.OnUnsubscribe(func(event UnsubscribeEvent) {
			require.Equal(t, "42", client.UserID())
			require.Equal(t, "test_channel", event.Channel)
			require.True(t, event.ServerSide)
			require.Equal(t, UnsubscribeCodeServer, event.Code)
			close(done)
		})
	})

	newTestConnectedClientV2(t, n, "42")

	err := n.Subscribe("42", "test_channel", WithRecoverSince(&StreamPosition{0, "test"}))
	require.NoError(t, err)
	require.Equal(t, 1, n.hub.NumSubscribers("test_channel"))

	err = n.Unsubscribe("42", "test_channel")
	require.NoError(t, err)
	select {
	case <-done:
	case <-time.After(time.Second):
		require.Fail(t, "timeout")
	}
	require.Zero(t, n.hub.NumSubscribers("test_channel"))
}

func TestNode_Unsubscribe(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	err := n.Unsubscribe("42", "test_channel")
	require.NoError(t, err)

	done := make(chan struct{})
	n.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{}, nil)
		})
		client.OnUnsubscribe(func(event UnsubscribeEvent) {
			require.Equal(t, "42", client.UserID())
			close(done)
		})
	})

	client := newTestSubscribedClientV2(t, n, "42", "test_channel")

	err = n.Unsubscribe("42", "test_channel")
	require.NoError(t, err)
	select {
	case <-done:
	case <-time.After(time.Second):
		require.Fail(t, "timeout")
	}
	require.Zero(t, n.hub.NumSubscribers("test_channel"))
	require.NotContains(t, client.channels, "test_channel")
}

func TestNode_Disconnect(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	err := n.Disconnect("42")
	require.NoError(t, err)

	done := make(chan struct{})
	n.OnConnect(func(client *Client) {
		client.OnDisconnect(func(event DisconnectEvent) {
			require.Equal(t, "42", client.UserID())
			require.Equal(t, DisconnectBadRequest.Code, event.Code)
			close(done)
		})
	})

	newTestConnectedClientV2(t, n, "42")

	err = n.Disconnect("42", WithCustomDisconnect(DisconnectBadRequest))
	require.NoError(t, err)
	select {
	case <-done:
	case <-time.After(time.Second):
		require.Fail(t, "timeout")
	}
	require.True(t, len(n.hub.UserConnections("42")) == 0)
}

func TestNode_pubUnsubscribe(t *testing.T) {
	t.Parallel()
	node := nodeWithTestController()
	defer func() { _ = node.Shutdown(context.Background()) }()

	testController, _ := node.controller.(*TestController)
	require.EqualValues(t, 1, testController.publishControlCount)

	err := node.pubUnsubscribe("42", "holypeka", unsubscribeServer, "", "", nil, false)
	require.NoError(t, err)
	require.EqualValues(t, 2, testController.publishControlCount)
}

func TestNode_pubDisconnect(t *testing.T) {
	t.Parallel()
	node := nodeWithTestController()
	defer func() { _ = node.Shutdown(context.Background()) }()

	testController, _ := node.controller.(*TestController)
	require.EqualValues(t, 1, testController.publishControlCount)

	err := node.pubDisconnect("42", DisconnectForceNoReconnect, "", "", nil, nil, false)
	require.NoError(t, err)
	require.EqualValues(t, 2, testController.publishControlCount)
}

func TestNode_publishJoin(t *testing.T) {
	t.Parallel()
	n := nodeWithTestPresenceManager()
	defer func() { _ = n.Shutdown(context.Background()) }()

	pm, _ := n.presenceManager.(*TestPresenceManager)
	require.EqualValues(t, 0, pm.joinCount)

	// Join of a channel without presence.
	err := n.addPresence("test_channel", &ClientInfo{}, AddPresenceOptions{EmitJoin: true, SkipStore: true})
	require.NoError(t, err)
	require.EqualValues(t, 1, pm.joinCount)

	// Join with presence.
	err = n.addPresence("test_channel", &ClientInfo{}, AddPresenceOptions{EmitJoin: true})
	require.NoError(t, err)
	require.EqualValues(t, 2, pm.joinCount)

	// Presence update without join.
	err = n.addPresence("test_channel", &ClientInfo{}, AddPresenceOptions{})
	require.NoError(t, err)
	require.EqualValues(t, 2, pm.joinCount)
}

func TestNode_publishLeave(t *testing.T) {
	t.Parallel()
	n := nodeWithTestPresenceManager()
	defer func() { _ = n.Shutdown(context.Background()) }()

	pm, _ := n.presenceManager.(*TestPresenceManager)
	require.EqualValues(t, 0, pm.leaveCount)

	err := n.removePresence("test_channel", &ClientInfo{}, RemovePresenceOptions{EmitLeave: true, SkipStore: true})
	require.NoError(t, err)
	require.EqualValues(t, 1, pm.leaveCount)

	err = n.removePresence("test_channel", &ClientInfo{}, RemovePresenceOptions{EmitLeave: true})
	require.NoError(t, err)
	require.EqualValues(t, 2, pm.leaveCount)

	err = n.removePresence("test_channel", &ClientInfo{}, RemovePresenceOptions{})
	require.NoError(t, err)
	require.EqualValues(t, 2, pm.leaveCount)
}

func TestNode_RemoveHistory(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	err := n.RemoveHistory("test_user")
	require.NoError(t, err)
}

func TestNode_History_ErrorOnReverseWithZeroOffset(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()
	_, err := n.History("test", WithReverse(true), WithSince(&StreamPosition{Offset: 0}))
	require.Equal(t, err, ErrorBadRequest)
}

func TestIndex(t *testing.T) {
	t.Parallel()
	require.Equal(t, 0, index("2121", 1))
}

var testPayload = map[string]any{
	"_id":        "5adece493c1a23736b037c52",
	"index":      2,
	"guid":       "478a00f4-19b1-4567-8097-013b8cc846b8",
	"isActive":   false,
	"balance":    "$2,199.02",
	"picture":    "https://placehold.it/32x32",
	"age":        25,
	"eyeColor":   "blue",
	"name":       "Swanson Walker",
	"gender":     "male",
	"company":    "SHADEASE",
	"email":      "swansonwalker@shadease.com",
	"phone":      "+1 (885) 410-3991",
	"address":    "768 Paerdegat Avenue, Gouglersville, Oklahoma, 5380",
	"registered": "2016-01-24T07:40:09 -03:00",
	"latitude":   -71.336378,
	"longitude":  -28.155956,
	"tags": []string{
		"magna",
		"nostrud",
		"irure",
		"aliquip",
		"culpa",
		"sint",
	},
	"greeting":      "Hello, Swanson Walker! You have 9 unread messages.",
	"favoriteFruit": "apple",
}

func BenchmarkNodePublishWithNoopBroker(b *testing.B) {
	node := nodeWithTestBroker()

	payload, err := json.Marshal(testPayload)
	if err != nil {
		panic(err.Error())
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := node.Publish("bench", payload)
		if err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	_ = node.Shutdown(context.Background())
}

func newFakeConn(b testing.TB, node *Node, channel string, protoType ProtocolType, sink chan []byte, protoVersion ProtocolVersion) {
	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)
	transport.setProtocolType(protoType)
	transport.setProtocolVersion(protoVersion)
	transport.setSink(sink)
	newCtx := SetCredentials(ctx, &Credentials{UserID: "test"})
	client, _ := newClient(b, newCtx, node, transport)
	connectClientV2(b, client)
	rwWrapper := testReplyWriterWrapper()
	client.channels[channel] = ChannelContext{}
	subCtx := client.subscribeCmd(&protocol.SubscribeRequest{
		Channel: channel,
	}, SubscribeReply{}, &protocol.Command{}, false, time.Now(), rwWrapper.rw)
	require.Nil(b, subCtx.disconnect)
}

func newFakeConnJSON(b testing.TB, node *Node, channel string, sink chan []byte, protoVersion ProtocolVersion) {
	newFakeConn(b, node, channel, ProtocolTypeJSON, sink, protoVersion)
}

func newFakeConnProtobuf(b testing.TB, node *Node, channel string, sink chan []byte, protoVersion ProtocolVersion) {
	newFakeConn(b, node, channel, ProtocolTypeProtobuf, sink, protoVersion)
}

func BenchmarkBroadcastMemory(b *testing.B) {
	benchmarks := []struct {
		name           string
		getFakeConn    func(b testing.TB, n *Node, channel string, sink chan []byte, protoVersion ProtocolVersion)
		numSubscribers int
		protoVersion   ProtocolVersion
	}{
		{"JSON-V1", newFakeConnJSON, 1, ProtocolVersion2},
		{"Protobuf-V1", newFakeConnProtobuf, 1, ProtocolVersion2},
		{"JSON-V1", newFakeConnJSON, 10000, ProtocolVersion2},
		{"Protobuf-V1", newFakeConnProtobuf, 10000, ProtocolVersion2},
		{"JSON-V2", newFakeConnJSON, 1, ProtocolVersion2},
		{"Protobuf-V2", newFakeConnProtobuf, 1, ProtocolVersion2},
		{"JSON-V2", newFakeConnJSON, 10000, ProtocolVersion2},
		{"Protobuf-V2", newFakeConnProtobuf, 10000, ProtocolVersion2},
	}

	for _, bm := range benchmarks {
		b.Run(fmt.Sprintf("%s_%d_sub", bm.name, bm.numSubscribers), func(b *testing.B) {
			n := defaultTestNodeBenchmark(b)
			payload := []byte(`{"input": "test"}`)
			sink := make(chan []byte, bm.numSubscribers)
			for i := 0; i < bm.numSubscribers; i++ {
				bm.getFakeConn(b, n, "test", sink, bm.protoVersion)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, err := n.Publish("test", payload)
				if err != nil {
					panic(err)
				}
				j := 0
				for {
					data := <-sink
					if bytes.Contains(data, []byte("input")) {
						j++
					}
					if j == bm.numSubscribers {
						break
					}
				}
			}
			b.StopTimer()
			_ = n.Shutdown(context.Background())
			b.ReportAllocs()
		})
	}
}

func BenchmarkHistory(b *testing.B) {
	broker := testMemoryBroker()
	numMessages := 100

	channel := "test"

	for i := 1; i <= numMessages; i++ {
		_, err := broker.node.Publish(channel, []byte(`{}`), WithHistory(numMessages, time.Minute))
		require.NoError(b, err)
	}

	b.ResetTimer()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := broker.node.History(channel)
		if err != nil {
			b.Fatal(err)
		}

	}
	b.StopTimer()
	b.ReportAllocs()
}

func TestNode_handleControl(t *testing.T) {
	t.Parallel()
	t.Run("BrokenData", func(t *testing.T) {
		t.Parallel()

		n := nodeWithTestBroker()
		defer func() { _ = n.Shutdown(context.Background()) }()

		err := n.handleControl([]byte("random"))
		require.ErrorIs(t, err, cfprotobuf.ErrTruncated)
	})

	t.Run("Node", func(t *testing.T) {
		t.Parallel()

		n := nodeWithTestBroker()
		defer func() { _ = n.Shutdown(context.Background()) }()

		enc := controlproto.NewProtobufEncoder()
		brokenCmdBytes := []byte("random")
		cmdBytes, err := enc.EncodeCommand(&controlpb.Command{
			Node: &controlpb.Node{
				Name: "new_node",
			},
		})
		require.NoError(t, err)

		err = n.handleControl(brokenCmdBytes)
		require.ErrorIs(t, err, cfprotobuf.ErrTruncated)
		err = n.handleControl(cmdBytes)
		require.NoError(t, err)
		require.NotContains(t, n.nodes.nodes, "new_node")
	})

	t.Run("Subscribe", func(t *testing.T) {
		t.Parallel()

		n := defaultNodeNoHandlers()
		defer func() { _ = n.Shutdown(context.Background()) }()

		newTestConnectedClientV2(t, n, "42")

		enc := controlproto.NewProtobufEncoder()
		cmdBytes, err := enc.EncodeCommand(&controlpb.Command{
			Subscribe: &controlpb.Subscribe{
				Channel: "test_channel",
				User:    "42",
				RecoverSince: &controlpb.StreamPosition{
					Offset: 0,
					Epoch:  "test",
				},
			},
		})
		require.NoError(t, err)
		err = n.handleControl(cmdBytes)
		require.NoError(t, err)
		require.Equal(t, 1, n.hub.NumSubscribers("test_channel"))
	})

	t.Run("Unsubscribe", func(t *testing.T) {
		t.Parallel()

		n := defaultNodeNoHandlers()
		done := make(chan struct{})
		n.OnConnect(func(client *Client) {
			client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
				cb(SubscribeReply{}, nil)
			})
			client.OnUnsubscribe(func(event UnsubscribeEvent) {
				require.Equal(t, "42", client.UserID())
				close(done)
			})
		})
		defer func() { _ = n.Shutdown(context.Background()) }()

		client := newTestSubscribedClientV2(t, n, "42", "test_channel")

		enc := controlproto.NewProtobufEncoder()
		cmdBytes, err := enc.EncodeCommand(&controlpb.Command{
			Uid: client.uid,
			Unsubscribe: &controlpb.Unsubscribe{
				Channel: "test_channel",
				User:    "42",
			},
		})
		require.NoError(t, err)
		err = n.handleControl(cmdBytes)
		select {
		case <-done:
		case <-time.After(time.Second):
			require.Fail(t, "timeout")
		}
		require.NoError(t, err)
		require.Zero(t, n.hub.NumSubscribers("test_channel"))
	})

	t.Run("Shutdown", func(t *testing.T) {
		t.Parallel()

		n := defaultNodeNoHandlers()
		defer func() { _ = n.Shutdown(context.Background()) }()

		enc := controlproto.NewProtobufEncoder()
		cmdBytes, err := enc.EncodeCommand(&controlpb.Command{
			Uid:      "",
			Shutdown: &controlpb.Shutdown{},
		})
		require.NoError(t, err)

		err = n.handleControl(cmdBytes)
		require.NoError(t, err)
	})

	t.Run("Disconnect", func(t *testing.T) {
		t.Parallel()

		n := defaultTestNode()
		done := make(chan struct{})
		n.OnConnect(func(client *Client) {
			client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
				cb(SubscribeReply{}, nil)
			})
			client.OnDisconnect(func(event DisconnectEvent) {
				require.Equal(t, "42", client.UserID())
				close(done)
			})
		})
		defer func() { _ = n.Shutdown(context.Background()) }()

		client := newTestSubscribedClientV2(t, n, "42", "test_channel")

		enc := controlproto.NewProtobufEncoder()
		cmdBytes, err := enc.EncodeCommand(&controlpb.Command{
			Uid: client.uid,
			Disconnect: &controlpb.Disconnect{
				User: "42",
			},
		})
		require.NoError(t, err)

		err = n.handleControl(cmdBytes)
		select {
		case <-done:
		case <-time.After(time.Second):
			require.Fail(t, "timeout")
		}
		require.NoError(t, err)
		require.Zero(t, n.hub.NumSubscribers("test_channel"))
		require.Zero(t, len(n.hub.UserConnections("42")))
	})

	t.Run("Refresh", func(t *testing.T) {
		t.Parallel()

		n := defaultTestNode()
		defer func() { _ = n.Shutdown(context.Background()) }()

		enc := controlproto.NewProtobufEncoder()
		cmdBytes, err := enc.EncodeCommand(&controlpb.Command{
			Uid: "",
			Refresh: &controlpb.Refresh{
				User: "42",
			},
		})
		require.NoError(t, err)
		err = n.handleControl(cmdBytes)
		require.NoError(t, err)
	})

	t.Run("Unknown", func(t *testing.T) {
		t.Parallel()

		n := defaultTestNode()
		defer func() { _ = n.Shutdown(context.Background()) }()

		client := newTestSubscribedClientV2(t, n, "42", "test_channel")

		enc := controlproto.NewProtobufEncoder()
		cmdBytes, err := enc.EncodeCommand(&controlpb.Command{
			Uid: client.uid,
		})
		require.NoError(t, err)

		err = n.handleControl(cmdBytes)
		require.NoError(t, err)
	})
}

func Test_infoFromProto(t *testing.T) {
	t.Parallel()
	info := infoFromProto(nil)
	require.Nil(t, info)

	info = infoFromProto(&protocol.ClientInfo{
		User:   "user",
		Client: "client",
	})
	require.NotNil(t, info)
	require.Equal(t, info.UserID, "user")
	require.Equal(t, info.ClientID, "client")
	require.Nil(t, info.ConnInfo)
	require.Nil(t, info.ChanInfo)

	info = infoFromProto(&protocol.ClientInfo{
		User:     "user",
		Client:   "client",
		ConnInfo: []byte("conn_info"),
		ChanInfo: []byte("chan_info"),
	})
	require.NotNil(t, info)
	require.Equal(t, info.UserID, "user")
	require.Equal(t, info.ClientID, "client")
	require.Equal(t, info.ConnInfo, []byte("conn_info"))
	require.Equal(t, info.ChanInfo, []byte("chan_info"))
}

func Test_infoToProto(t *testing.T) {
	t.Parallel()
	info := infoToProto(nil)
	require.Nil(t, info)

	info = infoToProto(&ClientInfo{
		UserID:   "user",
		ClientID: "client",
	})
	require.NotNil(t, info)
	require.Equal(t, info.User, "user")
	require.Equal(t, info.Client, "client")
	require.Nil(t, info.ConnInfo)
	require.Nil(t, info.ChanInfo)

	info = infoToProto(&ClientInfo{
		UserID:   "user",
		ClientID: "client",
		ConnInfo: []byte("conn_info"),
		ChanInfo: []byte("chan_info"),
	})
	require.NotNil(t, info)
	require.Equal(t, info.User, "user")
	require.Equal(t, info.Client, "client")
	require.Equal(t, info.ConnInfo, protocol.Raw("conn_info"))
	require.Equal(t, info.ChanInfo, protocol.Raw("chan_info"))
}

func Test_pubToProto(t *testing.T) {
	t.Parallel()
	pub := pubToProto(nil)
	require.Nil(t, pub)

	pub = pubToProto(&Publication{
		Offset: 42,
		Data:   []byte("data"),
		Info: &ClientInfo{
			ClientID: "client_id",
		},
	})
	require.Equal(t, uint64(42), pub.Offset)
	require.Equal(t, protocol.Raw("data"), pub.Data)
	require.NotNil(t, pub.Info)
	require.Equal(t, pub.Info.Client, "client_id")
}

func Test_pubFromProto(t *testing.T) {
	t.Parallel()
	pub := pubFromProto(nil)
	require.Nil(t, pub)

	pub = pubFromProto(&protocol.Publication{
		Data: []byte("data"),
		Info: &protocol.ClientInfo{
			Client: "client_id",
		},
		Offset: 42,
	})
	require.Equal(t, uint64(42), pub.Offset)
	require.Equal(t, []byte("data"), pub.Data)
	require.NotNil(t, pub.Info)
	require.Equal(t, pub.Info.ClientID, "client_id")
}

func TestNode_OnSurvey(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnSurvey(func(event SurveyEvent, callback SurveyCallback) {
		go func() {
			require.Nil(t, event.Data)
			require.Equal(t, "test_op", event.Op)
			callback(SurveyReply{
				Data: []byte("1"),
				Code: 1,
			})
		}()
	})

	results, err := node.Survey(context.Background(), "test_op", nil, "")
	require.NoError(t, err)
	require.Len(t, results, 1)
	res, ok := results[node.ID()]
	require.True(t, ok)
	require.Equal(t, uint32(1), res.Code)
	require.Equal(t, []byte("1"), res.Data)
}

func TestNode_OnSurveyWithNodeID(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnSurvey(func(event SurveyEvent, callback SurveyCallback) {
		go func() {
			require.Nil(t, event.Data)
			require.Equal(t, "test_op", event.Op)
			callback(SurveyReply{
				Data: []byte("1"),
				Code: 1,
			})
		}()
	})

	results, err := node.Survey(context.Background(), "test_op", nil, node.ID())
	require.NoError(t, err)
	require.Len(t, results, 1)
	res, ok := results[node.ID()]
	require.True(t, ok)
	require.Equal(t, uint32(1), res.Code)
	require.Equal(t, []byte("1"), res.Data)
}

func TestNode_OnSurvey_NoHandler(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	_, err := node.Survey(context.Background(), "test_op", nil, "")
	require.Error(t, err)
	require.Equal(t, errSurveyHandlerNotRegistered, err)
}

func TestNode_OnSurvey_Timeout(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	done := make(chan struct{})

	node.OnSurvey(func(event SurveyEvent, callback SurveyCallback) {
		select {
		case <-done:
		case <-time.After(100 * time.Millisecond):
		}
		callback(SurveyReply{
			Data: []byte("1"),
			Code: 1,
		})
	})

	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	_, err := node.Survey(ctx, "test_op", nil, "")
	require.Error(t, err)
	require.Equal(t, context.DeadlineExceeded, err)
	close(done)
}

func TestNode_OnNotification(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	handlerCalled := false

	node.OnNotification(func(event NotificationEvent) {
		require.Equal(t, "notification", event.Op)
		require.Equal(t, []byte(`notification`), event.Data)
		require.Equal(t, node.ID(), event.FromNodeID)
		handlerCalled = true
	})

	err := node.Notify("notification", []byte(`notification`), "")
	require.NoError(t, err)
	require.True(t, handlerCalled)
}

func TestNode_OnNotification_SameNode(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	handlerCalled := false

	node.OnNotification(func(event NotificationEvent) {
		require.Equal(t, "notification", event.Op)
		require.Equal(t, []byte(`notification`), event.Data)
		require.Equal(t, node.ID(), event.FromNodeID)
		handlerCalled = true
	})

	err := node.Notify("notification", []byte(`notification`), node.ID())
	require.NoError(t, err)
	require.True(t, handlerCalled)
}

func TestNode_OnNotification_NoHandler(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	err := node.Notify("notification", []byte(`notification`), "")
	require.Equal(t, errNotificationHandlerNotRegistered, err)
}

func TestNode_handleNotification_NoHandler(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	err := node.handleNotification("test", &controlpb.Notification{})
	require.NoError(t, err)
}

func TestNode_handleSurveyRequest_NoHandler(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	err := node.handleSurveyRequest("test", &controlpb.SurveyRequest{})
	require.NoError(t, err)
}

func TestErrors(t *testing.T) {
	t.Parallel()
	err := ErrorUnauthorized
	protoErr := err.toProto()
	require.Equal(t, ErrorUnauthorized.Code, protoErr.Code)
	err = ErrorUnknownChannel
	errText := err.Error()
	require.Equal(t, "102: unknown channel", errText)
}

func TestSingleFlightHistory(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	node.config.UseSingleFlight = true
	defer func() { _ = node.Shutdown(context.Background()) }()
	result, err := node.History("test", WithLimit(1), WithSince(&StreamPosition{
		Offset: 0,
		Epoch:  "",
	}))
	require.NoError(t, err)
	require.Len(t, result.Publications, 0)
	_, _ = node.Publish("test", []byte("{}"), WithHistory(10, 60*time.Second))
	result, err = node.History("test", WithLimit(1), WithSince(&StreamPosition{
		Offset: 0,
		Epoch:  "",
	}))
	require.NoError(t, err)
	require.Len(t, result.Publications, 1)
}

func TestSingleFlightPresence(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	node.config.UseSingleFlight = true

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(event SubscribeEvent, callback SubscribeCallback) {
			callback(SubscribeReply{
				Options: SubscribeOptions{
					EmitPresence: true,
				},
			}, nil)
		})
	})

	defer func() { _ = node.Shutdown(context.Background()) }()
	result, err := node.Presence("test", PresenceOptions{})
	require.NoError(t, err)
	require.Len(t, presenceByClient(result), 0)

	client := newTestClient(t, node, "42")
	connectClientV2(t, client)
	subscribeClientV2(t, client, "test")

	result, err = node.Presence("test", PresenceOptions{})
	require.NoError(t, err)
	require.Len(t, presenceByClient(result), 1)

	stats, err := node.PresenceStats("test")
	require.NoError(t, err)
	require.Equal(t, 1, stats.NumClients)
	require.Equal(t, 1, stats.NumUsers)
}

func TestBrokerEventHandler_PanicsOnNil(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	require.Panics(t, func() {
		_ = node.HandlePublication("test", nil, StreamPosition{}, false, nil)
	})
	require.Panics(t, func() {
		_ = node.HandleJoin("test", nil)
	})
	require.Panics(t, func() {
		_ = node.HandleLeave("test", nil)
	})
}

func TestNode_OnNodeInfoSend(t *testing.T) {
	t.Parallel()
	n, err := New(Config{})
	if err != nil {
		panic(err)
	}
	done := make(chan struct{})

	n.OnNodeInfoSend(func() NodeInfoSendReply {
		close(done)
		return NodeInfoSendReply{
			Data: []byte("{}"),
		}
	})

	err = n.Run()
	require.NoError(t, err)
	defer func() { _ = n.Shutdown(context.Background()) }()

	select {
	case <-done:
	case <-time.After(time.Second):
		require.Fail(t, "timeout")
	}

	result, err := n.Info()
	require.NoError(t, err)
	require.Equal(t, []byte("{}"), result.Nodes[0].Data)
}

func TestNode_OnTransportWrite(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	done := make(chan struct{})

	node.OnTransportWrite(func(_ *Client, event TransportWriteEvent) bool {
		if string(event.Data) == `{"push":{"message":{"data":{}}}}` {
			close(done)
		}
		return true
	})

	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)
	sink := make(chan []byte, 1)
	transport.setSink(sink)

	client := newTestClientCustomTransport(t, ctx, node, transport, "42")

	connectClientV2(t, client)
	err := client.Send([]byte("{}"))
	require.NoError(t, err)
	select {
	case <-done:
	case <-time.After(time.Second):
		require.Fail(t, "timeout")
	}
	select {
	case <-sink:
	case <-time.After(time.Second):
		require.Fail(t, "timeout waiting for transport write")
	}
}

func TestNode_OnTransportWriteProtocolV2(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	done := make(chan struct{})

	node.OnTransportWrite(func(client *Client, event TransportWriteEvent) bool {
		if string(event.Data) == "{\"push\":{\"message\":{\"data\":{}}}}" {
			close(done)
		}
		return true
	})

	client := newTestClientV2(t, node, "42")
	connectClientV2(t, client)
	err := client.Send([]byte("{}"))
	require.NoError(t, err)
	select {
	case <-done:
	case <-time.After(time.Second):
		require.Fail(t, "timeout")
	}
}

func TestNode_OnTransportWriteSkip(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnTransportWrite(func(_ *Client, event TransportWriteEvent) bool {
		return false
	})

	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)
	sink := make(chan []byte, 1)
	transport.setSink(sink)

	client := newTestClientCustomTransport(t, ctx, node, transport, "42")

	connectClientV2(t, client)
	err := client.Send([]byte("{}"))
	require.NoError(t, err)

	select {
	case data := <-sink:
		require.Fail(t, fmt.Sprintf("message written to transport – but it must not: %s", string(data)))
	case <-time.After(time.Second):
	}
}

func TestNode_OnCommandRead(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.OnConnecting(func(ctx context.Context, event ConnectEvent) (ConnectReply, error) {
		return ConnectReply{
			Credentials: &Credentials{
				UserID: "12",
			},
		}, nil
	})

	doneConnect := make(chan struct{})
	doneSubscribe := make(chan struct{})

	node.OnCommandRead(func(client *Client, event CommandReadEvent) error {
		if event.Command.Connect != nil && event.Command.Connect.Token == "123" {
			close(doneConnect)
		}
		if event.Command.Subscribe != nil && event.Command.Subscribe.Channel == "channel" {
			close(doneSubscribe)
		}
		return nil
	})

	client := newTestClientV2(t, node, "42")
	client.HandleCommand(&protocol.Command{
		Id: 1,
		Connect: &protocol.ConnectRequest{
			Token: "123",
		},
	}, 0)
	select {
	case <-doneConnect:
	case <-time.After(time.Second):
		require.Fail(t, "timeout connect")
	}

	client.HandleCommand(&protocol.Command{
		Id: 2,
		Subscribe: &protocol.SubscribeRequest{
			Channel: "channel",
		},
	}, 0)
	select {
	case <-doneSubscribe:
	case <-time.After(time.Second):
		require.Fail(t, "timeout subscribe")
	}
}

func TestNodeCheckPosition(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	broker := NewTestBroker()
	broker.historyFunc = func(channel string, opts HistoryOptions) ([]*Publication, StreamPosition, error) {
		return nil, StreamPosition{
			Offset: 20, Epoch: "test",
		}, nil
	}
	closeReplaced(node.broker)
	node.SetBroker(broker)

	isValid, err := node.checkPosition("test", StreamPosition{
		Offset: 20,
		Epoch:  "test",
	}, 200*time.Second, 0, false)
	require.NoError(t, err)
	require.True(t, isValid)

	isValid, err = node.checkPosition("test", StreamPosition{
		Offset: 19,
		Epoch:  "test",
	}, 200*time.Second, 0, false)
	require.Equal(t, errPositionBehind{top: StreamPosition{Offset: 20, Epoch: "test"}}, err)
	require.False(t, isValid)

	isValid, err = node.checkPosition("test", StreamPosition{
		Offset: 20,
		Epoch:  "test_new",
	}, 200*time.Second, 0, false)
	require.NoError(t, err)
	require.False(t, isValid)
}

func TestNodeCheckPositionMap(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.config.Map.GetMapChannelOptions = func(channel string) MapChannelOptions {
		return MapChannelOptions{
			Mode:   MapModeRecoverable,
			KeyTTL: 60 * time.Second,
		}
	}

	// Set up map broker.
	mapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	closeReplaced(node.mapBroker)
	node.SetMapBroker(mapBroker)

	ctx := context.Background()
	channel := "test_map"

	// Publish some data to create stream position.
	result, err := mapBroker.Publish(ctx, channel, "key1", MapPublishOptions{
		Data: []byte(`{"test": 1}`),
	})
	require.NoError(t, err)
	streamPos := result.Position

	// Check with correct position - should be valid.
	isValid, err := node.checkPosition(channel, streamPos, 200*time.Second, 0, true)
	require.NoError(t, err)
	require.True(t, isValid)

	// Check with wrong offset - should be invalid.
	isValid, err = node.checkPosition(channel, StreamPosition{
		Offset: streamPos.Offset - 1,
		Epoch:  streamPos.Epoch,
	}, 200*time.Second, 0, true)
	require.Equal(t, errPositionBehind{top: streamPos}, err)
	require.False(t, isValid)

	// Check with wrong epoch - should be invalid.
	isValid, err = node.checkPosition(channel, StreamPosition{
		Offset: streamPos.Offset,
		Epoch:  "wrong_epoch",
	}, 200*time.Second, 0, true)
	require.NoError(t, err)
	require.False(t, isValid)

	// Publish more data.
	result2, err := mapBroker.Publish(ctx, channel, "key2", MapPublishOptions{
		Data: []byte(`{"test": 2}`),
	})
	require.NoError(t, err)
	streamPos2 := result2.Position

	// Old position should now be invalid.
	isValid, err = node.checkPosition(channel, streamPos, 200*time.Second, 0, true)
	require.Equal(t, errPositionBehind{top: streamPos2}, err)
	require.False(t, isValid)

	// New position should be valid.
	isValid, err = node.checkPosition(channel, streamPos2, 200*time.Second, 0, true)
	require.NoError(t, err)
	require.True(t, isValid)
}

func TestNodeCheckPositionMapWithMedium(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.config.Map.GetMapChannelOptions = func(channel string) MapChannelOptions {
		return MapChannelOptions{
			Mode:   MapModeRecoverable,
			KeyTTL: 60 * time.Second,
		}
	}
	node.config.GetChannelMediumOptions = func(channel string) ChannelMediumOptions {
		return ChannelMediumOptions{
			SharedPositionSync: true,
		}
	}
	node.config.ClientChannelPositionCheckDelay = 0

	mapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	closeReplaced(node.mapBroker)
	node.SetMapBroker(mapBroker)

	ctx := context.Background()
	channel := "test_map_medium"

	// Publish data to create stream position.
	result, err := mapBroker.Publish(ctx, channel, "key1", MapPublishOptions{
		Data: []byte(`{"test": 1}`),
	})
	require.NoError(t, err)
	streamPos := result.Position

	// Create a subscription to trigger medium creation with isMap=true.
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{
				Options: SubscribeOptions{
					Type:              SubscriptionTypeMap,
					EnablePositioning: true,
					HistoryMetaTTL:    200 * time.Second,
				},
			}, nil)
		})
	})
	client := newTestConnectedClientV2(t, node, "user1")
	subscribeMapClient(t, client, &protocol.SubscribeRequest{
		Channel: channel,
		Type:    int32(SubscriptionTypeMap),
		Phase:   MapPhaseState,
		Limit:   100,
	})

	// Now checkPosition should use the medium's SharedPositionSync path.
	// Correct position — valid.
	isValid, err := node.checkPosition(channel, streamPos, 200*time.Second, 0, true)
	require.NoError(t, err)
	require.True(t, isValid)

	// Wrong offset — invalid.
	isValid, err = node.checkPosition(channel, StreamPosition{
		Offset: streamPos.Offset + 1,
		Epoch:  streamPos.Epoch,
	}, 200*time.Second, 0, true)
	require.NoError(t, err)
	require.False(t, isValid)

	// Wrong epoch — invalid.
	isValid, err = node.checkPosition(channel, StreamPosition{
		Offset: streamPos.Offset,
		Epoch:  "wrong",
	}, 200*time.Second, 0, true)
	require.NoError(t, err)
	require.False(t, isValid)
}

func TestGetBroker(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	customBroker := NewTestBroker()
	node.config.GetBroker = func(channel string) (Broker, bool) {
		if channel == "test" {
			return nil, false
		}
		return customBroker, true
	}
	defer func() { _ = node.Shutdown(context.Background()) }()

	broker := NewTestBroker()
	closeReplaced(node.broker)
	node.SetBroker(broker)

	_, err := node.Publish("test", []byte("{}"))
	require.NoError(t, err)
	require.Equal(t, int32(1), broker.publishCount)

	_, err = node.Publish("test2", []byte("{}"))
	require.NoError(t, err)
	require.Equal(t, int32(1), broker.publishCount)
	require.Equal(t, int32(1), customBroker.publishCount)
}

func TestGetPresenceManager(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	customPresenceManager := NewTestPresenceManager()
	node.config.GetPresenceManager = func(channel string) (PresenceManager, bool) {
		if channel == "test" {
			return nil, false
		}
		return customPresenceManager, true
	}
	defer func() { _ = node.Shutdown(context.Background()) }()

	pm := NewTestPresenceManager()
	pm.errorOnPresence = true
	node.SetPresenceManager(pm)

	_, err := node.Presence("test", PresenceOptions{})
	require.Error(t, err)

	_, err = node.Presence("test2", PresenceOptions{})
	require.NoError(t, err)
}

func TestGetMapBroker(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.config.Map.GetMapChannelOptions = func(channel string) MapChannelOptions {
		return MapChannelOptions{
			Mode:   MapModeRecoverable,
			KeyTTL: 60 * time.Second,
		}
	}

	// Create two map brokers
	defaultBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	_ = defaultBroker.RegisterEventHandler(nil)

	customBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	_ = customBroker.RegisterEventHandler(nil)
	addCleanup(t, func() { _ = customBroker.Close(context.Background()) })

	// Set default broker
	closeReplaced(node.mapBroker)
	node.SetMapBroker(defaultBroker)

	// Configure GetMapBroker to route "custom:*" channels to customBroker
	node.config.Map.GetMapBroker = func(channel string) (MapBroker, bool) {
		if len(channel) >= 7 && channel[:7] == "custom:" {
			return customBroker, true
		}
		return nil, false // Use default
	}

	ctx := context.Background()

	// Publish to default channel - should use defaultBroker
	_, err = node.MapPublish(ctx, "default:test", "key1", MapPublishOptions{
		Data: []byte(`{"v":1}`),
	})
	require.NoError(t, err)

	// Publish to custom channel - should use customBroker
	_, err = node.MapPublish(ctx, "custom:test", "key1", MapPublishOptions{
		Data: []byte(`{"v":2}`),
	})
	require.NoError(t, err)

	// Read from default channel - should find the data
	result, err := node.MapStateRead(ctx, "default:test", MapReadStateOptions{Key: "key1"})
	require.NoError(t, err)
	require.Len(t, result.Publications, 1)
	require.Equal(t, []byte(`{"v":1}`), result.Publications[0].Data)

	// Read from custom channel - should find the data
	result, err = node.MapStateRead(ctx, "custom:test", MapReadStateOptions{Key: "key1"})
	require.NoError(t, err)
	require.Len(t, result.Publications, 1)
	require.Equal(t, []byte(`{"v":2}`), result.Publications[0].Data)

	// Verify isolation - default channel shouldn't find custom data
	result, err = node.MapStateRead(ctx, "default:test", MapReadStateOptions{Key: "key1"})
	require.NoError(t, err)
	require.Len(t, result.Publications, 1)
	require.Equal(t, []byte(`{"v":1}`), result.Publications[0].Data) // Still default data

	// Custom channel shouldn't find default data
	result, err = node.MapStateRead(ctx, "custom:test", MapReadStateOptions{Key: "key1"})
	require.NoError(t, err)
	require.Len(t, result.Publications, 1)
	require.Equal(t, []byte(`{"v":2}`), result.Publications[0].Data) // Still custom data
}

func TestNode_MapStreamReadUnrecoverablePosition(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.config.Map.GetMapChannelOptions = func(channel string) MapChannelOptions {
		return MapChannelOptions{
			Mode:   MapModeRecoverable,
			KeyTTL: 60 * time.Second,
		}
	}

	mapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	closeReplaced(node.mapBroker)
	node.SetMapBroker(mapBroker)

	ctx := context.Background()
	ch := "test_overflow"

	// Publish 200 messages with StreamSize=30 to force heavy trimming.
	var epoch string
	for i := 1; i <= 200; i++ {
		res, err := mapBroker.Publish(ctx, ch, fmt.Sprintf("key_%d", i), MapPublishOptions{
			Data: []byte(fmt.Sprintf("data_%d", i)),
		})
		require.NoError(t, err)
		epoch = res.Position.Epoch
	}

	// Try to recover from offset 3 — should fail because entries 4..170+ are gone.
	_, err = node.MapStreamRead(ctx, ch, MapReadStreamOptions{
		Filter: StreamFilter{
			Since: &StreamPosition{Offset: 3, Epoch: epoch},
			Limit: -1,
		},
	})
	require.ErrorIs(t, err, ErrorUnrecoverablePosition)
}

func TestNode_MapStreamReadExpiredStream(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.config.Map.GetMapChannelOptions = func(channel string) MapChannelOptions {
		return MapChannelOptions{
			Mode:   MapModeRecoverable,
			KeyTTL: 60 * time.Second,
		}
	}

	mapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	closeReplaced(node.mapBroker)
	node.SetMapBroker(mapBroker)

	ctx := context.Background()
	ch := "test_expired_stream"

	var epoch string
	for i := 1; i <= 3; i++ {
		res, err := mapBroker.Publish(ctx, ch, fmt.Sprintf("key_%d", i), MapPublishOptions{Data: []byte(`{}`)})
		require.NoError(t, err)
		epoch = res.Position.Epoch
	}
	clearMemoryMapStream(t, mapBroker, ch)

	// Entries after offset 1 are gone while top is 3.
	_, err = node.MapStreamRead(ctx, ch, MapReadStreamOptions{
		Filter: StreamFilter{Since: &StreamPosition{Offset: 1, Epoch: epoch}, Limit: 10},
	})
	require.ErrorIs(t, err, ErrorUnrecoverablePosition)

	// Already at top: nothing lost.
	res, err := node.MapStreamRead(ctx, ch, MapReadStreamOptions{
		Filter: StreamFilter{Since: &StreamPosition{Offset: 3, Epoch: epoch}, Limit: 10},
	})
	require.NoError(t, err)
	require.Empty(t, res.Publications)
	require.Equal(t, uint64(3), res.Position.Offset)

	// Offset 0 keeps "read from retained start" semantics for API callers.
	res, err = node.MapStreamRead(ctx, ch, MapReadStreamOptions{
		Filter: StreamFilter{Since: &StreamPosition{Offset: 0, Epoch: epoch}, Limit: 10},
	})
	require.NoError(t, err)
	require.Empty(t, res.Publications)
	require.Equal(t, uint64(3), res.Position.Offset)
}

func TestNode_MapRemoveEmptyKey(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.config.Map.GetMapChannelOptions = func(channel string) MapChannelOptions {
		return MapChannelOptions{
			Mode:   MapModeRecoverable,
			KeyTTL: 60 * time.Second,
		}
	}

	mapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	closeReplaced(node.mapBroker)
	node.SetMapBroker(mapBroker)

	_, err = node.MapRemove(context.Background(), "test_ch", "", MapRemoveOptions{})
	require.ErrorIs(t, err, ErrorBadRequest)
}

func TestNode_Config(t *testing.T) {
	t.Parallel()
	cfg := Config{
		LogLevel: LogLevelInfo,
	}
	n, err := New(cfg)
	require.NoError(t, err)
	defer func() { _ = n.Shutdown(context.Background()) }()
	require.Equal(t, LogLevelInfo, n.Config().LogLevel)
}

func TestNode_MapMetricMethods(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()
	// These should not panic even when metrics are initialized.
	n.IncMapBrokerCleanupErrors("test")
	n.AddMapBrokerCleanupRemoved("test", 5)
	n.SetMapBrokerCleanupLag("test", 1.5)
}

func TestNode_MapMetricMethods_NilMetrics(t *testing.T) {
	t.Parallel()
	n, err := New(Config{})
	require.NoError(t, err)
	// Before Run(), metrics may be nil — should not panic.
	n.IncMapBrokerCleanupErrors("test")
	n.AddMapBrokerCleanupRemoved("test", 5)
	n.SetMapBrokerCleanupLag("test", 1.5)
}

func TestNode_mapStateKey(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	key := n.mapStateKey("ch1", MapReadStateOptions{})
	require.Contains(t, key, "ch1")

	key = n.mapStateKey("ch1", MapReadStateOptions{
		Cursor: "abc", Limit: 10, Key: "k1", Asc: true, AllowCached: true,
		Revision: &StreamPosition{Offset: 42, Epoch: "e1"},
	})
	require.Contains(t, key, "cursor:abc")
	require.Contains(t, key, "limit:10")
	require.Contains(t, key, "key:k1")
	require.Contains(t, key, "asc:1")
	require.Contains(t, key, "cached:1")
	require.Contains(t, key, "rev_offset:42")
	require.Contains(t, key, "rev_epoch:e1")
}

func TestNode_mapStreamKey(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	key := n.mapStreamKey("ch1", MapReadStreamOptions{})
	require.Contains(t, key, "ch1")
	require.Contains(t, key, "limit:0")

	key = n.mapStreamKey("ch1", MapReadStreamOptions{
		Filter: StreamFilter{
			Since:   &StreamPosition{Offset: 5, Epoch: "e2"},
			Limit:   20,
			Reverse: true,
		},
	})
	require.Contains(t, key, "since_offset:5")
	require.Contains(t, key, "since_epoch:e2")
	require.Contains(t, key, "limit:20")
	require.Contains(t, key, "reverse:true")
}

func TestNode_MapStats(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.config.Map.GetMapChannelOptions = func(channel string) MapChannelOptions {
		return MapChannelOptions{
			Mode:   MapModeRecoverable,
			KeyTTL: 60 * time.Second,
		}
	}

	mapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	closeReplaced(node.mapBroker)
	node.SetMapBroker(mapBroker)

	ctx := context.Background()
	_, err = mapBroker.Publish(ctx, "ch", "k1", MapPublishOptions{Data: []byte(`"v"`)})
	require.NoError(t, err)

	stats, err := node.MapStats(ctx, "ch")
	require.NoError(t, err)
	require.Equal(t, 1, stats.NumKeys)
}

func TestNode_MapClear(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.config.Map.GetMapChannelOptions = func(channel string) MapChannelOptions {
		return MapChannelOptions{
			Mode:   MapModeRecoverable,
			KeyTTL: 60 * time.Second,
		}
	}

	mapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	closeReplaced(node.mapBroker)
	node.SetMapBroker(mapBroker)

	ctx := context.Background()
	_, err = mapBroker.Publish(ctx, "ch", "k1", MapPublishOptions{Data: []byte(`"v"`)})
	require.NoError(t, err)

	err = node.MapClear(ctx, "ch", MapClearOptions{})
	require.NoError(t, err)

	// Verify state is empty after clear.
	stats, err := node.MapStats(ctx, "ch")
	require.NoError(t, err)
	require.Equal(t, 0, stats.NumKeys)
}

func TestNode_MapPublishEmptyKey(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.config.Map.GetMapChannelOptions = func(channel string) MapChannelOptions {
		return MapChannelOptions{
			Mode:   MapModeRecoverable,
			KeyTTL: 60 * time.Second,
		}
	}

	mapBroker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	closeReplaced(node.mapBroker)
	node.SetMapBroker(mapBroker)

	_, err = node.MapPublish(context.Background(), "ch", "", MapPublishOptions{Data: []byte(`"v"`)})
	require.ErrorIs(t, err, ErrorBadRequest)
}

func TestNode_MapPublish(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.config.Map.GetMapChannelOptions = func(channel string) MapChannelOptions {
		return MapChannelOptions{
			Mode:   MapModeRecoverable,
			KeyTTL: 60 * time.Second,
		}
	}

	ctx := context.Background()
	result, err := node.MapPublish(ctx, "ch", "k1", MapPublishOptions{Data: []byte(`"val"`)})
	require.NoError(t, err)
	require.True(t, result.Position.Offset > 0)
}

func TestNode_MapRemove(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	node.config.Map.GetMapChannelOptions = func(channel string) MapChannelOptions {
		return MapChannelOptions{
			Mode:   MapModeRecoverable,
			KeyTTL: 60 * time.Second,
		}
	}

	ctx := context.Background()
	_, err := node.MapPublish(ctx, "ch", "k1", MapPublishOptions{Data: []byte(`"val"`)})
	require.NoError(t, err)

	_, err = node.MapRemove(ctx, "ch", "k1", MapRemoveOptions{})
	require.NoError(t, err)

	stats, err := node.MapStats(ctx, "ch")
	require.NoError(t, err)
	require.Equal(t, 0, stats.NumKeys)
}

func TestHub_Connections(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	conns := node.Hub().Connections()
	require.Empty(t, conns)
}

// TestNodeMapAPIWithoutBroker validates that map APIs report ErrorNotAvailable
// when no map broker is configured for the channel.
func TestNodeMapAPIWithoutBroker(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	// Force the per-channel resolver to report no broker so we test the missing-broker
	// path in the public Node API (default node always installs a MemoryMapBroker).
	node.config.Map.GetMapBroker = func(string) (MapBroker, bool) { return nil, true }
	closeReplaced(node.mapBroker)
	node.mapBroker = nil

	ctx := context.Background()

	_, err := node.MapPublish(ctx, "ch", "k", MapPublishOptions{Data: []byte(`{}`)})
	require.Equal(t, ErrorNotAvailable, err)

	_, err = node.MapRemove(ctx, "ch", "k", MapRemoveOptions{})
	require.Equal(t, ErrorNotAvailable, err)

	_, err = node.MapStateRead(ctx, "ch", MapReadStateOptions{Limit: 1})
	require.Equal(t, ErrorNotAvailable, err)

	_, err = node.MapStreamRead(ctx, "ch", MapReadStreamOptions{Filter: StreamFilter{Limit: 1}})
	require.Equal(t, ErrorNotAvailable, err)

	_, err = node.MapStats(ctx, "ch")
	require.Equal(t, ErrorNotAvailable, err)
}

// TestNodeMapPublishRemoveKeyRequired validates the key validation in the public Map APIs.
// An empty key is a programming error and should be rejected before reaching the broker.
func TestNodeMapPublishRemoveKeyRequired(t *testing.T) {
	t.Parallel()
	node, _ := newTestNodeWithMapBroker(t)
	ctx := context.Background()

	_, err := node.MapPublish(ctx, "ch", "", MapPublishOptions{Data: []byte(`{}`)})
	require.ErrorIs(t, err, ErrorBadRequest)

	_, err = node.MapRemove(ctx, "ch", "", MapRemoveOptions{})
	require.ErrorIs(t, err, ErrorBadRequest)
}

// TestNodeMapStateReadWithSingleFlight covers the UseSingleFlight branch.
func TestNodeMapStateReadWithSingleFlight(t *testing.T) {
	t.Parallel()
	node, broker := newTestNodeWithMapBroker(t)
	node.config.UseSingleFlight = true

	ctx := context.Background()
	channel := "single-flight-state"
	_, err := broker.Publish(ctx, channel, "k1", MapPublishOptions{Data: []byte(`{}`)})
	require.NoError(t, err)

	state, err := node.MapStateRead(ctx, channel, MapReadStateOptions{Limit: 10})
	require.NoError(t, err)
	require.Len(t, state.Publications, 1)

	state, err = node.MapStateRead(ctx, channel, MapReadStateOptions{
		Limit:    10,
		Cursor:   "",
		Asc:      true,
		Revision: &StreamPosition{Offset: 0, Epoch: state.Position.Epoch},
	})
	require.NoError(t, err)
	require.Len(t, state.Publications, 1)
}

// TestNodeMapStreamReadWithSingleFlight covers the UseSingleFlight branch for stream reads.
func TestNodeMapStreamReadWithSingleFlight(t *testing.T) {
	t.Parallel()
	node, broker := newTestNodeWithMapBroker(t)
	setTestMapChannelOptionsConverging(node)
	node.config.UseSingleFlight = true

	ctx := context.Background()
	channel := "single-flight-stream"
	_, err := broker.Publish(ctx, channel, "k1", MapPublishOptions{Data: []byte(`{}`)})
	require.NoError(t, err)

	res, err := node.MapStreamRead(ctx, channel, MapReadStreamOptions{Filter: StreamFilter{Limit: 10}})
	require.NoError(t, err)
	require.NotEmpty(t, res.Publications)
}

// TestNodeMapStatsWithSingleFlight covers the UseSingleFlight branch for stats.
func TestNodeMapStatsWithSingleFlight(t *testing.T) {
	t.Parallel()
	node, broker := newTestNodeWithMapBroker(t)
	node.config.UseSingleFlight = true

	ctx := context.Background()
	channel := "single-flight-stats"
	_, err := broker.Publish(ctx, channel, "k1", MapPublishOptions{Data: []byte(`{}`)})
	require.NoError(t, err)

	stats, err := node.MapStats(ctx, channel)
	require.NoError(t, err)
	_ = stats
}

// TestNode_HandleSurveyResponse_Coverage targets the entirely-uncovered
// handleSurveyResponse: unknown ID is silently ignored; matching ID delivers
// the result; full channel drops without blocking.
func TestNode_HandleSurveyResponse_Coverage(t *testing.T) {
	t.Parallel()
	n := defaultTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()

	// Unknown survey ID → silent no-op.
	require.NoError(t, n.handleSurveyResponse("other-uid", &controlpb.SurveyResponse{
		Id: 999, Code: 1, Data: []byte("x"),
	}))

	// Register a channel and deliver a response.
	ch := make(chan survey, 1)
	n.surveyMu.Lock()
	n.surveyID++
	id := n.surveyID
	n.surveyRegistry[id] = ch
	n.surveyMu.Unlock()

	require.NoError(t, n.handleSurveyResponse("from-uid", &controlpb.SurveyResponse{
		Id: id, Code: 7, Data: []byte("hello"),
	}))
	select {
	case s := <-ch:
		require.Equal(t, "from-uid", s.UID)
		require.Equal(t, uint32(7), s.Result.Code)
		require.Equal(t, []byte("hello"), s.Result.Data)
	case <-time.After(time.Second):
		t.Fatal("response not delivered")
	}

	// Channel full → silently drops (channel has cap=1, fill it first).
	ch <- survey{} // pre-fill
	require.NoError(t, n.handleSurveyResponse("from-uid", &controlpb.SurveyResponse{
		Id: id, Code: 99, Data: nil,
	}))

	// Cleanup.
	n.surveyMu.Lock()
	delete(n.surveyRegistry, id)
	n.surveyMu.Unlock()
}

// TestNode_HandleSurveyRequest_CustomHandler covers the non-emulation path
// of handleSurveyRequest where surveyHandler runs and a SurveyResponse is
// published back via publishControl.
func TestNode_HandleSurveyRequest_CustomHandler(t *testing.T) {
	t.Parallel()
	n := defaultTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()

	called := make(chan SurveyEvent, 1)
	n.OnSurvey(func(e SurveyEvent, cb SurveyCallback) {
		called <- e
		cb(SurveyReply{Code: 42, Data: []byte("ok")})
	})

	req := &controlpb.SurveyRequest{Id: 1, Op: "custom-op", Data: []byte("payload")}
	require.NoError(t, n.handleSurveyRequest("peer", req))

	select {
	case e := <-called:
		require.Equal(t, "custom-op", e.Op)
		require.Equal(t, []byte("payload"), e.Data)
	case <-time.After(time.Second):
		t.Fatal("survey handler not invoked")
	}
}

// TestNode_SetBroker_PreservesController verifies that SetBroker does NOT
// overwrite an explicitly-set controller, even if the new broker also
// implements the Controller interface.
func TestNode_SetBroker_PreservesController(t *testing.T) {
	t.Parallel()
	n, err := New(Config{})
	require.NoError(t, err)

	c := NewTestController()
	n.SetController(c)

	// MemoryBroker doesn't implement Controller, but the type-assertion branch
	// is where this matters; the previous controller must remain set.
	b, err := NewMemoryBroker(n, MemoryBrokerConfig{})
	require.NoError(t, err)
	n.SetBroker(b)

	require.Same(t, c, n.controller, "explicitly-set controller must survive SetBroker")
}

// TestNode_HandleControl_OwnUID covers the early-return branch in handleControl
// when cmd.Uid matches the receiving node's own UID.
func TestNode_HandleControl_OwnUID(t *testing.T) {
	t.Parallel()
	n := defaultTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()

	enc := controlproto.NewProtobufEncoder()
	data, err := enc.EncodeCommand(&controlpb.Command{
		Uid:  n.uid, // ← same as node UID; should be ignored.
		Node: &controlpb.Node{Name: "should-be-ignored"},
	})
	require.NoError(t, err)
	require.NoError(t, n.handleControl(data))
}

// TestNode_HandleControl_SurveyResponse covers handleControl's
// SurveyResponse routing branch.
func TestNode_HandleControl_SurveyResponse(t *testing.T) {
	t.Parallel()
	n := defaultTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()

	enc := controlproto.NewProtobufEncoder()
	data, err := enc.EncodeCommand(&controlpb.Command{
		Uid:            "peer",
		SurveyResponse: &controlpb.SurveyResponse{Id: 9999, Code: 1},
	})
	require.NoError(t, err)
	require.NoError(t, n.handleControl(data))
}

// TestNode_HandleControl_SurveyRequest covers handleControl's
// SurveyRequest routing branch.
func TestNode_HandleControl_SurveyRequest(t *testing.T) {
	t.Parallel()
	n := defaultTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()

	called := make(chan struct{})
	n.OnSurvey(func(e SurveyEvent, cb SurveyCallback) {
		close(called)
		cb(SurveyReply{})
	})

	enc := controlproto.NewProtobufEncoder()
	data, err := enc.EncodeCommand(&controlpb.Command{
		Uid:           "peer",
		SurveyRequest: &controlpb.SurveyRequest{Id: 1, Op: "custom-op"},
	})
	require.NoError(t, err)
	require.NoError(t, n.handleControl(data))

	select {
	case <-called:
	case <-time.After(time.Second):
		t.Fatal("survey handler not called")
	}
}

// TestNode_HandleControl_Notification covers handleControl's Notification
// routing branch.
func TestNode_HandleControl_Notification(t *testing.T) {
	t.Parallel()
	n := defaultTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()

	got := make(chan NotificationEvent, 1)
	n.OnNotification(func(e NotificationEvent) {
		got <- e
	})

	enc := controlproto.NewProtobufEncoder()
	data, err := enc.EncodeCommand(&controlpb.Command{
		Uid:          "peer",
		Notification: &controlpb.Notification{Op: "ping", Data: []byte("d")},
	})
	require.NoError(t, err)
	require.NoError(t, n.handleControl(data))

	select {
	case e := <-got:
		require.Equal(t, "ping", e.Op)
		require.Equal(t, []byte("d"), e.Data)
		require.Equal(t, "peer", e.FromNodeID)
	case <-time.After(time.Second):
		t.Fatal("notification handler not called")
	}
}

// TestNode_SharedPollNotify_NilManager covers the early-return branch in
// SharedPollNotify when shared poll manager isn't configured.
func TestNode_SharedPollNotify_NilManager(t *testing.T) {
	t.Parallel()
	n := defaultTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()
	require.Nil(t, n.sharedPollManager)
	// Should be a silent no-op.
	n.SharedPollNotify([]SharedPollNotificationItem{{Channel: "ch", Key: "k"}})
}

// TestNode_SharedPollPublish_NoManager covers the error-return branch when
// shared poll manager isn't configured.
func TestNode_SharedPollPublish_NoManager(t *testing.T) {
	t.Parallel()
	n := defaultTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()
	err := n.SharedPollPublish(context.Background(), "ch", "k", 1, "ep", []byte(`{}`))
	require.Error(t, err)
}

// TestNode_MapStreamPosition_NoBroker covers the nil-broker error return.
func TestNode_MapStreamPosition_NoBroker(t *testing.T) {
	t.Parallel()
	n, err := New(Config{
		Map: MapConfig{
			GetMapBroker: func(channel string) (MapBroker, bool) {
				return nil, true // returns nil broker for our channel
			},
		},
	})
	require.NoError(t, err)
	require.NoError(t, n.Run())
	defer func() { _ = n.Shutdown(context.Background()) }()

	_, err = n.mapStreamPosition(context.Background(), "no-broker-channel")
	require.ErrorIs(t, err, ErrorNotAvailable)
}

// TestNode_MapClear_NoBroker covers the nil-broker error return.
func TestNode_MapClear_NoBroker(t *testing.T) {
	t.Parallel()
	n, err := New(Config{
		Map: MapConfig{
			GetMapBroker: func(channel string) (MapBroker, bool) {
				return nil, true
			},
		},
	})
	require.NoError(t, err)
	require.NoError(t, n.Run())
	defer func() { _ = n.Shutdown(context.Background()) }()

	err = n.MapClear(context.Background(), "no-broker", MapClearOptions{})
	require.ErrorIs(t, err, ErrorNotAvailable)
}

// TestNode_MapPublish_EmptyKey covers the empty-key validation branch.
func TestNode_MapPublish_EmptyKey(t *testing.T) {
	t.Parallel()
	n := defaultTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()

	_, err := n.MapPublish(context.Background(), "ch", "", MapPublishOptions{Data: []byte("{}")})
	require.ErrorIs(t, err, ErrorBadRequest)
}

// TestNode_MapRemove_EmptyKey covers the empty-key validation branch.
func TestNode_MapRemove_EmptyKey(t *testing.T) {
	t.Parallel()
	n := defaultTestNode()
	defer func() { _ = n.Shutdown(context.Background()) }()

	_, err := n.MapRemove(context.Background(), "ch", "", MapRemoveOptions{})
	require.ErrorIs(t, err, ErrorBadRequest)
}

// TestNode_HandlePublication_RoutesToSharedPollManager covers the route in
// HandlePublication that detects a shared-poll key-channel and forwards to
// SharedPollManager.handlePublishedData.
func TestNode_HandlePublication_RoutesToSharedPollManager(t *testing.T) {
	t.Parallel()
	n := newTestNodeWithSharedPoll(t)
	setupSharedPollHandlers(n)
	client := newTestClientV2(t, n, "u-route")
	connectClientV2(t, client)
	subscribeSharedPollClient(t, client, "test:channel")
	trackSharedPollClient(t, client, "test:channel", []*protocol.KeyedItem{{Key: "k1", Version: 0}})

	// Wire-channel decodes back to the base channel, so handlePublishedData runs.
	keyCh := sharedPollKeyChannel("test:channel", "k1")
	require.NoError(t, n.HandlePublication(keyCh, &Publication{
		Key:     "k1",
		Data:    []byte(`{"v":1}`),
		Version: 1,
	}, StreamPosition{}, false, nil))
}

// AllUsers (the dispatch modifier introduced for ops where the operator wants
// to act across the whole hub instead of one user bucket) has three behaviors
// the tests below pin:
//
//   1. With userID == "" and AllUsers(true), the op walks every connection
//      on every hub shard. Filters (labelFilter, clientID, sessionID) still
//      apply as narrowers within that walk.
//   2. With userID == "" and AllUsers(false) (or option omitted) the op
//      remains scoped to the anonymous-user bucket — backward-compatible
//      with pre-AllUsers semantics.
//   3. With userID != "", AllUsers is a no-op — the per-user path is always
//      taken so an operator can't accidentally fleet-disconnect when they
//      meant to target a specific user.

func waitDisconnects(t *testing.T, expected int32, counter *int32, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if atomic.LoadInt32(counter) == expected {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.Equal(t, expected, atomic.LoadInt32(counter), "disconnect callbacks didn't fire on time")
}

func TestNode_Disconnect_AllUsers_FleetWide(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	var got int32
	var mu sync.Mutex
	disconnectedUsers := map[string]bool{}
	n.OnConnect(func(c *Client) {
		c.OnDisconnect(func(DisconnectEvent) {
			mu.Lock()
			disconnectedUsers[c.UserID()] = true
			mu.Unlock()
			atomic.AddInt32(&got, 1)
		})
	})

	// One anonymous and two authenticated.
	newTestConnectedClientV2(t, n, "")
	newTestConnectedClientV2(t, n, "alice")
	newTestConnectedClientV2(t, n, "bob")

	err := n.Disconnect("",
		WithCustomDisconnect(DisconnectForceNoReconnect),
		WithDisconnectAllUsers(true),
	)
	require.NoError(t, err)

	waitDisconnects(t, 3, &got, 2*time.Second)
	mu.Lock()
	require.True(t, disconnectedUsers[""], "anonymous client should be disconnected")
	require.True(t, disconnectedUsers["alice"], "alice should be disconnected")
	require.True(t, disconnectedUsers["bob"], "bob should be disconnected")
	mu.Unlock()
}

func TestNode_Disconnect_AllUsersFalse_KeepsAnonymousOnlySemantics(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	var got int32
	var mu sync.Mutex
	disconnectedUsers := map[string]bool{}
	n.OnConnect(func(c *Client) {
		c.OnDisconnect(func(DisconnectEvent) {
			mu.Lock()
			disconnectedUsers[c.UserID()] = true
			mu.Unlock()
			atomic.AddInt32(&got, 1)
		})
	})

	newTestConnectedClientV2(t, n, "")
	newTestConnectedClientV2(t, n, "alice")

	// Empty userID without AllUsers must keep targeting only anonymous.
	err := n.Disconnect("", WithCustomDisconnect(DisconnectForceNoReconnect))
	require.NoError(t, err)

	waitDisconnects(t, 1, &got, 2*time.Second)
	mu.Lock()
	require.True(t, disconnectedUsers[""], "anonymous should be disconnected")
	require.False(t, disconnectedUsers["alice"], "alice should NOT be disconnected")
	mu.Unlock()
	require.True(t, len(n.hub.UserConnections("alice")) > 0, "alice's connection should still be present")
}

func TestNode_Disconnect_AllUsers_NoOpWhenUserIDSet(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	var got int32
	var mu sync.Mutex
	disconnectedUsers := map[string]bool{}
	n.OnConnect(func(c *Client) {
		c.OnDisconnect(func(DisconnectEvent) {
			mu.Lock()
			disconnectedUsers[c.UserID()] = true
			mu.Unlock()
			atomic.AddInt32(&got, 1)
		})
	})

	newTestConnectedClientV2(t, n, "alice")
	newTestConnectedClientV2(t, n, "bob")
	newTestConnectedClientV2(t, n, "")

	// userID is set, AllUsers must be ignored — only alice goes.
	err := n.Disconnect("alice",
		WithCustomDisconnect(DisconnectForceNoReconnect),
		WithDisconnectAllUsers(true),
	)
	require.NoError(t, err)

	waitDisconnects(t, 1, &got, 2*time.Second)
	mu.Lock()
	require.True(t, disconnectedUsers["alice"])
	require.False(t, disconnectedUsers["bob"])
	require.False(t, disconnectedUsers[""])
	mu.Unlock()
}

func TestNode_Refresh_AllUsers_FleetWide(t *testing.T) {
	// Smoke test that Refresh routes through the fleet path without error
	// when AllUsers is set with empty userID. Refresh has no per-event
	// callback we can hook to count invocations, so we just assert the call
	// returns without error and existing connections remain (refresh is
	// non-destructive).
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	newTestConnectedClientV2(t, n, "alice")
	newTestConnectedClientV2(t, n, "bob")

	err := n.Refresh("", WithRefreshAllUsers(true))
	require.NoError(t, err)
	require.True(t, len(n.hub.UserConnections("alice")) > 0)
	require.True(t, len(n.hub.UserConnections("bob")) > 0)
}

func TestNode_Subscribe_AllUsers_FleetWide(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	cAnon := newTestConnectedClientV2(t, n, "")
	cAlice := newTestConnectedClientV2(t, n, "alice")
	cBob := newTestConnectedClientV2(t, n, "bob")

	err := n.Subscribe("", "fleet-channel", WithSubscribeAllUsers(true))
	require.NoError(t, err)

	// Every connection across every user bucket is subscribed.
	require.Contains(t, cAnon.channels, "fleet-channel")
	require.Contains(t, cAlice.channels, "fleet-channel")
	require.Contains(t, cBob.channels, "fleet-channel")
	require.Equal(t, 3, n.hub.NumSubscribers("fleet-channel"))
}

func TestNode_Subscribe_AllUsersFalse_KeepsAnonymousOnlySemantics(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	cAnon := newTestConnectedClientV2(t, n, "")
	cAlice := newTestConnectedClientV2(t, n, "alice")

	// Empty userID without AllUsers must keep targeting only anonymous.
	err := n.Subscribe("", "anon-only")
	require.NoError(t, err)

	require.Contains(t, cAnon.channels, "anon-only")
	require.NotContains(t, cAlice.channels, "anon-only")
	require.Equal(t, 1, n.hub.NumSubscribers("anon-only"))
}

func TestNode_Subscribe_AllUsers_LabelFilter(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	cAlice := newTestConnectedClientV2(t, n, "alice")
	cBob := newTestConnectedClientV2(t, n, "bob")
	cAlice.labels = map[string]string{"region": "us-east"}
	cBob.labels = map[string]string{"region": "eu-west"}

	err := n.Subscribe("", "us-only",
		WithSubscribeAllUsers(true),
		WithSubscribeLabelFilter(labelFilterEQ("region", "us-east")),
	)
	require.NoError(t, err)

	// Only the us-east connection is subscribed, across user buckets.
	require.Contains(t, cAlice.channels, "us-only")
	require.NotContains(t, cBob.channels, "us-only")
	require.Equal(t, 1, n.hub.NumSubscribers("us-only"))
}

func TestNode_Unsubscribe_AllUsers_FleetWide(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	cAnon := newTestConnectedClientV2(t, n, "")
	cAlice := newTestConnectedClientV2(t, n, "alice")
	cBob := newTestConnectedClientV2(t, n, "bob")

	require.NoError(t, n.Subscribe("", "ch", WithSubscribeAllUsers(true)))
	require.Equal(t, 3, n.hub.NumSubscribers("ch"))

	err := n.Unsubscribe("", "ch", WithUnsubscribeAllUsers(true))
	require.NoError(t, err)

	require.NotContains(t, cAnon.channels, "ch")
	require.NotContains(t, cAlice.channels, "ch")
	require.NotContains(t, cBob.channels, "ch")
	require.Zero(t, n.hub.NumSubscribers("ch"))
}

func TestNode_Unsubscribe_AllUsers_LabelFilter(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	cAlice := newTestConnectedClientV2(t, n, "alice")
	cBob := newTestConnectedClientV2(t, n, "bob")
	cAlice.labels = map[string]string{"region": "us-east"}
	cBob.labels = map[string]string{"region": "eu-west"}

	require.NoError(t, n.Subscribe("", "ch", WithSubscribeAllUsers(true)))
	require.Equal(t, 2, n.hub.NumSubscribers("ch"))

	err := n.Unsubscribe("", "ch",
		WithUnsubscribeAllUsers(true),
		WithUnsubscribeLabelFilter(labelFilterEQ("region", "us-east")),
	)
	require.NoError(t, err)

	// Only the us-east connection is unsubscribed.
	require.NotContains(t, cAlice.channels, "ch")
	require.Contains(t, cBob.channels, "ch")
	require.Equal(t, 1, n.hub.NumSubscribers("ch"))
}

// TestNode_AllUsers_ClientIDNarrower exercises the clientID/sessionID narrowers
// and the disconnect whitelist branch inside the fleet-wide walk.
func TestNode_AllUsers_ClientIDNarrower(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	cAlice := newTestConnectedClientV2(t, n, "alice")
	cBob := newTestConnectedClientV2(t, n, "bob")

	// Subscribe fleet-wide but narrow to a single clientID — only cAlice matches.
	err := n.Subscribe("", "narrow-ch",
		WithSubscribeAllUsers(true),
		WithSubscribeClient(cAlice.ID()),
	)
	require.NoError(t, err)
	require.Contains(t, cAlice.channels, "narrow-ch")
	require.NotContains(t, cBob.channels, "narrow-ch")

	// Disconnect fleet-wide but whitelist cAlice — only cBob goes.
	err = n.Disconnect("",
		WithCustomDisconnect(DisconnectForceNoReconnect),
		WithDisconnectAllUsers(true),
		WithDisconnectClientWhitelist([]string{cAlice.ID()}),
	)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return len(n.hub.UserConnections("bob")) == 0 && len(n.hub.UserConnections("alice")) > 0
	}, time.Second, 10*time.Millisecond)
}

// TestNode_AllUsers_ControlMessages drives the fleet-wide dispatch through the
// control-message receive path (handleControl), which is what a remote node
// invokes. Each command carries User == "" and AllUsers == true.
func TestNode_AllUsers_ControlMessages(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	cAlice := newTestConnectedClientV2(t, n, "alice")
	cBob := newTestConnectedClientV2(t, n, "bob")

	// Subscribe across users via control message.
	subCmd := &controlpb.Command{
		Uid:       "remote-node",
		Subscribe: &controlpb.Subscribe{Channel: "ctl-ch", AllUsers: true},
	}
	require.NoError(t, n.handleControl(mustMarshalControlCommand(t, subCmd)))
	require.Contains(t, cAlice.channels, "ctl-ch")
	require.Contains(t, cBob.channels, "ctl-ch")

	// Refresh across users via control message (non-destructive smoke).
	refreshCmd := &controlpb.Command{
		Uid:     "remote-node",
		Refresh: &controlpb.Refresh{AllUsers: true},
	}
	require.NoError(t, n.handleControl(mustMarshalControlCommand(t, refreshCmd)))

	// Unsubscribe across users via control message.
	unsubCmd := &controlpb.Command{
		Uid:         "remote-node",
		Unsubscribe: &controlpb.Unsubscribe{Channel: "ctl-ch", AllUsers: true},
	}
	require.NoError(t, n.handleControl(mustMarshalControlCommand(t, unsubCmd)))
	require.NotContains(t, cAlice.channels, "ctl-ch")
	require.NotContains(t, cBob.channels, "ctl-ch")

	// Disconnect across users via control message.
	discCmd := &controlpb.Command{
		Uid: "remote-node",
		Disconnect: &controlpb.Disconnect{
			Code:     DisconnectForceNoReconnect.Code,
			Reason:   DisconnectForceNoReconnect.Reason,
			AllUsers: true,
		},
	}
	require.NoError(t, n.handleControl(mustMarshalControlCommand(t, discCmd)))
	require.Eventually(t, func() bool {
		return len(n.hub.UserConnections("alice")) == 0 && len(n.hub.UserConnections("bob")) == 0
	}, time.Second, 10*time.Millisecond)
}

type unsubscribeRecordingBroker struct {
	*TestBroker
	mu           sync.Mutex
	unsubscribed []string
}

func (b *unsubscribeRecordingBroker) Unsubscribe(chs ...string) error {
	b.mu.Lock()
	b.unsubscribed = append(b.unsubscribed, chs...)
	b.mu.Unlock()
	return b.TestBroker.Unsubscribe(chs...)
}

func (b *unsubscribeRecordingBroker) wasUnsubscribed(ch string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Contains(b.unsubscribed, ch)
}

// A subscription whose broker subscribe fails is rolled back, and the channel,
// left without local subscribers, is unsubscribed from the broker: a PUB/SUB
// reconnect meanwhile may have subscribed it from the Hub's channels.
func TestNodeAddSubscriptionRollbackUnsubscribesBroker(t *testing.T) {
	t.Parallel()
	broker := &unsubscribeRecordingBroker{TestBroker: NewTestBroker()}
	broker.errorOnSubscribe = true
	node, err := New(Config{LogLevel: LogLevelError, LogHandler: func(LogEntry) {}})
	require.NoError(t, err)
	node.SetBroker(broker)
	require.NoError(t, node.Run())
	defer func() { _ = node.Shutdown(context.Background()) }()
	client := newTestClient(t, node, "u")

	_, err = node.addSubscription("ch", subInfo{client: client, subGen: 1})
	require.Error(t, err)
	require.Equal(t, 0, node.Hub().NumSubscribers("ch"))
	require.Eventually(t, func() bool { return broker.wasUnsubscribed("ch") }, 5*time.Second, 20*time.Millisecond)
}

// A node waits for other nodes before its first lineage call for
// lineagePeersWait since it can hear from them (Run), not since it was
// created; a call before Run neither waits nor ends the wait.
func TestNode_LineagePeersWaitFromRun(t *testing.T) {
	node, err := New(Config{})
	require.NoError(t, err)
	addCleanup(t, func() { _ = node.Shutdown(context.Background()) })

	start := time.Now()
	node.awaitLineagePeers(context.Background())
	require.Less(t, time.Since(start), lineagePeersWait/2, "no wait before Run")
	select {
	case <-node.lineagePeers:
		t.Fatal("a call before Run ended the wait")
	default:
	}

	time.Sleep(lineagePeersWait + 100*time.Millisecond) // a slow start
	require.NoError(t, node.Run())
	start = time.Now()
	node.awaitLineagePeers(context.Background())
	require.GreaterOrEqual(t, time.Since(start), lineagePeersWait/2, "waits after Run")
	select {
	case <-node.lineagePeers:
	default:
		t.Fatal("the wait ended")
	}
}

func TestNodePresenceOptions(t *testing.T) {
	for _, singleFlight := range []bool{false, true} {
		node := defaultTestNodeT(t)
		node.config.UseSingleFlight = singleFlight
		for i := 0; i < 5; i++ {
			id := "c" + strconv.Itoa(i)
			_, err := node.presenceManager.AddPresence(context.Background(), "ch", &ClientInfo{ClientID: id}, AddPresenceOptions{})
			require.NoError(t, err)
		}
		res, err := node.Presence("ch", PresenceOptions{})
		require.NoError(t, err)
		require.Len(t, presenceByClient(res), 5)
		require.Empty(t, res.Cursor)

		res, err = node.Presence("ch", PresenceOptions{Limit: 3})
		require.NoError(t, err)
		require.Len(t, presenceByClient(res), 3)
		require.Equal(t, "u:c2", res.Cursor)
		res, err = node.Presence("ch", PresenceOptions{Limit: 3, Cursor: res.Cursor})
		require.NoError(t, err)
		require.Len(t, presenceByClient(res), 2)
		require.Empty(t, res.Cursor)

		// A cursor without a limit: everything.
		res, err = node.Presence("ch", PresenceOptions{Cursor: "c2"})
		require.NoError(t, err)
		require.Len(t, presenceByClient(res), 5)
	}
}

func TestPresencePageKey(t *testing.T) {
	require.NotEqual(t,
		presencePageKey("a1", PresenceOptions{Limit: 2, Cursor: "x"}),
		presencePageKey("a", PresenceOptions{Limit: 12, Cursor: "x"}))
	keys := map[string]struct{}{}
	for _, opts := range []PresenceOptions{
		{Limit: 2}, {Limit: 2, Ordered: true}, {Limit: 2, Ordered: true, Reverse: true},
		{Ordered: true}, {Ordered: true, Reverse: true},
	} {
		keys[presencePageKey("a", opts)] = struct{}{}
	}
	require.Len(t, keys, 5)
}

// heldPresenceManager answers Presence once released, with what the
// options asked for.
type heldPresenceManager struct {
	*MemoryPresenceManager
	started chan struct{}
	release chan struct{}
}

func (m *heldPresenceManager) Presence(ctx context.Context, ch string, opts PresenceOptions) (PresenceResult, error) {
	m.started <- struct{}{}
	<-m.release
	return m.MemoryPresenceManager.Presence(ctx, ch, opts)
}

// Ordered and unordered reads, and both directions, never share a
// singleflight flight, full reads included.
func TestNodePresenceOrderedSingleFlight(t *testing.T) {
	node := defaultTestNodeT(t)
	node.config.UseSingleFlight = true
	mem, err := NewMemoryPresenceManager(node, MemoryPresenceManagerConfig{OrderedPresence: func(string) bool { return true }})
	require.NoError(t, err)
	pm := &heldPresenceManager{MemoryPresenceManager: mem, started: make(chan struct{}, 3), release: make(chan struct{})}
	node.SetPresenceManager(pm)
	for i := 0; i < 3; i++ {
		id := "c" + strconv.Itoa(i)
		_, err := pm.AddPresence(context.Background(), "ch", &ClientInfo{ClientID: id}, AddPresenceOptions{})
		require.NoError(t, err)
	}
	results := make([]PresenceResult, 3)
	var wg sync.WaitGroup
	for i, opts := range []PresenceOptions{{}, {Ordered: true}, {Ordered: true, Reverse: true}} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := node.Presence("ch", opts)
			require.NoError(t, err)
			results[i] = res
		}()
		<-pm.started // in flight before the next read starts
	}
	close(pm.release)
	wg.Wait()
	require.Len(t, results[0].Items, 3)
	for _, e := range results[0].Items {
		require.Zero(t, e.JoinedAt, "the unordered read did not share an ordered flight")
	}
	require.Positive(t, results[1].Items[0].JoinedAt)
	require.Equal(t, []string{"c0", "c1", "c2"}, presenceEntryIDs(results[1].Items))
	require.Equal(t, []string{"c2", "c1", "c0"}, presenceEntryIDs(results[2].Items))
}

func presenceEntryIDs(entries []PresenceItem) []string {
	ids := make([]string, len(entries))
	for i, e := range entries {
		ids[i] = e.Info.ClientID
	}
	return ids
}

// testAddPresence adds presence without join, as AddPresence did before it
// took options.
func testAddPresence(pm PresenceManager, ch string, info *ClientInfo) error {
	_, err := pm.AddPresence(context.Background(), ch, info, AddPresenceOptions{})
	return err
}

// testRemovePresence removes presence without leave.
func testRemovePresence(pm PresenceManager, ch string, clientID string, userID string) error {
	_, err := pm.RemovePresence(context.Background(), ch, &ClientInfo{ClientID: clientID, UserID: userID}, RemovePresenceOptions{})
	return err
}

// noPresenceEvents gives a test PresenceManager the event methods it does not
// care about.
type noPresenceEvents struct{}

func (noPresenceEvents) RegisterEventHandler(PresenceEventHandler) error { return nil }
func (noPresenceEvents) Subscribe(...string) error                       { return nil }
func (noPresenceEvents) Unsubscribe(...string) error                     { return nil }

// presenceAll reads all presence of ch in one call.
func presenceAll(pm PresenceManager, ch string) (map[string]*ClientInfo, error) {
	res, err := pm.Presence(context.Background(), ch, PresenceOptions{})
	return presenceByClient(res), err
}

// presenceByClient maps the entries of a presence result by client ID.
func presenceByClient(res PresenceResult) map[string]*ClientInfo {
	m := make(map[string]*ClientInfo, len(res.Items))
	for _, e := range res.Items {
		m[e.Info.ClientID] = e.Info
	}
	return m
}

func TestHubJoinLeaveSubsTransitions(t *testing.T) {
	t.Parallel()
	node, err := New(Config{})
	require.NoError(t, err)
	addCleanup(t, func() { _ = node.Shutdown(context.Background()) })
	h := node.hub
	c1 := newTestClientV2(t, node, "u1")
	c2 := newTestClientV2(t, node, "u2")

	// A subscriber without join/leave pushes is no receiver.
	res, err := h.addSubscriber("ch", subInfo{client: c1, subGen: 1})
	require.NoError(t, err)
	require.True(t, res.first)
	require.False(t, res.firstJoinLeave)
	require.Equal(t, 0, h.numJoinLeaveSubs("ch"))

	res, err = h.addSubscriber("ch", subInfo{client: c2, subGen: 1, pushJoinLeave: true})
	require.NoError(t, err)
	require.False(t, res.first)
	require.True(t, res.firstJoinLeave)

	// A resubscribe of c1 with join/leave pushes is the second receiver.
	res, err = h.addSubscriber("ch", subInfo{client: c1, subGen: 2, pushJoinLeave: true})
	require.NoError(t, err)
	require.False(t, res.firstJoinLeave)
	require.False(t, res.lastJoinLeave)
	require.Equal(t, 2, h.numJoinLeaveSubs("ch"))

	// A resubscribe overwriting a receiver with the same flag changes nothing.
	res, err = h.addSubscriber("ch", subInfo{client: c1, subGen: 3, pushJoinLeave: true})
	require.NoError(t, err)
	require.False(t, res.firstJoinLeave)
	require.Equal(t, 2, h.numJoinLeaveSubs("ch"))

	// A stale generation's removal changes nothing.
	rres := h.removeSubscriber("ch", c1, 2)
	require.False(t, rres.removed)
	require.False(t, rres.lastJoinLeave)
	require.Equal(t, 2, h.numJoinLeaveSubs("ch"))

	rres = h.removeSubscriber("ch", c2, 1)
	require.True(t, rres.removed)
	require.False(t, rres.lastJoinLeave)

	// A resubscribe without join/leave pushes replaces the last receiver.
	res, err = h.addSubscriber("ch", subInfo{client: c1, subGen: 4})
	require.NoError(t, err)
	require.False(t, res.firstJoinLeave)
	require.True(t, res.lastJoinLeave)
	require.Equal(t, 0, h.numJoinLeaveSubs("ch"))

	res, err = h.addSubscriber("ch", subInfo{client: c2, subGen: 2, pushJoinLeave: true})
	require.NoError(t, err)
	require.True(t, res.firstJoinLeave)
	rres = h.removeSubscriber("ch", c2, 2)
	require.True(t, rres.lastJoinLeave)
	require.False(t, rres.empty)
	rres = h.removeSubscriber("ch", c1, 4)
	require.False(t, rres.lastJoinLeave)
	require.True(t, rres.empty)
	require.Empty(t, h.subShards[index("ch", numHubShards)].joinLeaveSubs)
}

// subscribeRecordingPresence records the join/leave subscriptions the node
// asks for.
type subscribeRecordingPresence struct {
	*MemoryPresenceManager
	mu          sync.Mutex
	subs        map[string]int
	unsubs      map[string]int
	subscribed  map[string]bool
	failSubOnce bool
}

func newSubscribeRecordingPresence(t *testing.T, node *Node) *subscribeRecordingPresence {
	m, err := NewMemoryPresenceManager(node, MemoryPresenceManagerConfig{})
	require.NoError(t, err)
	return &subscribeRecordingPresence{MemoryPresenceManager: m, subs: map[string]int{}, unsubs: map[string]int{}, subscribed: map[string]bool{}}
}

func (p *subscribeRecordingPresence) Subscribe(channels ...string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failSubOnce {
		p.failSubOnce = false
		return errors.New("boom")
	}
	for _, ch := range channels {
		p.subs[ch]++
		p.subscribed[ch] = true
	}
	return nil
}

func (p *subscribeRecordingPresence) Unsubscribe(channels ...string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, ch := range channels {
		p.unsubs[ch]++
		delete(p.subscribed, ch)
	}
	return nil
}

func (p *subscribeRecordingPresence) counts(ch string) (int, int, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.subs[ch], p.unsubs[ch], p.subscribed[ch]
}

func newJoinLeaveTestNode(t *testing.T) (*Node, *subscribeRecordingPresence) {
	node, err := New(Config{LogLevel: LogLevelNone})
	require.NoError(t, err)
	pm := newSubscribeRecordingPresence(t, node)
	node.SetPresenceManager(pm)
	require.NoError(t, node.Run())
	addCleanup(t, func() { _ = node.Shutdown(context.Background()) })
	return node, pm
}

// The node subscribes to a channel's join/leave on its first local receiver
// and unsubscribes a second after its last one is gone, even if the channel
// keeps other subscribers.
func TestNodePresenceSubscribeOnReceivers(t *testing.T) {
	t.Parallel()
	node, pm := newJoinLeaveTestNode(t)

	sender := newTestConnectedClientV2(t, node, "sender")
	require.NoError(t, sender.Subscribe("ch", WithEmitJoinLeave(true), WithEmitPresence(true)))
	subs, _, _ := pm.counts("ch")
	require.Equal(t, 0, subs, "a sender is no receiver")

	r1 := newTestConnectedClientV2(t, node, "r1")
	require.NoError(t, r1.Subscribe("ch", WithPushJoinLeave(true)))
	r2 := newTestConnectedClientV2(t, node, "r2")
	require.NoError(t, r2.Subscribe("ch", WithPushJoinLeave(true)))
	subs, unsubs, subscribed := pm.counts("ch")
	require.Equal(t, 1, subs)
	require.Equal(t, 0, unsubs)
	require.True(t, subscribed)

	r1.Unsubscribe("ch")
	r2.Unsubscribe("ch")
	require.Eventually(t, func() bool {
		_, unsubs, subscribed := pm.counts("ch")
		return unsubs == 1 && !subscribed
	}, 3*time.Second, 10*time.Millisecond)
	require.Equal(t, 1, node.hub.NumSubscribers("ch"), "the sender stays subscribed")
}

// A receiver coming back within the unsubscribe delay keeps the subscription:
// the delayed unsubscribe rechecks the receivers under the channel's lock.
func TestNodePresenceUnsubscribeRecheck(t *testing.T) {
	t.Parallel()
	node, pm := newJoinLeaveTestNode(t)

	r1 := newTestConnectedClientV2(t, node, "r1")
	require.NoError(t, r1.Subscribe("ch", WithPushJoinLeave(true)))
	r1.Unsubscribe("ch")
	require.NoError(t, r1.Subscribe("ch", WithPushJoinLeave(true)))

	// The delayed unsubscribe runs a second after the unsubscribe.
	require.Never(t, func() bool {
		_, unsubs, _ := pm.counts("ch")
		return unsubs > 0
	}, 1500*time.Millisecond, 20*time.Millisecond)

	// The resubscribe was a new first receiver: subscribed again (a no-op
	// for a subscribed channel), and never unsubscribed.
	subs, unsubs, subscribed := pm.counts("ch")
	require.Equal(t, 2, subs)
	require.Equal(t, 0, unsubs)
	require.True(t, subscribed)
}

// A failed join/leave subscribe fails the client's subscribe and rolls it back.
func TestNodePresenceSubscribeError(t *testing.T) {
	t.Parallel()
	node, pm := newJoinLeaveTestNode(t)
	pm.mu.Lock()
	pm.failSubOnce = true
	pm.mu.Unlock()

	c := newTestConnectedClientV2(t, node, "r1")
	require.Error(t, c.Subscribe("ch", WithPushJoinLeave(true)))
	require.Equal(t, 0, node.hub.NumSubscribers("ch"))
	require.Equal(t, 0, node.hub.numJoinLeaveSubs("ch"))

	require.NoError(t, c.Subscribe("ch", WithPushJoinLeave(true)))
	subs, _, subscribed := pm.counts("ch")
	require.Equal(t, 1, subs)
	require.True(t, subscribed)
}

// joinLeaveRecorder collects join/leave pushes the node broadcasts, by
// observing them as a PresenceEventHandler in front of the node.
type joinLeaveRecorder struct {
	node *Node
	mu   sync.Mutex
	ev   []string
}

func (r *joinLeaveRecorder) HandleJoin(ch string, info *ClientInfo) error {
	r.mu.Lock()
	r.ev = append(r.ev, "join:"+info.ClientID)
	r.mu.Unlock()
	return r.node.HandleJoin(ch, info)
}

func (r *joinLeaveRecorder) HandleLeave(ch string, info *ClientInfo) error {
	r.mu.Lock()
	r.ev = append(r.ev, "leave:"+info.ClientID)
	r.mu.Unlock()
	return r.node.HandleLeave(ch, info)
}

func (r *joinLeaveRecorder) events() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.ev...)
}

// recordingPresenceManager registers a joinLeaveRecorder in front of the node.
type recordingPresenceManager struct {
	*MemoryPresenceManager
	rec *joinLeaveRecorder
}

func (p *recordingPresenceManager) RegisterEventHandler(h PresenceEventHandler) error {
	p.rec.node = h.(*Node)
	return p.MemoryPresenceManager.RegisterEventHandler(p.rec)
}

// With presence, a periodic presence update publishes no join, and a client
// whose entry vanished is added back with a join.
func TestClientPresenceTouchJoinDedup(t *testing.T) {
	t.Parallel()
	node, err := New(Config{LogLevel: LogLevelNone})
	require.NoError(t, err)
	m, err := NewMemoryPresenceManager(node, MemoryPresenceManagerConfig{})
	require.NoError(t, err)
	rec := &joinLeaveRecorder{}
	node.SetPresenceManager(&recordingPresenceManager{MemoryPresenceManager: m, rec: rec})
	require.NoError(t, node.Run())
	addCleanup(t, func() { _ = node.Shutdown(context.Background()) })

	c := newTestConnectedClientV2(t, node, "u1")
	require.NoError(t, c.Subscribe("ch", WithEmitJoinLeave(true), WithEmitPresence(true)))
	require.Equal(t, []string{"join:" + c.uid}, rec.events())

	c.mu.RLock()
	chCtx := c.channels["ch"]
	c.mu.RUnlock()
	require.NoError(t, c.updateChannelPresence("ch", chCtx))
	require.Equal(t, []string{"join:" + c.uid}, rec.events(), "a touch publishes nothing")

	// The entry vanished (as on eviction): the touch adds it back with a join.
	m.presenceHub.remove("ch", c.uid)
	require.NoError(t, c.updateChannelPresence("ch", chCtx))
	require.Equal(t, []string{"join:" + c.uid, "join:" + c.uid}, rec.events())

	c.Unsubscribe("ch")
	require.Equal(t, []string{"join:" + c.uid, "join:" + c.uid, "leave:" + c.uid}, rec.events())
	p, err := node.Presence("ch", PresenceOptions{})
	require.NoError(t, err)
	require.Empty(t, presenceByClient(p))
}

// Join/leave without presence publish on every subscribe and unsubscribe and
// store nothing; a subscription with join/leave gets its own join.
func TestClientJoinLeaveOnlyChannel(t *testing.T) {
	t.Parallel()
	node, err := New(Config{LogLevel: LogLevelNone})
	require.NoError(t, err)
	m, err := NewMemoryPresenceManager(node, MemoryPresenceManagerConfig{})
	require.NoError(t, err)
	rec := &joinLeaveRecorder{}
	node.SetPresenceManager(&recordingPresenceManager{MemoryPresenceManager: m, rec: rec})
	require.NoError(t, node.Run())
	addCleanup(t, func() { _ = node.Shutdown(context.Background()) })

	transport := newTestTransport(func() {})
	sink := make(chan []byte, 100)
	transport.setSink(sink)
	c := newTestConnectedClientWithTransport(t, context.Background(), node, transport, "u1")
	require.NoError(t, c.Subscribe("ch", WithEmitJoinLeave(true), WithPushJoinLeave(true)))
	require.Equal(t, []string{"join:" + c.uid}, rec.events())
	p, err := node.Presence("ch", PresenceOptions{})
	require.NoError(t, err)
	require.Empty(t, presenceByClient(p))

	// Its own join reached the subscribing client.
	require.Eventually(t, func() bool {
		for {
			select {
			case data := <-sink:
				if containsJoinPush(data) {
					return true
				}
			default:
				return false
			}
		}
	}, 2*time.Second, 10*time.Millisecond)

	c.Unsubscribe("ch")
	require.Equal(t, []string{"join:" + c.uid, "leave:" + c.uid}, rec.events())
}

func containsJoinPush(data []byte) bool {
	return bytes.Contains(data, []byte(`"join":`))
}

func TestNodeSharedReadTurn(t *testing.T) {
	n, err := New(Config{})
	require.NoError(t, err)
	for num := 0; num <= 50; num++ {
		if num > 0 {
			n.nodes.add(&controlpb.Node{Uid: fmt.Sprintf("node%d", num)})
		}
		const tries = 20000
		turns := 0
		for range tries {
			if n.sharedReadTurn() {
				turns++
			}
		}
		want := min(1, float64(sharedReadsPerInterval)/float64(max(num, 1)))
		require.InDelta(t, want, float64(turns)/tries, 0.03, "%d nodes", num)
	}
}
