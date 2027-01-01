package centrifuge

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/centrifugal/protocol"
	"github.com/stretchr/testify/require"
)

// spreadTest is a client of a node which loses publications on request.
type spreadTest struct {
	t      *testing.T
	node   *Node
	client *Client
	sink   chan []byte

	mu           sync.Mutex
	unsubscribed []UnsubscribeEvent
	disconnected []Disconnect
}

func newSpreadTest(t *testing.T, serverSubs map[string]SubscribeOptions, maxDelay func(ch string) time.Duration) *spreadTest {
	return newSpreadTestNode(t, defaultTestNodeT(t), serverSubs, maxDelay)
}

func newSpreadTestNode(t *testing.T, node *Node, serverSubs map[string]SubscribeOptions, maxDelay func(ch string) time.Duration) *spreadTest {
	s := &spreadTest{t: t, node: node, sink: make(chan []byte, 1000)}
	s.node.config.GetInsufficientStateMaxDelay = maxDelay
	s.node.OnConnecting(func(context.Context, ConnectEvent) (ConnectReply, error) {
		return ConnectReply{Subscriptions: serverSubs}, nil
	})
	s.node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{EnableRecovery: !strings.HasPrefix(e.Channel, "plain")}}, nil)
		})
		client.OnUnsubscribe(func(e UnsubscribeEvent) {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.unsubscribed = append(s.unsubscribed, e)
		})
		client.OnDisconnect(func(e DisconnectEvent) {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.disconnected = append(s.disconnected, e.Disconnect)
		})
	})
	tr := newTestTransport(func() {})
	tr.setPing(-1, -1)
	tr.setSink(s.sink)
	s.client = newTestConnectedClientWithTransport(t, context.Background(), s.node, tr, "42")
	return s
}

func (s *spreadTest) publish(ch string) StreamPosition {
	s.t.Helper()
	res, err := s.node.Publish(ch, []byte(`{}`), WithHistory(100, time.Minute))
	require.NoError(s.t, err)
	return res.StreamPosition
}

// lose publishes a publication only history gets.
func (s *spreadTest) lose(ch string) {
	s.t.Helper()
	b := s.node.broker.(*MemoryBroker)
	handler := b.eventHandler
	b.eventHandler = spreadLosingEventHandler{handler}
	defer func() { b.eventHandler = handler }()
	s.publish(ch)
}

type spreadLosingEventHandler struct{ BrokerEventHandler }

func (spreadLosingEventHandler) HandlePublication(string, *Publication, StreamPosition, bool, *Publication) error {
	return nil
}

// received returns the offsets of the publications of ch written so far.
func (s *spreadTest) received(ch string) []uint64 {
	var offsets []uint64
	for {
		select {
		case m := <-s.sink:
			dec := protocol.NewJSONReplyDecoder(m)
			for {
				reply, err := dec.Decode()
				if reply != nil && reply.Push != nil && reply.Push.Pub != nil && reply.Push.Channel == ch {
					offsets = append(offsets, reply.Push.Pub.Offset)
				}
				if err != nil {
					break
				}
			}
		case <-time.After(50 * time.Millisecond):
			return offsets
		}
	}
}

// receivedUpTo waits for the publication of ch with the offset last, as clients
// are written to asynchronously, and returns the offsets received, with any
// which came after it.
func (s *spreadTest) receivedUpTo(ch string, last uint64) []uint64 {
	s.t.Helper()
	var offsets []uint64
	require.Eventually(s.t, func() bool {
		offsets = append(offsets, s.received(ch)...)
		return slices.Contains(offsets, last)
	}, 5*time.Second, time.Millisecond, "no publication %d in %s", last, ch)
	return offsets
}

func (s *spreadTest) waits(ch string) bool {
	s.client.mu.RLock()
	defer s.client.mu.RUnlock()
	return channelHasFlag(s.client.channels[ch].flags, flagInsufficientState)
}

func (s *spreadTest) events() (unsubscribed []UnsubscribeEvent, disconnected []Disconnect) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append(unsubscribed, s.unsubscribed...), append(disconnected, s.disconnected...)
}

func constDelay(d time.Duration) func(string) time.Duration {
	return func(string) time.Duration { return d }
}

// endWait ends the wait now: the random delays of these tests are hours.
func (s *spreadTest) endWait(ch string) {
	s.client.mu.RLock()
	gen := s.client.channels[ch].subGen
	s.client.mu.RUnlock()
	s.client.handleAsyncUnsubscribe(ch, gen, unsubscribeInsufficientState)
}

func TestInsufficientStateSpread_NoPublicationsWhileWaiting(t *testing.T) {
	t.Parallel()
	s := newSpreadTest(t, nil, constDelay(1000*time.Hour))
	first := s.publish("ch")
	subscribeClientV2(t, s.client, "ch")
	subscribeClientV2(t, s.client, "other")
	s.publish("ch")
	require.Equal(t, []uint64{2}, s.receivedUpTo("ch", 2))

	s.lose("ch")    // 3
	s.publish("ch") // 4 shows the gap
	require.True(t, s.waits("ch"))
	s.publish("ch") // 5
	// Without offset, nothing shows that it comes after a gap.
	_, err := s.node.Publish("ch", []byte(`{}`))
	require.NoError(t, err)
	// The lost publication itself, late: it continues the client's position.
	require.NoError(t, s.node.HandlePublication("ch", &Publication{Offset: 3, Data: []byte(`{}`)},
		StreamPosition{Offset: 3, Epoch: first.Epoch}, false, nil))
	require.Empty(t, s.received("ch"))
	s.publish("other")
	require.Equal(t, []uint64{1}, s.receivedUpTo("other", 1), "other channels go on")
	unsubscribed, _ := s.events()
	require.Empty(t, unsubscribed)

	s.endWait("ch")
	require.Eventually(t, func() bool { u, _ := s.events(); return len(u) == 1 }, 5*time.Second, time.Millisecond)
	unsubscribed, disconnected := s.events()
	require.Equal(t, UnsubscribeCodeInsufficient, unsubscribed[0].Code)
	require.Empty(t, disconnected)

	rw := testReplyWriterWrapper()
	require.NoError(t, s.client.handleSubscribe(&protocol.SubscribeRequest{
		Channel: "ch", Recover: true, Offset: 2, Epoch: first.Epoch,
	}, &protocol.Command{Id: 5}, time.Now(), rw.rw))
	require.Nil(t, rw.replies[0].Error)
	require.True(t, rw.replies[0].Subscribe.Recovered)
	var recovered []uint64
	for _, p := range rw.replies[0].Subscribe.Publications {
		recovered = append(recovered, p.Offset)
	}
	require.Equal(t, []uint64{3, 4, 5}, recovered)
	require.False(t, s.waits("ch"))
	s.publish("ch")
	require.Equal(t, []uint64{6}, s.receivedUpTo("ch", 6))
}

// Every way a loss is found makes the subscription wait.
func TestInsufficientStateSpread_Causes(t *testing.T) {
	t.Parallel()
	for name, cause := range map[string]func(s *spreadTest, sp StreamPosition){
		"gap": func(s *spreadTest, _ StreamPosition) { s.lose("ch"); s.publish("ch") },
		"epoch": func(s *spreadTest, sp StreamPosition) {
			require.NoError(s.t, s.node.HandlePublication("ch", &Publication{Offset: sp.Offset + 1, Data: []byte(`{}`)},
				StreamPosition{Offset: sp.Offset + 1, Epoch: "new"}, false, nil))
		},
		"lag": func(s *spreadTest, sp StreamPosition) {
			require.NoError(s.t, s.node.HandlePublication("ch", &Publication{Offset: sp.Offset + 1, Data: []byte(`{}`), Time: time.Now().Add(-time.Hour).UnixMilli()},
				StreamPosition{Offset: sp.Offset + 1, Epoch: sp.Epoch}, false, nil))
		},
		"check": func(s *spreadTest, _ StreamPosition) {
			s.lose("ch")
			s.client.mu.RLock()
			chCtx := s.client.channels["ch"]
			s.client.mu.RUnlock()
			chCtx.positionCheckTime = 0
			require.True(s.t, s.client.checkPosition(time.Second, "ch", chCtx), "nothing left to do for the tick")
		},
		"resync": func(s *spreadTest, _ StreamPosition) { s.node.resyncLocalSubscribers("ch") },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newSpreadTest(t, nil, constDelay(1000*time.Hour))
			s.publish("ch")
			subscribeClientV2(t, s.client, "ch")
			cause(s, s.publish("ch"))
			require.Eventually(t, func() bool { return s.waits("ch") }, 5*time.Second, time.Millisecond)
			s.client.mu.RLock()
			chCtx := s.client.channels["ch"]
			s.client.mu.RUnlock()
			require.Zero(t, channelTickDuties(chCtx, true, false)&dutyPosition, "no checks while waiting")
			time.Sleep(50 * time.Millisecond)
			unsubscribed, disconnected := s.events()
			require.Empty(t, unsubscribed)
			require.Empty(t, disconnected)
		})
	}
}

func TestInsufficientStateSpread_Off(t *testing.T) {
	t.Parallel()
	for name, maxDelay := range map[string]func(string) time.Duration{"nil": nil, "zero": constDelay(0)} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newSpreadTest(t, nil, maxDelay)
			s.publish("ch")
			subscribeClientV2(t, s.client, "ch")
			s.lose("ch")
			s.publish("ch")
			require.Eventually(t, func() bool { u, _ := s.events(); return len(u) == 1 }, 5*time.Second, time.Millisecond)
		})
	}
}

// Without positioning the client can't recover what a wait would hold back.
func TestInsufficientStateSpread_WithoutPositioning(t *testing.T) {
	t.Parallel()
	s := newSpreadTest(t, nil, constDelay(1000*time.Hour))
	subscribeClientV2(t, s.client, "plain")
	s.client.handleInsufficientState("plain", 0, false)
	require.Eventually(t, func() bool { u, _ := s.events(); return len(u) == 1 }, 5*time.Second, time.Millisecond)
}

// The timer of a subscription which ended does not end the next one.
func TestInsufficientStateSpread_ResubscribedMeanwhile(t *testing.T) {
	t.Parallel()
	s := newSpreadTest(t, nil, constDelay(2*time.Second))
	s.publish("ch")
	subscribeClientV2(t, s.client, "ch")
	s.lose("ch")
	s.publish("ch")
	require.True(t, s.waits("ch"))
	s.client.Unsubscribe("ch")
	subscribeClientV2(t, s.client, "ch")
	require.False(t, s.waits("ch"))
	time.Sleep(2100 * time.Millisecond)
	require.True(t, s.client.IsSubscribed("ch"))
	s.publish("ch")
	require.Equal(t, []uint64{4}, s.receivedUpTo("ch", 4))
}

func TestInsufficientStateSpread_ServerSide(t *testing.T) {
	t.Parallel()
	subs := map[string]SubscribeOptions{}
	for i := 0; i < 20; i++ {
		subs["ch"+strconv.Itoa(i)] = SubscribeOptions{EnableRecovery: true}
	}
	var asked atomic.Int64
	s := newSpreadTest(t, subs, func(string) time.Duration {
		asked.Add(1)
		return 1000 * time.Hour
	})
	at := func() time.Time {
		s.client.mu.RLock()
		defer s.client.mu.RUnlock()
		return s.client.insufficientStateAt
	}
	var first time.Time
	for i := 0; i < 19; i++ {
		s.lose("ch" + strconv.Itoa(i))
		s.publish("ch" + strconv.Itoa(i))
		require.True(t, s.waits("ch"+strconv.Itoa(i)))
		if i == 0 {
			require.Eventually(t, func() bool { return !at().IsZero() }, 5*time.Second, time.Millisecond)
			first = at()
		}
	}
	s.publish("ch0")
	require.Empty(t, s.received("ch0"))
	s.publish("ch19")
	require.Equal(t, []uint64{1}, s.receivedUpTo("ch19", 1), "other channels go on")
	require.Eventually(t, func() bool { return asked.Load() == 19 }, 5*time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, first, at(), "one wait for the connection")

	// The subscription which started the wait ends: the others still wait.
	s.client.Unsubscribe("ch0")
	s.client.disconnectInsufficientState()
	require.Eventually(t, func() bool { _, d := s.events(); return len(d) == 1 }, 5*time.Second, time.Millisecond)
	_, disconnected := s.events()
	require.Equal(t, DisconnectInsufficientState.Code, disconnected[0].Code)
}

// Nothing waits any more when the timer fires, and the next loss waits again.
func TestInsufficientStateSpread_ServerSideEndedMeanwhile(t *testing.T) {
	t.Parallel()
	opts := SubscribeOptions{EnableRecovery: true}
	s := newSpreadTest(t, map[string]SubscribeOptions{"ch0": opts, "ch1": opts}, constDelay(2*time.Second))
	s.lose("ch0")
	s.publish("ch0")
	require.True(t, s.waits("ch0"))
	s.client.Unsubscribe("ch0")
	time.Sleep(2100 * time.Millisecond)
	_, disconnected := s.events()
	require.Empty(t, disconnected)
	s.lose("ch1")
	s.publish("ch1")
	require.Eventually(t, func() bool { _, d := s.events(); return len(d) == 1 }, 5*time.Second, time.Millisecond)
}

// A channel which allows less delay than the connection's wait is not held by it.
func TestInsufficientStateSpread_ServerSideShorterDelay(t *testing.T) {
	t.Parallel()
	opts := SubscribeOptions{EnableRecovery: true}
	s := newSpreadTest(t, map[string]SubscribeOptions{"long": opts, "short": opts}, func(ch string) time.Duration {
		if ch == "long" {
			return 1000 * time.Hour
		}
		return 50 * time.Millisecond
	})
	for _, ch := range []string{"long", "short"} {
		s.lose(ch)
		s.publish(ch)
	}
	require.Eventually(t, func() bool { _, d := s.events(); return len(d) == 1 }, 5*time.Second, time.Millisecond)
}

// The waits of many subscribers of a channel are spread over the whole period.
func TestInsufficientStateSpread_Spreads(t *testing.T) {
	t.Parallel()
	const maxDelay = 2 * time.Second
	node := defaultTestNodeT(t)
	node.config.GetInsufficientStateMaxDelay = constDelay(maxDelay)
	var mu sync.Mutex
	var at []time.Duration
	var start time.Time
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{EnableRecovery: true}}, nil)
		})
		client.OnUnsubscribe(func(e UnsubscribeEvent) {
			mu.Lock()
			defer mu.Unlock()
			at = append(at, time.Since(start))
		})
	})
	s := &spreadTest{t: t, node: node}
	s.publish("ch")
	const numClients = 400
	for i := 0; i < numClients; i++ {
		newTestSubscribedClientV2(t, node, "u"+strconv.Itoa(i), "ch")
	}
	s.lose("ch")
	mu.Lock()
	start = time.Now()
	mu.Unlock()
	s.publish("ch")
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(at) == numClients
	}, 10*time.Second, 10*time.Millisecond)
	quarters := [4]int{}
	for _, d := range at {
		quarters[min(int(d*4/maxDelay), 3)]++
	}
	for _, n := range quarters {
		require.Greater(t, n, numClients/8, "%v", quarters)
	}
}

// The stream went back in the same epoch, and gives offsets out again. A client
// ahead of it is told at once: after a wait the stream could have passed its
// position, and it would count as recovered.
func TestInsufficientStateSpread_StreamWentBack(t *testing.T) {
	t.Parallel()
	for _, shared := range []bool{false, true} {
		for _, serverSide := range []bool{false, true} {
			for _, waiting := range []bool{false, true} {
				if waiting && !shared {
					continue // a waiting subscription is not checked
				}
				t.Run(fmt.Sprintf("shared_%v_server_%v_waiting_%v", shared, serverSide, waiting), func(t *testing.T) {
					t.Parallel()
					testInsufficientStateSpreadWentBack(t, shared, serverSide, waiting)
				})
			}
		}
	}
}

func testInsufficientStateSpreadWentBack(t *testing.T, shared, serverSide, waiting bool) {
	var subs map[string]SubscribeOptions
	if serverSide {
		subs = map[string]SubscribeOptions{"ch": {EnableRecovery: true}}
	}
	node := defaultTestNodeT(t)
	if shared {
		node.config.GetChannelMediumOptions = func(string) ChannelMediumOptions {
			return ChannelMediumOptions{SharedPositionSync: true}
		}
	}
	s := newSpreadTestNode(t, node, subs, constDelay(1000*time.Hour))
	s.node.config.ClientChannelPositionCheckDelay = time.Nanosecond
	if !serverSide {
		subscribeClientV2(t, s.client, "ch")
	}
	sp := s.publish("ch")
	for o := uint64(2); o <= 3; o++ { // Delivered, then lost by the server.
		require.NoError(t, s.node.HandlePublication("ch", &Publication{Offset: o, Data: []byte(`{}`)},
			StreamPosition{Offset: o, Epoch: sp.Epoch}, false, nil))
	}
	require.Equal(t, []uint64{1, 2, 3}, s.receivedUpTo("ch", 3))
	if waiting {
		require.NoError(t, s.node.HandlePublication("ch", &Publication{Offset: 5, Data: []byte(`{}`)},
			StreamPosition{Offset: 5, Epoch: sp.Epoch}, false, nil))
		require.True(t, s.waits("ch"))
		// Another subscriber's check finds it.
		valid, err := s.node.checkPosition("ch", StreamPosition{Offset: 3, Epoch: sp.Epoch}, 0, 0, false)
		require.NoError(t, err)
		require.False(t, valid)
	} else {
		s.client.mu.Lock()
		chCtx := s.client.channels["ch"]
		chCtx.positionCheckTime = 0
		s.client.channels["ch"] = chCtx
		s.client.mu.Unlock()
		s.client.updatePresence()
	}
	require.Eventually(t, func() bool {
		u, d := s.events()
		return !serverSide && len(u) == 1 || serverSide && len(d) == 1
	}, 5*time.Second, time.Millisecond)
}

// The stream went back while a subscription waits, which no position check would
// find: a publication with an offset the client has already shows it.
func TestInsufficientStateSpread_StreamWentBackWhileWaiting(t *testing.T) {
	t.Parallel()
	for _, serverSide := range []bool{false, true} {
		t.Run(fmt.Sprintf("server_%v", serverSide), func(t *testing.T) {
			t.Parallel()
			var subs map[string]SubscribeOptions
			if serverSide {
				subs = map[string]SubscribeOptions{"ch": {EnableRecovery: true}}
			}
			s := newSpreadTest(t, subs, constDelay(1000*time.Hour))
			if !serverSide {
				subscribeClientV2(t, s.client, "ch")
			}
			told := func() bool {
				u, d := s.events()
				return len(u)+len(d) > 0
			}
			sp := s.publish("ch")
			send := func(offset uint64, lagged bool) {
				pub := &Publication{Offset: offset, Data: []byte(`{}`)}
				if lagged {
					pub.Time = time.Now().Add(-time.Hour).UnixMilli()
				}
				require.NoError(t, s.node.HandlePublication("ch", pub, StreamPosition{Offset: offset, Epoch: sp.Epoch}, false, nil))
			}
			send(2, false)
			send(3, false)
			send(5, false)
			require.True(t, s.waits("ch"))
			// PUB/SUB which lags delivers old publications: the wait goes on.
			send(3, true)
			send(6, false)
			require.Never(t, told, 50*time.Millisecond, time.Millisecond)
			require.True(t, s.waits("ch"))
			send(3, false)
			require.Eventually(t, told, 5*time.Second, time.Millisecond)
			require.Equal(t, []uint64{1, 2, 3}, s.receivedUpTo("ch", 3))
		})
	}
}

// A repair started by a position check failed, while the stream went back below
// what another subscriber has: that one is told at once, the one behind waits.
func TestInsufficientStateSpread_StreamWentBackRepairFailed(t *testing.T) {
	t.Parallel()
	for _, shared := range []bool{false, true} {
		t.Run(fmt.Sprintf("shared_%v", shared), func(t *testing.T) {
			t.Parallel()
			node := defaultTestNodeT(t)
			node.config.GetChannelMediumOptions = func(string) ChannelMediumOptions {
				return ChannelMediumOptions{SharedPositionSync: shared, GapRepair: true}
			}
			node.config.ClientChannelPositionCheckDelay = time.Nanosecond
			s := newSpreadTestNode(t, node, nil, constDelay(1000*time.Hour))
			sp := s.publish("ch")
			subscribeClientV2(t, s.client, "ch")
			ahead := newTestSubscribedClientV2(t, node, "43", "ch")
			setPosition := func(c *Client, offset uint64) {
				c.mu.Lock()
				defer c.mu.Unlock()
				chCtx := c.channels["ch"]
				chCtx.streamPosition.Offset = offset
				chCtx.positionCheckTime = 0
				c.channels["ch"] = chCtx
			}
			for range 3 {
				s.lose("ch")
			}
			setPosition(ahead, 6) // The stream is at 4, it was at 6 before.
			// The publications after 1 are gone from history: nothing to repair from.
			require.NoError(t, node.RemoveHistory("ch"))
			res, err := node.History("ch")
			require.NoError(t, err)
			require.Equal(t, StreamPosition{Offset: 4, Epoch: sp.Epoch}, res.StreamPosition)

			setPosition(s.client, 1)
			s.client.updatePresence()
			require.Eventually(t, func() bool { return !ahead.IsSubscribed("ch") }, 5*time.Second, time.Millisecond)
			// Subscribers are told one by one, this one may come after the one ahead.
			require.Eventually(t, func() bool { return s.waits("ch") }, 5*time.Second, time.Millisecond)
			require.True(t, s.client.IsSubscribed("ch"))
		})
	}
}

// A late insufficient state of a subscription which ended is not of the next one.
func TestInsufficientStateSpread_OtherGeneration(t *testing.T) {
	t.Parallel()
	s := newSpreadTest(t, map[string]SubscribeOptions{"ch": {EnableRecovery: true}}, constDelay(1000*time.Hour))
	s.client.mu.RLock()
	gen := s.client.channels["ch"].subGen
	s.client.mu.RUnlock()
	s.client.Unsubscribe("ch")
	require.NoError(t, s.client.Subscribe("ch", WithRecovery(true)))
	s.client.handleInsufficientState("ch", gen, true)
	require.False(t, s.waits("ch"))
	_, disconnected := s.events()
	require.Empty(t, disconnected)
}

// Whatever way publications are written, a waiting subscription gets none of
// those which come after the lost one, also with many coming at once.
func TestInsufficientStateSpread_NothingAfterLoss(t *testing.T) {
	t.Parallel()
	const lost, last = 50, 500
	for _, kind := range []string{"stream", "server", "delta", "batch", "batch_latest", "map"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			var node *Node
			var subs map[string]SubscribeOptions
			opts := SubscribeOptions{EnableRecovery: true}
			switch kind {
			case "map":
				node, _ = newTestNodeWithMapBroker(t)
				setTestMapChannelOptionsConverging(node)
				opts = SubscribeOptions{Type: SubscriptionTypeMap}
			default:
				node = defaultTestNodeT(t)
			}
			switch kind {
			case "server":
				subs = map[string]SubscribeOptions{"ch": opts}
			case "delta":
				opts.AllowedDeltaTypes = []DeltaType{DeltaTypeFossil}
			case "batch", "batch_latest":
				node.config.GetChannelBatchConfig = func(string) ChannelBatchConfig {
					return ChannelBatchConfig{MaxSize: 7, MaxDelay: 5 * time.Millisecond, FlushLatestPublication: kind == "batch_latest"}
				}
			}
			s := newSpreadTestNode(t, node, subs, constDelay(1000*time.Hour))
			s.client.OnSubscribe(func(_ SubscribeEvent, cb SubscribeCallback) { cb(SubscribeReply{Options: opts}, nil) })
			switch kind {
			case "server":
			case "map":
				subscribeMapClient(t, s.client, &protocol.SubscribeRequest{Channel: "ch", Type: int32(SubscriptionTypeMap), Phase: MapPhaseState, Limit: 100})
			case "delta":
				rw := testReplyWriterWrapper()
				require.NoError(t, s.client.handleSubscribe(&protocol.SubscribeRequest{Channel: "ch", Delta: string(DeltaTypeFossil)},
					&protocol.Command{Id: 1}, time.Now(), rw.rw))
				require.True(t, rw.replies[0].Subscribe.Delta)
			default:
				subscribeClientV2(t, s.client, "ch")
			}
			s.client.mu.RLock()
			chCtx := s.client.channels["ch"]
			s.client.mu.RUnlock()
			require.True(t, channelHasFlag(chCtx.flags, flagPositioning))
			start, epoch := chCtx.streamPosition.Offset, chCtx.streamPosition.Epoch

			pub := func(o uint64) *Publication {
				p := &Publication{Data: []byte(`{"input":"` + strconv.FormatUint(o, 10) + `"}`)}
				if o > 0 {
					p.Offset = start + o
				}
				if kind == "map" {
					p.Key = "key"
				}
				return p
			}
			send := func(o uint64) {
				var prev *Publication
				if o > 1 {
					prev = pub(o - 1)
				}
				p := pub(o)
				if err := s.node.HandlePublication("ch", p, StreamPosition{Offset: p.Offset, Epoch: epoch}, kind == "delta", prev); err != nil {
					t.Error(err)
				}
			}
			for o := uint64(1); o < lost; o++ {
				send(o)
			}
			send(lost + 1)
			require.True(t, s.waits("ch"))
			var wg sync.WaitGroup
			for range 4 {
				wg.Go(func() {
					for o := uint64(lost + 2); o <= last; o++ {
						send(o)
						send(lost) // late, continues the client's position
						send(0)    // without offset
					}
				})
			}
			wg.Wait()

			got := s.receivedUpTo("ch", start+lost-1)
			for i, o := range got {
				require.Greater(t, o, start, "without offset")
				require.Less(t, o, start+lost, "after the lost one")
				if kind != "batch_latest" {
					require.Equal(t, start+uint64(i)+1, o)
				}
			}
			require.Equal(t, start+lost-1, got[len(got)-1])
			require.True(t, s.waits("ch"))
		})
	}
}

// The option's function may use the client: no locks are held when it is called.
func TestInsufficientStateSpread_OptionCalledWithoutLocks(t *testing.T) {
	t.Parallel()
	for _, cause := range []string{"gap", "check", "resync"} {
		for _, maxDelay := range []time.Duration{0, 1000 * time.Hour} {
			t.Run(fmt.Sprintf("%s_%v", cause, maxDelay), func(t *testing.T) {
				t.Parallel()
				called := make(chan struct{}, 100)
				var s *spreadTest
				s = newSpreadTest(t, nil, func(ch string) time.Duration {
					// A writer: would also wait for a read lock.
					s.client.mu.Lock()
					_ = s.client.channels[ch]
					s.client.mu.Unlock()
					// Subscribing takes the lock of the channel's hub shard.
					_ = s.client.Subscribe("other", WithRecovery(true))
					_ = s.node.hub.NumSubscribers(ch)
					called <- struct{}{}
					return maxDelay
				})
				s.publish("ch")
				subscribeClientV2(t, s.client, "ch")
				s.lose("ch")
				go func() {
					switch cause {
					case "gap":
						_, _ = s.node.Publish("ch", []byte(`{}`), WithHistory(100, time.Minute))
					case "check":
						s.client.mu.Lock()
						chCtx := s.client.channels["ch"]
						chCtx.positionCheckTime = 0
						s.client.channels["ch"] = chCtx
						s.client.mu.Unlock()
						s.node.config.ClientChannelPositionCheckDelay = time.Second
						s.client.updatePresence()
					case "resync":
						s.node.resyncLocalSubscribers("ch")
					}
				}()
				select {
				case <-called:
				case <-time.After(5 * time.Second):
					require.Fail(t, "deadlock")
				}
				if maxDelay > 0 {
					require.Eventually(t, func() bool { return s.waits("ch") }, 5*time.Second, time.Millisecond)
				} else {
					require.Eventually(t, func() bool { return !s.client.IsSubscribed("ch") }, 5*time.Second, time.Millisecond)
				}
			})
		}
	}
}
