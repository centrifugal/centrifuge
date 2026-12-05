package centrifuge

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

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
	_, err = c.updateChannelPresence("ch", chCtx)
	require.NoError(t, err)
	require.Equal(t, []string{"join:" + c.uid}, rec.events(), "a touch publishes nothing")

	// The entry vanished (as on eviction): the touch adds it back with a join.
	m.presenceHub.remove("ch", c.uid)
	_, err = c.updateChannelPresence("ch", chCtx)
	require.NoError(t, err)
	require.Equal(t, []string{"join:" + c.uid, "join:" + c.uid}, rec.events())

	c.Unsubscribe("ch")
	require.Equal(t, []string{"join:" + c.uid, "join:" + c.uid, "leave:" + c.uid}, rec.events())
	p, err := node.Presence("ch", PresenceOptions{})
	require.NoError(t, err)
	require.Empty(t, p.Presence)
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
	require.Empty(t, p.Presence)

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
