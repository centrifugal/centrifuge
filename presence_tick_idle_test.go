package centrifuge

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// recordingTimerScheduler keeps scheduled callbacks for the test to fire.
type recordingTimerScheduler struct {
	mu        sync.Mutex
	callbacks []func()
}

type noopCanceler struct{}

func (noopCanceler) Cancel() {}

func (s *recordingTimerScheduler) ScheduleTimer(_ time.Duration, callback func()) TimerCanceler {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.callbacks = append(s.callbacks, callback)
	return noopCanceler{}
}

func (s *recordingTimerScheduler) scheduled() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.callbacks)
}

func (s *recordingTimerScheduler) last() func() {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.callbacks[len(s.callbacks)-1]
}

// A client whose only timer is the presence tick: no pings.
func newPresenceTickClient(t *testing.T, onConnect func(*Client)) (*Client, *recordingTimerScheduler) {
	t.Helper()
	node := defaultTestNode()
	t.Cleanup(func() { _ = node.Shutdown(context.Background()) })
	sched := &recordingTimerScheduler{}
	node.timerScheduler = sched
	node.OnConnecting(func(context.Context, ConnectEvent) (ConnectReply, error) {
		return ConnectReply{PingPongConfig: &PingPongConfig{PingInterval: -1, PongTimeout: -1}}, nil
	})
	node.OnConnect(func(c *Client) {
		c.OnSubscribe(func(_ SubscribeEvent, cb SubscribeCallback) { cb(SubscribeReply{}, nil) })
		if onConnect != nil {
			onConnect(c)
		}
	})
	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)
	transport.setProtocolVersion(ProtocolVersion2)
	client := newTestClientCustomTransport(t, ctx, node, transport, "42")
	connectClientV2(t, client)
	require.Positive(t, sched.scheduled())
	return client, sched
}

// A tick with nothing to do re-arms inline: the next tick is scheduled before
// the callback returns, with no goroutine in between.
func TestPresenceTickIdleRearmsInline(t *testing.T) {
	t.Parallel()
	client, sched := newPresenceTickClient(t, nil)
	subscribeClientV2(t, client, "plain") // a channel with no periodic work
	for range 3 {
		n := sched.scheduled()
		sched.last()()
		require.Equal(t, n+1, sched.scheduled(), "presence tick must re-arm inline")
	}
}

// An alive handler still runs on every tick.
func TestPresenceTickIdleKeepsAliveHandler(t *testing.T) {
	t.Parallel()
	var alive atomic.Int64
	_, sched := newPresenceTickClient(t, func(c *Client) {
		c.OnAlive(func() { alive.Add(1) })
	})
	sched.last()()
	require.Eventually(t, func() bool { return alive.Load() == 1 }, 5*time.Second, time.Millisecond)
}

func TestPresenceTickIdle(t *testing.T) {
	t.Parallel()
	client, _ := newPresenceTickClient(t, nil)
	require.True(t, client.presenceTickIdle(), "no channels: idle")

	subscribeClientV2(t, client, "plain")
	require.True(t, client.presenceTickIdle(), "channel without periodic work: idle")

	client.mu.Lock()
	ctx := client.channels["plain"]
	ctx.flags |= flagEmitPresence
	client.channels["plain"] = ctx
	client.mu.Unlock()
	require.False(t, client.presenceTickIdle(), "channel with presence: not idle")

	client.mu.Lock()
	ctx.flags &^= flagEmitPresence
	client.channels["plain"] = ctx
	client.unusable = true
	client.mu.Unlock()
	require.False(t, client.presenceTickIdle(), "unusable client: the tick closes it")
}
