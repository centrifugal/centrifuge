package centrifuge

import (
	"context"
	"errors"
	"math"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// gapRepairTest drives a gap repairing medium over a mock node whose history
// holds publications 1..100 of epoch "e".
type gapRepairTest struct {
	t      *testing.T
	medium *channelMedium

	mu          sync.Mutex
	broadcasted []uint64 // offsets, MaxUint64 for an insufficient state marker
	prevPubs    map[uint64]uint64
	results     []string
	reads       int
	readSince   StreamPosition
	readLimit   int

	// read replaces the history read when set. It may block.
	read func(ctx context.Context, since StreamPosition, limit int) ([]*Publication, StreamPosition, error)
}

func historyPubs(since StreamPosition, limit int) ([]*Publication, StreamPosition, error) {
	var pubs []*Publication
	for o := since.Offset + 1; o <= 100 && len(pubs) < limit; o++ {
		pubs = append(pubs, &Publication{Offset: o, Data: []byte(strconv.FormatUint(o, 10)), Time: 1})
	}
	return pubs, StreamPosition{Offset: 100, Epoch: "e"}, nil
}

func newGapRepairTest(t *testing.T, opts ChannelMediumOptions) *gapRepairTest {
	s := &gapRepairTest{t: t, prevPubs: map[uint64]uint64{}}
	opts.GapRepair = true
	s.medium = setupChannelMedium(t, opts, &mockNode{
		handlePublicationFunc: func(_ string, sp StreamPosition, pub, prevPub, _ *Publication) error {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.broadcasted = append(s.broadcasted, pub.Offset)
			if prevPub != nil {
				s.prevPubs[pub.Offset] = prevPub.Offset
			}
			if pub.Offset != 1<<64-1 {
				require.Equal(t, pub.Offset, sp.Offset)
			}
			return nil
		},
		readStreamSinceFunc: func(ctx context.Context, _ string, since StreamPosition, limit int) ([]*Publication, StreamPosition, error) {
			s.mu.Lock()
			s.reads++
			s.readSince, s.readLimit = since, limit
			read := s.read
			s.mu.Unlock()
			if read != nil {
				return read(ctx, since, limit)
			}
			return historyPubs(since, limit)
		},
		gapRepairFunc: func(result string, _ int) {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.results = append(s.results, result)
		},
	})
	t.Cleanup(func() {
		if !s.medium.closed() {
			s.medium.close()
		}
	})
	return s
}

func (s *gapRepairTest) setRead(read func(ctx context.Context, since StreamPosition, limit int) ([]*Publication, StreamPosition, error)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.read = read
}

func (s *gapRepairTest) publish(offsets ...uint64) {
	for _, o := range offsets {
		pub := &Publication{Offset: o, Data: []byte(strconv.FormatUint(o, 10))}
		s.medium.broadcastPublication(pub, StreamPosition{Offset: o, Epoch: "e"}, false, nil)
	}
}

func (s *gapRepairTest) requireBroadcasted(offsets ...uint64) {
	s.t.Helper()
	require.Eventually(s.t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.broadcasted) >= len(offsets)
	}, 5*time.Second, time.Millisecond)
	s.mu.Lock()
	defer s.mu.Unlock()
	require.Equal(s.t, offsets, s.broadcasted)
}

func (s *gapRepairTest) requireResults(results ...string) {
	s.t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	require.Equal(s.t, results, s.results)
}

func TestGapRepairNoGap(t *testing.T) {
	t.Parallel()
	s := newGapRepairTest(t, ChannelMediumOptions{})
	s.publish(1, 2, 3, 3, 2, 4)
	s.requireBroadcasted(1, 2, 3, 3, 2, 4)
	require.Zero(t, s.reads)
	s.requireResults()
}

func TestGapRepairFirstPublicationNotChecked(t *testing.T) {
	t.Parallel()
	s := newGapRepairTest(t, ChannelMediumOptions{})
	// Nothing to compare the first publication with.
	s.publish(5, 6)
	s.requireBroadcasted(5, 6)
	require.Zero(t, s.reads)
}

func TestGapRepairRepaired(t *testing.T) {
	t.Parallel()
	s := newGapRepairTest(t, ChannelMediumOptions{})
	s.publish(1, 2, 5, 6)
	s.requireBroadcasted(1, 2, 3, 4, 5, 6)
	require.Equal(t, StreamPosition{Offset: 2, Epoch: "e"}, s.readSince)
	require.Equal(t, 2, s.readLimit)
	s.requireResults(gapRepairRepaired)
	s.publish(7)
	s.requireBroadcasted(1, 2, 3, 4, 5, 6, 7)
}

func TestGapRepairPublicationsWaitForRepair(t *testing.T) {
	t.Parallel()
	s := newGapRepairTest(t, ChannelMediumOptions{})
	release := make(chan struct{})
	s.setRead(func(_ context.Context, since StreamPosition, limit int) ([]*Publication, StreamPosition, error) {
		<-release
		return historyPubs(since, limit)
	})
	s.publish(1, 4, 5, 6)
	s.requireBroadcasted(1)
	close(release)
	s.requireBroadcasted(1, 2, 3, 4, 5, 6)
}

func TestGapRepairSecondGapAmongWaiting(t *testing.T) {
	t.Parallel()
	s := newGapRepairTest(t, ChannelMediumOptions{})
	release := make(chan struct{})
	s.setRead(func(_ context.Context, since StreamPosition, limit int) ([]*Publication, StreamPosition, error) {
		if since.Offset == 1 {
			<-release
		}
		return historyPubs(since, limit)
	})
	s.publish(1, 3, 6, 7)
	close(release)
	s.requireBroadcasted(1, 2, 3, 4, 5, 6, 7)
	require.Equal(t, 2, s.reads)
	s.requireResults(gapRepairRepaired, gapRepairRepaired)
}

func TestGapRepairFailedReadBroadcastsAsCame(t *testing.T) {
	t.Parallel()
	for name, read := range map[string]func(context.Context, StreamPosition, int) ([]*Publication, StreamPosition, error){
		"error": func(context.Context, StreamPosition, int) ([]*Publication, StreamPosition, error) {
			return nil, StreamPosition{}, errors.New("boom")
		},
		"another_epoch": func(_ context.Context, since StreamPosition, limit int) ([]*Publication, StreamPosition, error) {
			pubs, _, _ := historyPubs(since, limit)
			return pubs, StreamPosition{Offset: 100, Epoch: "other"}, nil
		},
		"trimmed": func(_ context.Context, since StreamPosition, limit int) ([]*Publication, StreamPosition, error) {
			pubs, top, _ := historyPubs(StreamPosition{Offset: since.Offset + 1, Epoch: since.Epoch}, limit)
			return pubs, top, nil
		},
		"short": func(_ context.Context, since StreamPosition, limit int) ([]*Publication, StreamPosition, error) {
			pubs, top, _ := historyPubs(since, limit-1)
			return pubs, top, nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newGapRepairTest(t, ChannelMediumOptions{})
			release := make(chan struct{})
			s.setRead(func(ctx context.Context, since StreamPosition, limit int) ([]*Publication, StreamPosition, error) {
				<-release
				return read(ctx, since, limit)
			})
			s.publish(1, 4, 6)
			close(release)
			// No second repair for the gap among the waiting publications: they
			// go as they came, and subscribers see the gaps.
			s.requireBroadcasted(1, 4, 6)
			s.requireResults(gapRepairFailed)
			// A later gap is repaired again.
			s.setRead(nil)
			s.publish(8)
			s.requireBroadcasted(1, 4, 6, 7, 8)
		})
	}
}

func TestGapRepairTimeout(t *testing.T) {
	t.Parallel()
	s := newGapRepairTest(t, ChannelMediumOptions{gapRepairTimeout: 20 * time.Millisecond})
	release := make(chan struct{})
	readDone := make(chan struct{})
	s.setRead(func(ctx context.Context, since StreamPosition, limit int) ([]*Publication, StreamPosition, error) {
		<-release
		defer close(readDone)
		// A result coming after the timeout is ignored.
		return historyPubs(since, limit)
	})
	s.publish(1, 3, 4)
	s.requireBroadcasted(1, 3, 4)
	close(release)
	<-readDone
	s.publish(5)
	s.requireBroadcasted(1, 3, 4, 5)
	s.requireResults(gapRepairTimeout)
}

func TestGapRepairOverflow(t *testing.T) {
	t.Parallel()
	s := newGapRepairTest(t, ChannelMediumOptions{gapRepairMaxPending: 2})
	release := make(chan struct{})
	s.setRead(func(_ context.Context, since StreamPosition, limit int) ([]*Publication, StreamPosition, error) {
		<-release
		return historyPubs(since, limit)
	})
	s.publish(1, 3, 4, 5)
	s.requireBroadcasted(1, 3, 4, 5)
	close(release)
	s.publish(6)
	s.requireBroadcasted(1, 3, 4, 5, 6)
	s.requireResults(gapRepairOverflow)
}

func TestGapRepairTooLarge(t *testing.T) {
	t.Parallel()
	s := newGapRepairTest(t, ChannelMediumOptions{gapRepairMaxPublications: 2})
	s.publish(1, 5, 8)
	s.requireBroadcasted(1, 5, 6, 7, 8)
	s.requireResults(gapRepairTooLarge, gapRepairRepaired)
}

func TestGapRepairEpochChange(t *testing.T) {
	t.Parallel()
	s := newGapRepairTest(t, ChannelMediumOptions{})
	s.publish(1, 2)
	// Another epoch: subscribers handle it, nothing to repair.
	s.medium.broadcastPublication(&Publication{Offset: 7}, StreamPosition{Offset: 7, Epoch: "e2"}, false, nil)
	require.Zero(t, s.reads)
	require.Equal(t, StreamPosition{Offset: 7, Epoch: "e2"}, s.medium.lastPosition)
}

func TestGapRepairInsufficientStateWaits(t *testing.T) {
	t.Parallel()
	s := newGapRepairTest(t, ChannelMediumOptions{})
	release := make(chan struct{})
	s.setRead(func(_ context.Context, since StreamPosition, limit int) ([]*Publication, StreamPosition, error) {
		<-release
		return historyPubs(since, limit)
	})
	s.publish(1, 3)
	s.medium.broadcastInsufficientState()
	s.publish(4)
	close(release)
	s.requireBroadcasted(1, 2, 3, 1<<64-1, 4)
}

// Repaired publications go with full data, the one which showed the gap keeps
// its delta base: the last repaired one.
func TestGapRepairDelta(t *testing.T) {
	t.Parallel()
	s := newGapRepairTest(t, ChannelMediumOptions{})
	s.publish(1)
	s.medium.broadcastPublication(&Publication{Offset: 4}, StreamPosition{Offset: 4, Epoch: "e"}, true, &Publication{Offset: 3})
	s.requireBroadcasted(1, 2, 3, 4)
	s.mu.Lock()
	defer s.mu.Unlock()
	require.Equal(t, map[uint64]uint64{4: 3}, s.prevPubs)
}

func TestGapRepairRepairedPublicationHasNoTime(t *testing.T) {
	t.Parallel()
	var times []int64
	var mu sync.Mutex
	medium := setupChannelMedium(t, ChannelMediumOptions{GapRepair: true}, &mockNode{
		handlePublicationFunc: func(_ string, _ StreamPosition, pub, _, _ *Publication) error {
			mu.Lock()
			defer mu.Unlock()
			times = append(times, pub.Time)
			return nil
		},
		readStreamSinceFunc: func(_ context.Context, _ string, since StreamPosition, limit int) ([]*Publication, StreamPosition, error) {
			return historyPubs(since, limit)
		},
	})
	defer medium.close()
	medium.broadcastPublication(&Publication{Offset: 1, Time: 5}, StreamPosition{Offset: 1, Epoch: "e"}, false, nil)
	medium.broadcastPublication(&Publication{Offset: 3, Time: 5}, StreamPosition{Offset: 3, Epoch: "e"}, false, nil)
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(times) == 3
	}, 5*time.Second, time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	// The repaired one, and the one which waited for it.
	require.Equal(t, []int64{5, 0, 0}, times)
}

func TestGapRepairClosedMediumDropsWaiting(t *testing.T) {
	t.Parallel()
	s := newGapRepairTest(t, ChannelMediumOptions{})
	release := make(chan struct{})
	readDone := make(chan struct{})
	s.setRead(func(_ context.Context, since StreamPosition, limit int) ([]*Publication, StreamPosition, error) {
		<-release
		defer close(readDone)
		return historyPubs(since, limit)
	})
	s.publish(1, 3)
	s.medium.close()
	close(release)
	<-readDone
	require.Eventually(t, func() bool {
		s.medium.broadcastMu.Lock()
		defer s.medium.broadcastMu.Unlock()
		return !s.medium.repairing
	}, 5*time.Second, time.Millisecond)
	s.requireBroadcasted(1)
}

// lossyBrokerEventHandler drops the publications drop reports, as a node's
// PUB/SUB connection which dropped for a moment does.
type lossyBrokerEventHandler struct {
	BrokerEventHandler
	drop func(pub *Publication) bool
}

func (h *lossyBrokerEventHandler) HandlePublication(ch string, pub *Publication, sp StreamPosition, delta bool, prevPub *Publication) error {
	if h.drop(pub) {
		return nil
	}
	return h.BrokerEventHandler.HandlePublication(ch, pub, sp, delta, prevPub)
}

var pushOffsetRe = regexp.MustCompile(`"offset":(\d+)`)

// TestGapRepairClientKeepsSubscription loses publications on their way to the
// node: with gap repair the client gets them from history and stays subscribed,
// without it the client gets insufficient state.
func TestGapRepairClientKeepsSubscription(t *testing.T) {
	t.Parallel()
	for _, repair := range []bool{true, false} {
		t.Run("repair_"+strconv.FormatBool(repair), func(t *testing.T) {
			t.Parallel()
			node, err := New(Config{
				LogLevel:   LogLevelError,
				LogHandler: func(entry LogEntry) {},
				GetChannelMediumOptions: func(channel string) ChannelMediumOptions {
					return ChannelMediumOptions{GapRepair: repair}
				},
			})
			require.NoError(t, err)
			node.OnConnect(func(client *Client) {
				client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
					cb(SubscribeReply{Options: SubscribeOptions{EnableRecovery: true}}, nil)
				})
			})
			require.NoError(t, node.Run())
			addCleanup(t, func() { _ = node.Shutdown(context.Background()) })

			var dropping atomic.Bool
			memBroker := node.broker.(*MemoryBroker)
			memBroker.eventHandler = &lossyBrokerEventHandler{
				BrokerEventHandler: node,
				drop:               func(*Publication) bool { return dropping.Load() },
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			transport := newTestTransport(cancel)
			sink := make(chan []byte, 100)
			transport.setSink(sink)
			client := newTestSubscribedClientWithTransport(t, ctx, node, transport, "42", "ch")

			publish := func() {
				_, err := node.Publish("ch", []byte(`{}`), WithHistory(100, time.Minute))
				require.NoError(t, err)
			}
			publish()
			dropping.Store(true)
			publish()
			publish()
			dropping.Store(false)
			publish()

			var offsets []string
			unsubscribed := false
			timeout := time.After(5 * time.Second)
			for !unsubscribed && len(offsets) < 4 {
				select {
				case data := <-sink:
					for _, m := range pushOffsetRe.FindAllStringSubmatch(string(data), -1) {
						offsets = append(offsets, m[1])
					}
					if regexp.MustCompile(`"unsubscribe":\{"code":2500`).Match(data) {
						unsubscribed = true
					}
				case <-timeout:
					require.Fail(t, "timeout", "offsets: %v", offsets)
				}
			}
			if repair {
				require.False(t, unsubscribed)
				require.Equal(t, []string{"1", "2", "3", "4"}, offsets)
				client.mu.RLock()
				require.Equal(t, uint64(4), client.channels["ch"].streamPosition.Offset)
				client.mu.RUnlock()
			} else {
				require.True(t, unsubscribed)
				require.Equal(t, []string{"1"}, offsets)
			}
		})
	}
}

func BenchmarkChannelMediumBroadcast(b *testing.B) {
	for _, repair := range []bool{false, true} {
		b.Run("gap_repair_"+strconv.FormatBool(repair), func(b *testing.B) {
			medium := setupChannelMedium(b, ChannelMediumOptions{SharedPositionSync: true, GapRepair: repair}, &mockNode{})
			defer medium.close()
			pub := &Publication{Data: []byte("x")}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				pub.Offset = uint64(i + 1)
				medium.broadcastPublication(pub, StreamPosition{Offset: pub.Offset, Epoch: "e"}, false, nil)
			}
		})
	}
}

func TestNodeReadStreamSince(t *testing.T) {
	t.Parallel()
	node, err := New(Config{
		LogLevel:   LogLevelError,
		LogHandler: func(entry LogEntry) {},
		Map: MapConfig{
			GetMapChannelOptions: func(channel string) MapChannelOptions {
				return MapChannelOptions{Mode: MapModeRecoverable, KeyTTL: time.Minute}
			},
		},
	})
	require.NoError(t, err)
	require.NoError(t, node.Run())
	addCleanup(t, func() { _ = node.Shutdown(context.Background()) })

	t.Run("stream", func(t *testing.T) {
		var top StreamPosition
		for range 4 {
			res, err := node.Publish("stream", []byte(`{}`), WithHistory(10, time.Minute))
			require.NoError(t, err)
			top = res.StreamPosition
		}
		pubs, sp, err := node.readStreamSince(context.Background(), "stream", false, StreamPosition{Offset: 1, Epoch: top.Epoch}, 2, 0)
		require.NoError(t, err)
		require.Equal(t, top, sp)
		require.Len(t, pubs, 2)
		require.Equal(t, uint64(2), pubs[0].Offset)
		require.Equal(t, uint64(3), pubs[1].Offset)
	})

	t.Run("map", func(t *testing.T) {
		var top StreamPosition
		for i := range 4 {
			res, err := node.MapPublish(context.Background(), "map", "k"+strconv.Itoa(i), MapPublishOptions{Data: []byte(`{}`)})
			require.NoError(t, err)
			top = res.Position
		}
		pubs, sp, err := node.readStreamSince(context.Background(), "map", true, StreamPosition{Offset: 1, Epoch: top.Epoch}, 2, 0)
		require.NoError(t, err)
		require.Equal(t, top, sp)
		require.Len(t, pubs, 2)
		require.Equal(t, uint64(2), pubs[0].Offset)
		require.Equal(t, "k1", pubs[0].Key)
		require.Equal(t, uint64(3), pubs[1].Offset)
	})

	t.Run("waits_for_slot", func(t *testing.T) {
		for range numGapRepairSlots {
			node.gapRepairSlots <- struct{}{}
		}
		defer func() {
			for range numGapRepairSlots {
				<-node.gapRepairSlots
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()
		_, _, err := node.readStreamSince(ctx, "stream", false, StreamPosition{}, 1, 0)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

// positionCheckRepairTest is a medium with gap repair whose repair read waits
// for release, and whose stream top is top.
type positionCheckRepairTest struct {
	medium  *channelMedium
	mu      sync.Mutex
	offsets []uint64
	top     atomic.Uint64
	release chan struct{}
	// beforeTop, when set, runs inside the stream top read.
	beforeTop func()
	// readErr, when set, fails the repair read.
	readErr error
	now     time.Time
}

func newPositionCheckRepairTest(t *testing.T, opts ChannelMediumOptions) *positionCheckRepairTest {
	s := &positionCheckRepairTest{release: make(chan struct{}), now: time.Now()}
	opts.GapRepair = true
	s.medium = setupChannelMedium(t, opts, &mockNode{
		handlePublicationFunc: func(_ string, _ StreamPosition, pub, _, _ *Publication) error {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.offsets = append(s.offsets, pub.Offset)
			return nil
		},
		streamTopFunc: func(string, time.Duration) (StreamPosition, error) {
			if s.beforeTop != nil {
				s.beforeTop()
			}
			return StreamPosition{Offset: s.top.Load(), Epoch: "e"}, nil
		},
		readStreamSinceFunc: func(_ context.Context, _ string, since StreamPosition, limit int) ([]*Publication, StreamPosition, error) {
			<-s.release
			if s.readErr != nil {
				return nil, StreamPosition{}, s.readErr
			}
			return historyPubs(since, limit)
		},
	})
	s.medium.nowFn = func() time.Time { return s.now }
	t.Cleanup(func() {
		if !s.medium.closed() {
			s.medium.close()
		}
	})
	return s
}

func (s *positionCheckRepairTest) publish(o uint64) {
	s.top.Store(max(s.top.Load(), o))
	s.medium.broadcastPublication(&Publication{Offset: o}, StreamPosition{Offset: o, Epoch: "e"}, false, nil)
}

func (s *positionCheckRepairTest) broadcasted(t *testing.T, n int) []uint64 {
	t.Helper()
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.offsets) >= n
	}, 5*time.Second, time.Millisecond)
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]uint64(nil), s.offsets...)
}

// A shared position check while a repair holds publications must not mark the
// channel's subscribers: the stream top read already has the held ones.
func TestGapRepairSharedPositionCheckDuringRepair(t *testing.T) {
	t.Parallel()
	s := newPositionCheckRepairTest(t, ChannelMediumOptions{SharedPositionSync: true})
	delay := time.Second
	s.publish(1)
	s.publish(3) // repair starts, its read waits
	s.now = s.now.Add(2 * delay)
	valid, err := s.medium.CheckPosition(0, 0, StreamPosition{Offset: 1, Epoch: "e"}, delay)
	require.ErrorIs(t, err, errPositionNotChecked)
	require.False(t, valid)
	close(s.release)
	require.Equal(t, []uint64{1, 2, 3}, s.broadcasted(t, 3))
	time.Sleep(10 * time.Millisecond)
	require.Equal(t, []uint64{1, 2, 3}, s.broadcasted(t, 3), "no insufficient state")
	// After the repair the position checks as before.
	s.now = s.now.Add(2 * delay)
	valid, err = s.medium.CheckPosition(0, 0, StreamPosition{Offset: 3, Epoch: "e"}, delay)
	require.NoError(t, err)
	require.True(t, valid)
}

// A shared position check whose read started before the gap showed, and ended
// while the repair holds publications, must not mark the subscribers either.
func TestGapRepairSharedPositionCheckReadOverlapsRepair(t *testing.T) {
	t.Parallel()
	s := newPositionCheckRepairTest(t, ChannelMediumOptions{SharedPositionSync: true})
	delay := time.Second
	s.publish(1)
	s.now = s.now.Add(2 * delay)
	var once sync.Once
	s.beforeTop = func() {
		once.Do(func() { s.publish(3) }) // the gap shows while the read is in flight
	}
	valid, err := s.medium.CheckPosition(0, 0, StreamPosition{Offset: 1, Epoch: "e"}, delay)
	require.ErrorIs(t, err, errPositionNotChecked)
	require.False(t, valid)
	close(s.release)
	require.Equal(t, []uint64{1, 2, 3}, s.broadcasted(t, 3))
	time.Sleep(10 * time.Millisecond)
	require.Equal(t, []uint64{1, 2, 3}, s.broadcasted(t, 3), "no insufficient state")
}

// A lost last publication, with nothing after it to show the gap, is repaired
// when a position check finds it.
func TestGapRepairSharedPositionCheckRepairsTailLoss(t *testing.T) {
	t.Parallel()
	s := newPositionCheckRepairTest(t, ChannelMediumOptions{SharedPositionSync: true})
	delay := time.Second
	s.publish(1)
	s.top.Store(3) // publications 2 and 3 lost
	s.now = s.now.Add(2 * delay)
	valid, err := s.medium.CheckPosition(0, 0, StreamPosition{Offset: 1, Epoch: "e"}, delay)
	require.ErrorIs(t, err, errPositionNotChecked)
	require.False(t, valid)
	close(s.release)
	require.Equal(t, []uint64{1, 2, 3}, s.broadcasted(t, 3))
	s.now = s.now.Add(2 * delay)
	valid, err = s.medium.CheckPosition(0, 0, StreamPosition{Offset: 3, Epoch: "e"}, delay)
	require.NoError(t, err)
	require.True(t, valid)
}

// When history can't fill a tail loss, subscribers get insufficient state, as
// the check gave them without repair.
func TestGapRepairSharedPositionCheckTailRepairFails(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		opts ChannelMediumOptions
		prep func(s *positionCheckRepairTest)
	}{
		{name: "read_error", prep: func(s *positionCheckRepairTest) {
			s.readErr = errors.New("boom")
			close(s.release)
		}},
		{name: "timeout", opts: ChannelMediumOptions{gapRepairTimeout: 10 * time.Millisecond}, prep: func(s *positionCheckRepairTest) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.opts.SharedPositionSync = true
			s := newPositionCheckRepairTest(t, tc.opts)
			tc.prep(s)
			delay := time.Second
			s.publish(1)
			s.top.Store(2)
			s.now = s.now.Add(2 * delay)
			_, err := s.medium.CheckPosition(0, 0, StreamPosition{Offset: 1, Epoch: "e"}, delay)
			require.ErrorIs(t, err, errPositionNotChecked)
			require.Equal(t, []uint64{1, math.MaxUint64}, s.broadcasted(t, 2))
			if tc.name == "timeout" {
				close(s.release)
			}
		})
	}
}

// A loss history can't fill is marked after the pause.
func TestGapRepairSharedPositionCheckStillDetectsLoss(t *testing.T) {
	t.Parallel()
	s := newPositionCheckRepairTest(t, ChannelMediumOptions{SharedPositionSync: true, gapRepairMaxPublications: 2})
	delay := time.Second
	s.publish(1)
	s.top.Store(4) // more lost than a repair reads
	s.now = s.now.Add(2 * delay)
	valid, err := s.medium.CheckPosition(0, 0, StreamPosition{Offset: 1, Epoch: "e"}, delay)
	top := StreamPosition{Offset: 4, Epoch: "e"}
	require.Equal(t, errPositionBehind{top: top}, err)
	require.False(t, valid)
	node := s.medium.node.(*mockNode)
	var rechecks []StreamPosition
	node.recheckPositionsFunc = func(_ string, top StreamPosition) { rechecks = append(rechecks, top) }
	require.Equal(t, 1, node.pauses.end())
	require.Equal(t, []StreamPosition{top}, rechecks)
}

// setNodeMedium makes m the medium of its channel on the node until the test
// ends: the test closes m itself, and a client closed by the node's shutdown may
// still lead to an unsubscribe which closes the channel's medium.
func setNodeMedium(t *testing.T, node *Node, m *channelMedium) {
	mu := node.mediumLock(m.channel)
	mu.Lock()
	defer mu.Unlock()
	node.mediumShard(m.channel)[m.channel] = m
	addCleanup(t, func() {
		mu.Lock()
		defer mu.Unlock()
		delete(node.mediumShard(m.channel), m.channel)
	})
}

// A repair running when the pause ends holds publications: the comparison waits
// for its end, for the channel and for a client.
func TestGapRepairPositionRecheckWaitsForRepair(t *testing.T) {
	t.Parallel()
	node := defaultTestNodeT(t)
	node.config.GetChannelMediumOptions = func(string) ChannelMediumOptions { return ChannelMediumOptions{GapRepair: true} }
	// The client is only marked: an unsubscribe would close the medium.
	node.config.GetInsufficientStateMaxDelay = func(string) time.Duration { return time.Hour }
	var clientPauses positionPauses
	node.positionRecheckPause = clientPauses.add
	s := newPositionCheckRepairTest(t, ChannelMediumOptions{SharedPositionSync: true})
	setNodeMedium(t, node, s.medium)
	mock := s.medium.node.(*mockNode)
	rechecks := 0
	mock.recheckPositionsFunc = func(string, StreamPosition) { rechecks++ }
	client := newTestConnectedClientV2(t, node, "42")
	client.mu.Lock()
	client.channels[s.medium.channel] = ChannelContext{
		flags: flagSubscribed | flagPositioning, subGen: 1, streamPosition: StreamPosition{Offset: 1, Epoch: "e"},
	}
	client.mu.Unlock()
	waits := func() bool {
		client.mu.RLock()
		defer client.mu.RUnlock()
		return channelHasFlag(client.channels[s.medium.channel].flags, flagInsufficientState)
	}

	s.publish(1)
	s.publish(3) // repair starts, its read waits
	top := StreamPosition{Offset: 4, Epoch: "e"}
	s.medium.recheckTop(top)
	client.recheckPosition(s.medium.channel, 1, top)
	require.Zero(t, rechecks)
	require.False(t, waits())

	close(s.release)
	s.broadcasted(t, 3)
	require.Equal(t, 1, mock.pauses.end())
	require.Equal(t, 1, rechecks)
	client.recheckPosition(s.medium.channel, 2, top) // of another subscription
	require.False(t, waits())
	require.Equal(t, 1, clientPauses.end())
	require.True(t, waits())
}

// The per-client position check, which reads the stream top over the broker, is
// put off while the channel's medium repairs a gap.
func TestGapRepairClientPositionCheckDuringRepair(t *testing.T) {
	t.Parallel()
	node := defaultTestNodeT(t)
	s := newPositionCheckRepairTest(t, ChannelMediumOptions{})
	setNodeMedium(t, node, s.medium)
	s.publish(1)
	s.publish(3)
	// The node's broker has no stream for the channel: its top does not match.
	_, err := node.checkPosition(s.medium.channel, StreamPosition{Offset: 1, Epoch: "e"}, 0, 0, false)
	require.ErrorIs(t, err, errPositionNotChecked)
	close(s.release)
	s.broadcasted(t, 3)
	require.Eventually(t, func() bool {
		_, err := node.checkPosition(s.medium.channel, StreamPosition{Offset: 3, Epoch: "e"}, 0, 0, false)
		return err == nil
	}, 5*time.Second, time.Millisecond)
}

func TestGapRepairSubscribedPosition(t *testing.T) {
	t.Parallel()
	t.Run("idle_channel", func(t *testing.T) {
		t.Parallel()
		s := newGapRepairTest(t, ChannelMediumOptions{})
		// A subscriber read offset 4, nothing was broadcast since: 5 and 6 are lost.
		s.medium.observeSubscribedPosition(StreamPosition{Offset: 4, Epoch: "e"})
		s.publish(7)
		s.requireBroadcasted(5, 6, 7)
		require.Equal(t, StreamPosition{Offset: 4, Epoch: "e"}, s.readSince)
		s.requireResults(gapRepairRepaired)
	})
	t.Run("same_epoch_not_moved", func(t *testing.T) {
		t.Parallel()
		s := newGapRepairTest(t, ChannelMediumOptions{})
		s.publish(1, 2)
		// The read is ahead of PUB/SUB: 3 and 4 are still needed by older subscribers.
		s.medium.observeSubscribedPosition(StreamPosition{Offset: 4, Epoch: "e"})
		s.publish(5)
		s.requireBroadcasted(1, 2, 3, 4, 5)
		require.Equal(t, StreamPosition{Offset: 2, Epoch: "e"}, s.readSince)
	})
	t.Run("another_epoch_not_taken", func(t *testing.T) {
		t.Parallel()
		s := newGapRepairTest(t, ChannelMediumOptions{})
		s.medium.broadcastPublication(&Publication{Offset: 9}, StreamPosition{Offset: 9, Epoch: "old"}, false, nil)
		s.medium.observeSubscribedPosition(StreamPosition{Offset: 4, Epoch: "e"})
		// The first publication of the new epoch is not checked, as without a seed.
		s.publish(6, 7)
		s.requireBroadcasted(9, 6, 7)
		require.Zero(t, s.reads)
	})
	t.Run("no_epoch_ignored", func(t *testing.T) {
		t.Parallel()
		s := newGapRepairTest(t, ChannelMediumOptions{})
		s.medium.observeSubscribedPosition(StreamPosition{Offset: 4})
		s.publish(7)
		s.requireBroadcasted(7)
		require.Zero(t, s.reads)
	})
}

func TestGapRepairObserveHistoryMetaTTL(t *testing.T) {
	t.Parallel()
	m := &channelMedium{}
	m.observeHistoryMetaTTL(time.Hour)
	m.observeHistoryMetaTTL(time.Minute)
	require.Equal(t, time.Hour, m.metaTTL, "the longest TTL")
}

// Publications held for a repair go without publish time: the PUB/SUB lag check
// must not count the wait.
func TestGapRepairHeldPublicationHasNoTime(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	var times []int64
	var mu sync.Mutex
	medium := setupChannelMedium(t, ChannelMediumOptions{GapRepair: true}, &mockNode{
		handlePublicationFunc: func(_ string, _ StreamPosition, pub, _, _ *Publication) error {
			mu.Lock()
			defer mu.Unlock()
			times = append(times, pub.Time)
			return nil
		},
		readStreamSinceFunc: func(_ context.Context, _ string, since StreamPosition, limit int) ([]*Publication, StreamPosition, error) {
			<-release
			return historyPubs(since, limit)
		},
	})
	defer medium.close()
	medium.broadcastPublication(&Publication{Offset: 1, Time: 5}, StreamPosition{Offset: 1, Epoch: "e"}, false, nil)
	shown := &Publication{Offset: 3, Time: 5}
	medium.broadcastPublication(shown, StreamPosition{Offset: 3, Epoch: "e"}, false, nil)
	medium.broadcastPublication(&Publication{Offset: 4, Time: 5}, StreamPosition{Offset: 4, Epoch: "e"}, false, nil)
	close(release)
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(times) == 4
	}, 5*time.Second, time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []int64{5, 0, 0, 0}, times)
	require.Equal(t, int64(5), shown.Time, "the broker's publication is not changed")
}

// After a failed tail repair subscribers resubscribe at the top: the next
// publication must not start another repair for the same gap.
func TestGapRepairFailedTailRepairMovesPosition(t *testing.T) {
	t.Parallel()
	s := newPositionCheckRepairTest(t, ChannelMediumOptions{SharedPositionSync: true})
	s.readErr = errors.New("boom")
	close(s.release)
	delay := time.Second
	s.publish(1)
	s.top.Store(3)
	s.now = s.now.Add(2 * delay)
	_, err := s.medium.CheckPosition(0, 0, StreamPosition{Offset: 1, Epoch: "e"}, delay)
	require.ErrorIs(t, err, errPositionNotChecked)
	require.Equal(t, []uint64{1, math.MaxUint64}, s.broadcasted(t, 2))
	s.publish(4)
	require.Equal(t, []uint64{1, math.MaxUint64, 4}, s.broadcasted(t, 3))
	_, repairing := s.medium.repairState()
	require.False(t, repairing)
}
