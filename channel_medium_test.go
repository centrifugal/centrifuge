package centrifuge

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Helper function to create a channelMedium with options.
func setupChannelMedium(t testing.TB, options ChannelMediumOptions, node nodeSubset) *channelMedium {
	t.Helper()
	channel := "testChannel"
	return newChannelMedium(channel, node, options)
}

type mockNode struct {
	handlePublicationFunc func(channel string, sp StreamPosition, pub, prevPub, localPrevPub *Publication) error
	streamTopFunc         func(ch string, historyMetaTTL time.Duration) (StreamPosition, error)
	mapStreamTopFunc      func(ch string) (StreamPosition, error)
	readStreamSinceFunc   func(ctx context.Context, ch string, since StreamPosition, limit int) ([]*Publication, StreamPosition, error)
	gapRepairFunc         func(result string, publications int)
	recheckPositionsFunc  func(ch string, top StreamPosition)

	pauses positionPauses
}

func (m *mockNode) afterPositionRecheckPause(f func()) { m.pauses.add(f) }

func (m *mockNode) recheckPositions(ch string, top StreamPosition) {
	if m.recheckPositionsFunc != nil {
		m.recheckPositionsFunc(ch, top)
	}
}

func (m *mockNode) tellAhead(string, StreamPosition, func() (StreamPosition, error)) {}

// positionPauses holds what waits for the pause of a position recheck until a
// test ends the pause.
type positionPauses struct {
	mu    sync.Mutex
	funcs []func()
}

func (p *positionPauses) add(f func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.funcs = append(p.funcs, f)
}

// end ends the pauses started so far and returns how many there were.
func (p *positionPauses) end() int {
	p.mu.Lock()
	funcs := p.funcs
	p.funcs = nil
	p.mu.Unlock()
	for _, f := range funcs {
		f()
	}
	return len(funcs)
}

func (m *mockNode) readStreamSince(ctx context.Context, ch string, _ bool, since StreamPosition, limit int, _ time.Duration) ([]*Publication, StreamPosition, error) {
	if m.readStreamSinceFunc != nil {
		return m.readStreamSinceFunc(ctx, ch, since, limit)
	}
	return nil, StreamPosition{}, errors.New("not implemented")
}

func (m *mockNode) incGapRepair(_ string, result string, publications int) {
	if m.gapRepairFunc != nil {
		m.gapRepairFunc(result, publications)
	}
}

func (m *mockNode) handlePublication(channel string, sp StreamPosition, pub, prevPub, localPrevPub *Publication) error {
	if m.handlePublicationFunc != nil {
		return m.handlePublicationFunc(channel, sp, pub, prevPub, localPrevPub)
	}
	return nil
}

func (m *mockNode) positionCheckTop(ch string, isMap bool, historyMetaTTL, _ time.Duration) (StreamPosition, error) {
	if isMap && m.mapStreamTopFunc != nil {
		return m.mapStreamTopFunc(ch)
	}
	if !isMap && m.streamTopFunc != nil {
		return m.streamTopFunc(ch, historyMetaTTL)
	}
	return StreamPosition{}, nil
}

func TestChannelMediumHandlePublication(t *testing.T) {
	t.Parallel()
	var testCases = []struct {
		numPublications int
		options         ChannelMediumOptions
	}{
		{
			numPublications: 10,
			options:         ChannelMediumOptions{},
		},
		{
			numPublications: 10,
			options:         ChannelMediumOptions{KeepLatestPublication: true},
		},
	}

	for i, tt := range testCases {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			numPublications := tt.numPublications

			doneCh := make(chan struct{}, numPublications)

			cache := setupChannelMedium(t, tt.options, &mockNode{
				handlePublicationFunc: func(channel string, sp StreamPosition, pub, prevPub, localPrevPub *Publication) error {
					doneCh <- struct{}{}
					return nil
				},
			})

			pub := &Publication{Data: []byte("test data")}
			sp := StreamPosition{Offset: 1}

			for i := 0; i < numPublications; i++ {
				cache.broadcastPublication(pub, sp, false, nil)
			}

			for i := 0; i < numPublications; i++ {
				select {
				case <-doneCh:
				case <-time.After(5 * time.Second):
					require.Fail(t, "handlePublicationFunc was not called")
				}
			}
		})
	}
}

func TestChannelMediumInsufficientState(t *testing.T) {
	t.Parallel()
	options := ChannelMediumOptions{
		KeepLatestPublication: true,
	}
	doneCh := make(chan struct{})
	medium := setupChannelMedium(t, options, &mockNode{
		handlePublicationFunc: func(channel string, sp StreamPosition, pub, prevPub, localPrevPub *Publication) error {
			require.Equal(t, uint64(math.MaxUint64), pub.Offset)
			require.Equal(t, uint64(math.MaxUint64), sp.Offset)
			close(doneCh)
			return nil
		},
	})

	// Simulate the behavior when the state is marked as insufficient
	medium.broadcastInsufficientState()

	select {
	case <-doneCh:
	case <-time.After(5 * time.Second):
		require.Fail(t, "handlePublicationFunc was not called")
	}
}

func TestChannelMediumPositionSync(t *testing.T) {
	t.Parallel()
	options := ChannelMediumOptions{
		SharedPositionSync: true,
	}
	doneCh := make(chan struct{})
	var closeOnce sync.Once
	medium := setupChannelMedium(t, options, &mockNode{
		streamTopFunc: func(ch string, historyMetaTTL time.Duration) (StreamPosition, error) {
			closeOnce.Do(func() {
				close(doneCh)
			})
			return StreamPosition{}, nil
		},
	})
	medium.nowFn = func() time.Time { return time.Now().Add(time.Hour) }
	_, err := medium.CheckPosition(time.Second, 0, StreamPosition{Offset: 1, Epoch: "test"}, time.Second)
	require.NoError(t, err)
	select {
	case <-doneCh:
	case <-time.After(5 * time.Second):
		require.Fail(t, "historyFunc was not called")
	}
}

func TestChannelMediumPositionSyncRetry(t *testing.T) {
	t.Parallel()
	options := ChannelMediumOptions{
		SharedPositionSync: true,
	}
	doneCh := make(chan struct{})
	var closeOnce sync.Once
	numCalls := 0
	medium := setupChannelMedium(t, options, &mockNode{
		streamTopFunc: func(ch string, historyMetaTTL time.Duration) (StreamPosition, error) {
			if numCalls == 0 {
				numCalls++
				return StreamPosition{}, errors.New("boom")
			}
			closeOnce.Do(func() {
				close(doneCh)
			})
			return StreamPosition{}, nil
		},
	})
	medium.nowFn = func() time.Time { return time.Now().Add(time.Hour) }
	_, err := medium.CheckPosition(time.Second, 0, StreamPosition{Offset: 1, Epoch: "test"}, time.Second)
	require.NoError(t, err)
	select {
	case <-doneCh:
	case <-time.After(5 * time.Second):
		require.Fail(t, "streamTopLatestPubFunc was not called")
	}
}

func TestChannelMediumPositionSyncMap(t *testing.T) {
	t.Parallel()
	// Verify that SharedPositionSync for map channels calls mapStreamTop (not streamTop).
	options := ChannelMediumOptions{
		SharedPositionSync: true,
	}
	mapStreamTopCalled := make(chan struct{})
	var closeOnce sync.Once
	medium := setupChannelMedium(t, options, &mockNode{
		streamTopFunc: func(ch string, historyMetaTTL time.Duration) (StreamPosition, error) {
			require.Fail(t, "streamTop should not be called for map channel")
			return StreamPosition{}, nil
		},
		mapStreamTopFunc: func(ch string) (StreamPosition, error) {
			closeOnce.Do(func() {
				close(mapStreamTopCalled)
			})
			return StreamPosition{Offset: 5, Epoch: "abc"}, nil
		},
	})
	medium.isMap = true
	medium.nowFn = func() time.Time { return time.Now().Add(time.Hour) }
	// Position matches — should return true.
	valid, err := medium.CheckPosition(time.Second, 0, StreamPosition{Offset: 5, Epoch: "abc"}, time.Second)
	require.NoError(t, err)
	require.True(t, valid)
	select {
	case <-mapStreamTopCalled:
	case <-time.After(5 * time.Second):
		require.Fail(t, "mapStreamTopFunc was not called")
	}
}

func TestChannelMediumPositionSyncMapMismatch(t *testing.T) {
	t.Parallel()
	// Verify that SharedPositionSync for map channels detects position mismatch.
	top := StreamPosition{Offset: 10, Epoch: "xyz"}
	var rechecks []StreamPosition
	node := &mockNode{
		mapStreamTopFunc:     func(string) (StreamPosition, error) { return top, nil },
		recheckPositionsFunc: func(_ string, top StreamPosition) { rechecks = append(rechecks, top) },
	}
	medium := setupChannelMedium(t, ChannelMediumOptions{SharedPositionSync: true}, node)
	medium.isMap = true
	medium.nowFn = func() time.Time { return time.Now().Add(time.Hour) }
	valid, err := medium.CheckPosition(time.Second, 0, StreamPosition{Offset: 5, Epoch: "xyz"}, time.Second)
	require.Equal(t, errPositionBehind{top: top}, err)
	require.False(t, valid)
	require.Empty(t, rechecks)
	require.Equal(t, 1, node.pauses.end())
	require.Equal(t, []StreamPosition{top}, rechecks)
}

func TestChannelMediumNoLocalPrevPubForMapSubs(t *testing.T) {
	t.Parallel()
	// Test that channel medium does NOT provide localPrevPub for map publications
	// (pub.Key != ""). Map keys are independent streams — a single latestPublication
	// can't serve as a correct delta base across different keys. Only non-map
	// publications get medium-level localPrevPub tracking.
	type broadcastEvent struct {
		pub          *Publication
		localPrevPub *Publication
	}

	var mu sync.Mutex
	var events []broadcastEvent

	options := ChannelMediumOptions{
		KeepLatestPublication: true,
	}
	medium := setupChannelMedium(t, options, &mockNode{
		handlePublicationFunc: func(channel string, sp StreamPosition, pub, prevPub, localPrevPub *Publication) error {
			mu.Lock()
			events = append(events, broadcastEvent{pub: pub, localPrevPub: localPrevPub})
			mu.Unlock()
			return nil
		},
	})

	// Map publications always get nil localPrevPub.
	pubA1 := &Publication{Data: []byte("a1"), Key: "a"}
	medium.broadcastPublication(pubA1, StreamPosition{Offset: 1}, true, nil)
	pubA2 := &Publication{Data: []byte("a2"), Key: "a"}
	medium.broadcastPublication(pubA2, StreamPosition{Offset: 2}, true, nil)
	pubB1 := &Publication{Data: []byte("b1"), Key: "b"}
	medium.broadcastPublication(pubB1, StreamPosition{Offset: 3}, true, nil)

	mu.Lock()
	require.Len(t, events, 3)
	require.Nil(t, events[0].localPrevPub, "map pub must not get localPrevPub")
	require.Nil(t, events[1].localPrevPub, "map pub same key must not get localPrevPub")
	require.Nil(t, events[2].localPrevPub, "map pub different key must not get localPrevPub")
	mu.Unlock()

	// Map publications must not pollute latestPublication used by non-map pubs.
	pubNoKey1 := &Publication{Data: []byte("nokey1")}
	medium.broadcastPublication(pubNoKey1, StreamPosition{Offset: 4}, true, nil)
	mu.Lock()
	require.Len(t, events, 4)
	require.Nil(t, events[3].localPrevPub, "first non-map pub should have nil localPrevPub")
	mu.Unlock()

	pubNoKey2 := &Publication{Data: []byte("nokey2")}
	medium.broadcastPublication(pubNoKey2, StreamPosition{Offset: 5}, true, nil)
	mu.Lock()
	require.Len(t, events, 5)
	require.NotNil(t, events[4].localPrevPub)
	require.Equal(t, []byte("nokey1"), events[4].localPrevPub.Data)
	mu.Unlock()
}

// TestChannelMediumClose verifies the medium close helper signals waiters via closeCh.
func TestChannelMediumClose(t *testing.T) {
	t.Parallel()
	medium := newChannelMedium("test-close", &mockNode{}, ChannelMediumOptions{})
	medium.close()
	select {
	case <-medium.closeCh:
	default:
		t.Fatal("close did not signal closeCh")
	}
}

// TestChannelMediumCheckPositionAndInsufficientState exercises the position-check
// flow including the insufficient-state broadcast path. The mock node returns a
// stream top that does NOT match the client's position, forcing
// broadcastInsufficientState to fire.
func TestChannelMediumCheckPositionAndInsufficientState(t *testing.T) {
	t.Parallel()
	delivered := make(chan *Publication, 4)
	node := &mockNode{
		streamTopFunc: func(string, time.Duration) (StreamPosition, error) {
			return StreamPosition{Offset: 99, Epoch: "e1"}, nil
		},
		mapStreamTopFunc: func(string) (StreamPosition, error) {
			return StreamPosition{Offset: 99, Epoch: "e1"}, nil
		},
		handlePublicationFunc: func(_ string, _ StreamPosition, pub, _, _ *Publication) error {
			delivered <- pub
			return nil
		},
	}

	medium := newChannelMedium("pos-check", node, ChannelMediumOptions{
		SharedPositionSync: true,
	})
	defer medium.close()

	// Mismatch: client is at offset 100, stream top at 99. Position is invalid,
	// medium must broadcast insufficient state.
	clientPos := StreamPosition{Offset: 100, Epoch: "e1"}
	valid, err := medium.CheckPosition(time.Minute, 0, clientPos, 0)
	require.NoError(t, err)
	require.False(t, valid)

	// One publication delivered with the magic insufficient-state sentinel offset.
	select {
	case got := <-delivered:
		require.Equal(t, uint64(0xFFFFFFFFFFFFFFFF), got.Offset)
	case <-time.After(time.Second):
		t.Fatal("insufficient state broadcast not delivered")
	}

	// Calling again immediately should skip the check (delay not elapsed), and
	// must not report the position as checked.
	_, err = medium.CheckPosition(time.Minute, 0, clientPos, time.Hour)
	require.ErrorIs(t, err, errPositionNotChecked)
}

// TestChannelMediumOptionsIsMediumEnabled exercises isMediumEnabled across the
// enable conditions to keep the table-driven check covered.
func TestChannelMediumOptionsIsMediumEnabled(t *testing.T) {
	t.Parallel()
	require.False(t, (ChannelMediumOptions{}).isMediumEnabled())
	require.True(t, (ChannelMediumOptions{SharedPositionSync: true}).isMediumEnabled())
	require.True(t, (ChannelMediumOptions{KeepLatestPublication: true}).isMediumEnabled())
	require.True(t, (ChannelMediumOptions{GapRepair: true}).isMediumEnabled())
}

// TestChannelMediumKeepLatestPublicationDelta covers the
// KeepLatestPublication+delta path inside broadcast: when a delta-flagged pub
// arrives without a key, the medium uses its stored latestPublication as
// localPrevPub on the next broadcast.
func TestChannelMediumKeepLatestPublicationDelta(t *testing.T) {
	t.Parallel()
	delivered := make(chan struct{}, 4)
	var captured struct {
		first  *Publication
		second *Publication
	}
	idx := 0
	node := &mockNode{
		handlePublicationFunc: func(_ string, _ StreamPosition, pub, _, localPrev *Publication) error {
			idx++
			switch idx {
			case 1:
				captured.first = pub
			case 2:
				captured.second = localPrev
			}
			delivered <- struct{}{}
			return nil
		},
	}
	medium := newChannelMedium("keep-latest", node, ChannelMediumOptions{
		KeepLatestPublication: true,
	})
	defer medium.close()

	medium.broadcastPublication(
		&Publication{Data: []byte("first")},
		StreamPosition{}, true, nil,
	)
	<-delivered
	medium.broadcastPublication(
		&Publication{Data: []byte("second")},
		StreamPosition{}, true, nil,
	)
	<-delivered

	require.NotNil(t, captured.first)
	require.NotNil(t, captured.second, "second broadcast should see prior pub as localPrev")
	require.Equal(t, []byte("first"), captured.second.Data)
}

type sharedSyncTest struct {
	t          *testing.T
	node       *Node
	medium     *channelMedium
	isMap      bool
	now        time.Time
	top        StreamPosition
	err        error
	reads      int
	broadcasts int
	// rechecks are the tops the channel's subscribers were compared with after a pause.
	rechecks []StreamPosition
}

// newSharedSyncTest installs a medium with a fake clock and stream top into a
// node, its check delay elapsed.
func newSharedSyncTest(t *testing.T, isMap bool) *sharedSyncTest {
	t.Helper()
	s := &sharedSyncTest{t: t, isMap: isMap, now: time.Now(), top: StreamPosition{Offset: 2, Epoch: "e"}}
	s.node = defaultTestNode()
	addCleanup(t, func() { _ = s.node.Shutdown(context.Background()) })
	if isMap {
		mapBroker, err := NewMemoryMapBroker(s.node, MemoryMapBrokerConfig{})
		require.NoError(t, err)
		closeReplaced(s.node.mapBroker)
		s.node.SetMapBroker(mapBroker)
	}
	read := func() (StreamPosition, error) {
		s.reads++
		return s.top, s.err
	}
	s.medium = setupChannelMedium(t, ChannelMediumOptions{SharedPositionSync: true}, &mockNode{
		recheckPositionsFunc: func(_ string, top StreamPosition) { s.rechecks = append(s.rechecks, top) },
		streamTopFunc:        func(string, time.Duration) (StreamPosition, error) { return read() },
		mapStreamTopFunc:     func(string) (StreamPosition, error) { return read() },
		handlePublicationFunc: func(_ string, _ StreamPosition, pub, _, _ *Publication) error {
			if pub.Offset == math.MaxUint64 {
				s.broadcasts++
			}
			return nil
		},
	})
	s.medium.isMap = isMap
	s.medium.nowFn = func() time.Time { return s.now }
	mu := s.node.mediumLock(s.medium.channel)
	mu.Lock()
	s.node.mediumShard(s.medium.channel)[s.medium.channel] = s.medium
	mu.Unlock()
	s.elapse()
	return s
}

func (s *sharedSyncTest) elapse() {
	s.now = s.now.Add(s.node.config.ClientChannelPositionCheckDelay + time.Second)
}

// check returns whether the position is valid and whether it was checked at
// all: a client retries a check which was not made on its next tick.
func (s *sharedSyncTest) check(offset uint64, epoch string) (valid, checked bool) {
	valid, err := s.node.checkPosition(s.medium.channel, StreamPosition{Offset: offset, Epoch: epoch}, time.Hour, 0, s.isMap)
	return valid, err == nil
}

func (s *sharedSyncTest) requireValid(offset uint64, epoch string) {
	s.t.Helper()
	valid, checked := s.check(offset, epoch)
	require.True(s.t, checked)
	require.True(s.t, valid)
}

func (s *sharedSyncTest) requireInvalid(offset uint64, epoch string) {
	s.t.Helper()
	valid, checked := s.check(offset, epoch)
	require.True(s.t, checked)
	require.False(s.t, valid)
}

// requireBehind checks a position behind the stream top: it is compared again
// after a pause.
func (s *sharedSyncTest) requireBehind(offset uint64, epoch string, top uint64) {
	s.t.Helper()
	valid, err := s.node.checkPosition(s.medium.channel, StreamPosition{Offset: offset, Epoch: epoch}, time.Hour, 0, s.isMap)
	require.False(s.t, valid)
	require.Equal(s.t, errPositionBehind{top: StreamPosition{Offset: top, Epoch: epoch}}, err)
}

// endPause ends the pauses started by the medium.
func (s *sharedSyncTest) endPause() {
	s.medium.node.(*mockNode).pauses.end()
}

func (s *sharedSyncTest) requireNotChecked(offset uint64, epoch string) {
	s.t.Helper()
	_, checked := s.check(offset, epoch)
	require.False(s.t, checked)
}

func runSharedSyncTest(t *testing.T, test func(t *testing.T, s *sharedSyncTest)) {
	t.Parallel()
	for name, isMap := range map[string]bool{"stream": false, "map": true} {
		t.Run(name, func(t *testing.T) {
			test(t, newSharedSyncTest(t, isMap))
		})
	}
}

func TestSharedPositionSyncBehindVerifiedTop(t *testing.T) {
	runSharedSyncTest(t, func(t *testing.T, s *sharedSyncTest) {
		s.requireValid(2, "e")
		s.requireBehind(1, "e", 2)
		require.Equal(t, 1, s.reads, "compared without reading again")
		require.Zero(t, s.broadcasts, "only the client which is behind is affected")
	})
}

func TestSharedPositionSyncSharesRead(t *testing.T) {
	runSharedSyncTest(t, func(t *testing.T, s *sharedSyncTest) {
		for range 1000 {
			s.requireValid(2, "e")
		}
		require.Equal(t, 1, s.reads)
		s.elapse()
		for range 1000 {
			s.requireValid(2, "e")
		}
		require.Equal(t, 2, s.reads)
	})
}

func TestSharedPositionSyncAnotherEpoch(t *testing.T) {
	runSharedSyncTest(t, func(t *testing.T, s *sharedSyncTest) {
		s.requireValid(2, "e")
		s.requireInvalid(2, "old")
		require.Equal(t, 1, s.broadcasts)
	})
}

func TestSharedPositionSyncEpochChanged(t *testing.T) {
	runSharedSyncTest(t, func(t *testing.T, s *sharedSyncTest) {
		s.requireValid(2, "e")
		// Subscribed after the stream was reset.
		s.top = StreamPosition{Offset: 1, Epoch: "new"}
		s.requireValid(1, "new")
		require.Equal(t, 2, s.reads)
		s.requireValid(1, "new")
		require.Equal(t, 2, s.reads, "the new top is shared")
		s.requireInvalid(2, "e")
	})
}

func TestSharedPositionSyncAheadOfVerifiedTop(t *testing.T) {
	runSharedSyncTest(t, func(t *testing.T, s *sharedSyncTest) {
		s.requireValid(2, "e")
		// The stream went back to 2 in the same epoch: lost writes.
		s.requireInvalid(3, "e")
		require.Equal(t, 1, s.broadcasts)
	})
}

func TestSharedPositionSyncSubscribedAfterLoss(t *testing.T) {
	runSharedSyncTest(t, func(t *testing.T, s *sharedSyncTest) {
		s.requireValid(2, "e")
		// The node lost 3, and a client subscribed at it since.
		s.top.Offset = 3
		s.requireValid(3, "e")
		s.requireBehind(2, "e", 3)
		require.Equal(t, 2, s.reads)
	})
}

func TestSharedPositionSyncPublicationAfterVerifiedTop(t *testing.T) {
	runSharedSyncTest(t, func(t *testing.T, s *sharedSyncTest) {
		s.requireValid(2, "e")
		s.top.Offset = 3
		s.medium.broadcastPublication(&Publication{Offset: 3}, s.top, false, nil)
		// One position read just before the delivery, one just after it.
		s.requireValid(2, "e")
		s.requireValid(3, "e")
		require.Zero(t, s.broadcasts)
	})
}

func TestSharedPositionSyncNothingVerified(t *testing.T) {
	runSharedSyncTest(t, func(t *testing.T, s *sharedSyncTest) {
		s.medium.mu.Lock()
		s.medium.positionCheckTime = s.now.UnixNano()
		s.medium.mu.Unlock()
		s.requireNotChecked(1, "e")
		require.Zero(t, s.reads)
	})
}

func TestSharedPositionSyncBrokerError(t *testing.T) {
	runSharedSyncTest(t, func(t *testing.T, s *sharedSyncTest) {
		s.err = errors.New("boom")
		for range 100 {
			s.requireNotChecked(2, "e")
		}
		require.Equal(t, 2, s.reads, "a read and its retry per delay")
		s.elapse()
		s.err = nil
		s.requireValid(2, "e")
	})
}

func TestSharedPositionSyncBrokerErrorAfterVerified(t *testing.T) {
	runSharedSyncTest(t, func(t *testing.T, s *sharedSyncTest) {
		s.requireValid(2, "e")
		s.err = errors.New("boom")
		for range 100 {
			s.requireNotChecked(3, "e")
		}
		require.Equal(t, 3, s.reads, "positions ahead don't multiply reads while the broker fails")
	})
}

func TestSharedPositionSyncReadInFlight(t *testing.T) {
	runSharedSyncTest(t, func(t *testing.T, s *sharedSyncTest) {
		started, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
		read := func() (StreamPosition, error) {
			close(started)
			<-release
			return StreamPosition{Offset: 2, Epoch: "e"}, nil
		}
		s.medium.node = &mockNode{
			streamTopFunc:    func(string, time.Duration) (StreamPosition, error) { return read() },
			mapStreamTopFunc: func(string) (StreamPosition, error) { return read() },
		}
		go func() {
			defer close(done)
			s.check(2, "e")
		}()
		<-started
		s.requireNotChecked(1, "e")
		close(release)
		<-done
		s.requireBehind(1, "e", 2)
	})
}

// duringRead calls f while the next check reads the stream top.
func (s *sharedSyncTest) duringRead(f func()) {
	node := s.medium.node.(*mockNode)
	streamTop, mapStreamTop := node.streamTopFunc, node.mapStreamTopFunc
	called := false
	once := func() {
		if !called {
			called = true
			f()
		}
	}
	node.streamTopFunc = func(ch string, metaTTL time.Duration) (StreamPosition, error) {
		once()
		return streamTop(ch, metaTTL)
	}
	node.mapStreamTopFunc = func(ch string) (StreamPosition, error) {
		once()
		return mapStreamTop(ch)
	}
}

// receive broadcasts a publication the node received.
func (s *sharedSyncTest) receive(offset uint64, epoch string) {
	sp := StreamPosition{Offset: offset, Epoch: epoch}
	s.medium.broadcastPublication(&Publication{Offset: offset}, sp, false, nil)
}

// The node received the publication at the stream top while the check read it:
// the channel lost nothing. Only the client checked is told its position
// differs (it finds it moved), the others are compared with the top read.
func TestSharedPositionSyncPublicationDuringRead(t *testing.T) {
	runSharedSyncTest(t, func(t *testing.T, s *sharedSyncTest) {
		s.duringRead(func() {
			s.top.Offset = 3
			s.receive(3, "e")
		})
		s.requireBehind(2, "e", 3)
		require.Zero(t, s.broadcasts, "the channel lost nothing")
		reads := s.reads
		s.requireValid(3, "e")
		s.requireBehind(2, "e", 3)
		require.Equal(t, reads, s.reads, "the top read is shared")
		require.Zero(t, s.broadcasts)
		s.endPause()
		require.Empty(t, s.rechecks)
	})
}

// Another publication came after the read.
func TestSharedPositionSyncPublicationAfterRead(t *testing.T) {
	runSharedSyncTest(t, func(t *testing.T, s *sharedSyncTest) {
		s.duringRead(func() {
			s.top.Offset = 3
			s.receive(3, "e")
			s.receive(4, "e")
		})
		s.requireBehind(2, "e", 3)
		s.endPause()
		require.Zero(t, s.broadcasts)
		require.Empty(t, s.rechecks)
	})
}

// A late publication does not hide that the node got a newer one.
func TestSharedPositionSyncLatePublicationDuringRead(t *testing.T) {
	runSharedSyncTest(t, func(t *testing.T, s *sharedSyncTest) {
		s.duringRead(func() {
			s.top.Offset = 3
			s.receive(3, "e")
			s.receive(2, "e")
		})
		s.requireBehind(2, "e", 3)
		s.endPause()
		require.Zero(t, s.broadcasts)
		require.Empty(t, s.rechecks)
	})
}

// The stream started a new epoch, and the node received its publication: its
// clients got insufficient state from it.
func TestSharedPositionSyncNewEpochDuringRead(t *testing.T) {
	runSharedSyncTest(t, func(t *testing.T, s *sharedSyncTest) {
		s.duringRead(func() {
			s.top = StreamPosition{Offset: 1, Epoch: "new"}
			s.receive(1, "new")
		})
		s.requireInvalid(2, "e")
		require.Zero(t, s.broadcasts)
	})
}

// Losses which a publication received during the read does not explain: the
// channel gets insufficient state, as without the publication. At once in another
// epoch, otherwise after a pause.
func TestSharedPositionSyncLossDespitePublicationDuringRead(t *testing.T) {
	for name, during := range map[string]func(s *sharedSyncTest){
		"last_lost": func(s *sharedSyncTest) {
			s.top.Offset = 4
			s.receive(3, "e")
		},
		"late_only": func(s *sharedSyncTest) {
			s.top.Offset = 3
			s.receive(2, "e")
		},
		"another_epoch": func(s *sharedSyncTest) {
			s.top = StreamPosition{Offset: 1, Epoch: "new"}
			s.receive(3, "e")
		},
		"no_offset": func(s *sharedSyncTest) {
			s.top.Offset = 3
			s.medium.broadcastPublication(&Publication{}, StreamPosition{}, false, nil)
		},
	} {
		t.Run(name, func(t *testing.T) {
			runSharedSyncTest(t, func(t *testing.T, s *sharedSyncTest) {
				s.duringRead(func() { during(s) })
				if name == "another_epoch" {
					s.requireInvalid(2, "e")
					require.Equal(t, 1, s.broadcasts)
					return
				}
				top := uint64(3)
				if name == "last_lost" {
					top = 4
				}
				s.requireBehind(2, "e", top)
				require.Empty(t, s.rechecks)
				s.endPause()
				require.Equal(t, []StreamPosition{s.top}, s.rechecks)
				require.Zero(t, s.broadcasts)
			})
		})
	}
}

// The node received no publication yet and the stream is gone, its top without
// an epoch: that is not a top the node received.
func TestSharedPositionSyncEmptyTopNothingReceived(t *testing.T) {
	runSharedSyncTest(t, func(t *testing.T, s *sharedSyncTest) {
		s.top = StreamPosition{}
		s.requireInvalid(2, "e")
		require.Equal(t, 1, s.broadcasts)
	})
}

// The stream went back in the same epoch (Redis lost writes): the node received
// publications past its top, which says nothing about the clients.
func TestSharedPositionSyncStreamWentBackAfterPublication(t *testing.T) {
	runSharedSyncTest(t, func(t *testing.T, s *sharedSyncTest) {
		s.receive(3, "e")
		s.elapse()
		s.requireInvalid(3, "e")
		require.Equal(t, 1, s.broadcasts)
	})
}

func TestSharedPositionSyncPublicationWithoutOffset(t *testing.T) {
	runSharedSyncTest(t, func(t *testing.T, s *sharedSyncTest) {
		// Doesn't move positions, so it says nothing about them.
		s.medium.broadcastPublication(&Publication{}, StreamPosition{}, false, nil)
		s.requireBehind(1, "e", 2)
		require.NotZero(t, s.reads)
	})
}

// The publication at the stream top reaches the node after the check, which must
// not read the top again before the pause: nothing was lost.
func TestSharedPositionSyncPublicationAfterCheck(t *testing.T) {
	runSharedSyncTest(t, func(t *testing.T, s *sharedSyncTest) {
		s.top.Offset = 3
		s.requireBehind(2, "e", 3)
		require.Equal(t, 1, s.reads)
		// Others are compared with the top meanwhile.
		s.requireBehind(2, "e", 3)
		s.requireValid(3, "e")
		require.Equal(t, 1, s.reads)
		s.receive(3, "e")
		s.endPause()
		require.Empty(t, s.rechecks)
		require.Zero(t, s.broadcasts)
	})
}

type droppingEventHandler struct{}

func (droppingEventHandler) HandlePublication(string, *Publication, StreamPosition, bool, *Publication) error {
	return nil
}
func (droppingEventHandler) HandleJoin(string, *ClientInfo) error  { return nil }
func (droppingEventHandler) HandleLeave(string, *ClientInfo) error { return nil }

// A node loses the last publication in PUB/SUB, then a client subscribes at
// the stream top. That client making the shared check must not hide that the
// clients subscribed before are behind.
func TestSharedPositionSyncLostPublication(t *testing.T) {
	t.Parallel()
	node, err := New(Config{GetChannelMediumOptions: func(string) ChannelMediumOptions {
		return ChannelMediumOptions{SharedPositionSync: true}
	}})
	require.NoError(t, err)
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(_ SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{EnablePositioning: true}}, nil)
		})
	})
	var pauses positionPauses
	node.positionRecheckPause = pauses.add
	require.NoError(t, node.Run())
	defer func() { _ = node.Shutdown(context.Background()) }()

	const channel = "test"
	stale := newTestSubscribedClientV2(t, node, "stale", channel)
	broker := node.broker.(*MemoryBroker)
	handler := broker.eventHandler
	broker.eventHandler = droppingEventHandler{}
	_, err = node.Publish(channel, []byte(`{}`), WithHistory(10, time.Minute))
	require.NoError(t, err)
	broker.eventHandler = handler
	fresh := newTestSubscribedClientV2(t, node, "fresh", channel)

	later := func() time.Time { return time.Now().Add(2 * node.config.ClientChannelPositionCheckDelay) }
	node.mu.Lock()
	node.nowTimeGetter = later
	node.mu.Unlock()
	mu := node.mediumLock(channel)
	mu.Lock()
	node.mediumShard(channel)[channel].nowFn = later
	mu.Unlock()

	check := func(c *Client) bool {
		c.mu.RLock()
		chCtx := c.channels[channel]
		c.mu.RUnlock()
		return c.checkPosition(node.config.ClientChannelPositionCheckDelay, channel, chCtx)
	}
	require.True(t, check(fresh))
	require.True(t, check(stale))
	require.Equal(t, 1, pauses.end())
	require.Eventually(t, func() bool { return !stale.IsSubscribed(channel) }, 5*time.Second, time.Millisecond)
	require.True(t, fresh.IsSubscribed(channel))
}

// Several subscribers of a quiet channel, and a publication while the position
// check of one of them reads the stream top. If the node received it, nobody
// lost anything and nobody is unsubscribed. If it was lost, everybody is.
func TestSharedPositionSyncSubscribersPublicationDuringCheck(t *testing.T) {
	t.Parallel()
	for _, lost := range []bool{false, true} {
		t.Run(fmt.Sprintf("lost_%v", lost), func(t *testing.T) {
			t.Parallel()
			node := defaultTestNodeT(t)
			node.config.GetChannelMediumOptions = func(string) ChannelMediumOptions {
				return ChannelMediumOptions{SharedPositionSync: true}
			}
			memoryBroker := node.broker.(*MemoryBroker)
			broker := &historyHookBroker{Broker: memoryBroker}
			node.config.GetBroker = func(string) (Broker, bool) { return broker, true }
			var insufficient atomic.Int64
			node.OnConnect(func(client *Client) {
				client.OnSubscribe(func(_ SubscribeEvent, cb SubscribeCallback) {
					cb(SubscribeReply{Options: SubscribeOptions{EnablePositioning: true}}, nil)
				})
				client.OnUnsubscribe(func(e UnsubscribeEvent) {
					if e.Code == UnsubscribeCodeInsufficient {
						insufficient.Add(1)
					}
				})
			})

			const channel = "test"
			const numClients = 10
			clients := make([]*Client, numClients)
			for i := range clients {
				clients[i] = newTestSubscribedClientV2(t, node, fmt.Sprintf("user%d", i), channel)
			}

			// The channel was quiet for longer than the check delay.
			later := func() time.Time { return time.Now().Add(2 * node.config.ClientChannelPositionCheckDelay) }
			node.mu.Lock()
			node.nowTimeGetter = later
			node.mu.Unlock()
			mu := node.mediumLock(channel)
			mu.Lock()
			node.mediumShard(channel)[channel].nowFn = later
			mu.Unlock()

			published := false
			broker.onHistory = func() {
				if published {
					return
				}
				published = true
				if lost {
					handler := memoryBroker.eventHandler
					memoryBroker.eventHandler = droppingEventHandler{}
					defer func() { memoryBroker.eventHandler = handler }()
				}
				_, err := node.Publish(channel, []byte(`{}`), WithHistory(10, time.Minute))
				require.NoError(t, err)
			}
			clients[0].updatePresence()
			require.True(t, published, "published during the check")

			if lost {
				require.Eventually(t, func() bool { return insufficient.Load() == numClients },
					5*time.Second, 5*time.Millisecond)
				return
			}
			for _, c := range clients[1:] {
				c.updatePresence()
			}
			require.Never(t, func() bool { return insufficient.Load() > 0 }, 200*time.Millisecond, 5*time.Millisecond)
			for _, c := range clients {
				c.mu.RLock()
				offset := c.channels[channel].streamPosition.Offset
				c.mu.RUnlock()
				require.Equal(t, uint64(1), offset)
			}
		})
	}
}
