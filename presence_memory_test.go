package centrifuge

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func testMemoryPresenceManager(t testing.TB) *MemoryPresenceManager {
	n, _ := New(Config{
		LogLevel:   LogLevelDebug,
		LogHandler: func(entry LogEntry) {},
	})
	require.NoError(t, n.Run())
	m, _ := NewMemoryPresenceManager(n, MemoryPresenceManagerConfig{})
	return m
}

func TestNewMemoryPresenceManager_RemovePresence(t *testing.T) {
	m := testMemoryPresenceManager(t)
	defer func() { _ = m.node.Shutdown(context.Background()) }()

	require.NotEqual(t, nil, m.presenceHub)
	_, err := m.AddPresence(context.Background(), "channel", &ClientInfo{ClientID: "uid"}, AddPresenceOptions{})
	require.NoError(t, err)
	p, err := presenceAll(m, "channel")
	require.NoError(t, err)
	require.Equal(t, 1, len(p))
	_, err = m.RemovePresence(context.Background(), "channel", &ClientInfo{ClientID: "uid"}, RemovePresenceOptions{})
	require.NoError(t, err)
	p, err = presenceAll(m, "channel")
	require.NoError(t, err)
	require.Equal(t, 0, len(p))
}

// recordingPresenceHandler records join/leave a PresenceManager delivers.
type recordingPresenceHandler struct {
	mu     sync.Mutex
	events []string
}

func (h *recordingPresenceHandler) HandleJoin(ch string, info *ClientInfo) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.events = append(h.events, "join:"+ch+":"+info.ClientID)
	return nil
}

func (h *recordingPresenceHandler) HandleLeave(ch string, info *ClientInfo) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.events = append(h.events, "leave:"+ch+":"+info.ClientID)
	return nil
}

func (h *recordingPresenceHandler) get() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.events...)
}

// failingPresenceHandler fails every delivery, as a handler publishing join and
// leave elsewhere may.
type failingPresenceHandler struct{}

func (failingPresenceHandler) HandleJoin(string, *ClientInfo) error  { return errors.New("boom") }
func (failingPresenceHandler) HandleLeave(string, *ClientInfo) error { return errors.New("boom") }

// A join or leave the handler failed to deliver is not reported as published,
// but the presence change stays.
func TestMemoryPresenceManager_JoinLeaveHandlerError(t *testing.T) {
	t.Parallel()
	m := testMemoryPresenceManager(t)
	defer func() { _ = m.node.Shutdown(context.Background()) }()
	require.NoError(t, m.RegisterEventHandler(failingPresenceHandler{}))
	info := &ClientInfo{ClientID: "c1"}
	res, err := m.AddPresence(context.Background(), "ch", info, AddPresenceOptions{EmitJoin: true})
	require.Error(t, err)
	require.False(t, res.Joined)
	p, err := presenceAll(m, "ch")
	require.NoError(t, err)
	require.Len(t, p, 1)
	rres, err := m.RemovePresence(context.Background(), "ch", info, RemovePresenceOptions{EmitLeave: true})
	require.Error(t, err)
	require.False(t, rres.Left)
}

func TestMemoryPresenceManager_JoinLeave(t *testing.T) {
	t.Parallel()
	m := testMemoryPresenceManager(t)
	defer func() { _ = m.node.Shutdown(context.Background()) }()

	// No handler yet: nothing delivered, nothing fails.
	res, err := m.AddPresence(context.Background(), "ch", &ClientInfo{ClientID: "c0"}, AddPresenceOptions{EmitJoin: true})
	require.NoError(t, err)
	require.False(t, res.Joined)

	h := &recordingPresenceHandler{}
	require.NoError(t, m.RegisterEventHandler(h))
	info := &ClientInfo{ClientID: "c1", UserID: "u1"}

	res, err = m.AddPresence(context.Background(), "ch", info, AddPresenceOptions{EmitJoin: true})
	require.NoError(t, err)
	require.True(t, res.Joined)
	// A touch of a present client publishes nothing.
	res, err = m.AddPresence(context.Background(), "ch", info, AddPresenceOptions{EmitJoin: true})
	require.NoError(t, err)
	require.False(t, res.Joined)
	// Without EmitJoin nothing either.
	_, err = m.AddPresence(context.Background(), "ch", &ClientInfo{ClientID: "c2"}, AddPresenceOptions{})
	require.NoError(t, err)

	rres, err := m.RemovePresence(context.Background(), "ch", info, RemovePresenceOptions{EmitLeave: true})
	require.NoError(t, err)
	require.True(t, rres.Left)
	// Not present any more: no leave.
	rres, err = m.RemovePresence(context.Background(), "ch", info, RemovePresenceOptions{EmitLeave: true})
	require.NoError(t, err)
	require.False(t, rres.Left)

	// Join/leave without presence: unconditional, nothing stored.
	jo := &ClientInfo{ClientID: "j1"}
	for i := 0; i < 2; i++ {
		res, err = m.AddPresence(context.Background(), "ch", jo, AddPresenceOptions{EmitJoin: true, SkipStore: true})
		require.NoError(t, err)
		require.True(t, res.Joined)
	}
	rres, err = m.RemovePresence(context.Background(), "ch", jo, RemovePresenceOptions{EmitLeave: true, SkipStore: true})
	require.NoError(t, err)
	require.True(t, rres.Left)
	p, err := presenceAll(m, "ch")
	require.NoError(t, err)
	require.Len(t, p, 2) // c0, c2.

	require.Equal(t, []string{"join:ch:c1", "leave:ch:c1", "join:ch:j1", "join:ch:j1", "leave:ch:j1"}, h.get())
}

func TestMemoryPresenceHub(t *testing.T) {
	h := newPresenceHub()
	require.Equal(t, 0, len(h.presence))

	testCh1 := "channel1"
	testCh2 := "channel2"
	uid := "uid"

	info := &ClientInfo{
		UserID:   "user",
		ClientID: "client",
	}

	_, _ = h.add(testCh1, uid, info, false)
	require.Equal(t, 1, len(h.presence))

	_, _ = h.add(testCh2, uid, info, false)
	require.Equal(t, 2, len(h.presence))

	stats, err := h.getStats(testCh1)
	require.NoError(t, err)
	require.Equal(t, 1, stats.NumClients)
	require.Equal(t, 1, stats.NumUsers)

	// stats for unknown channel must not fail.
	stats, err = h.getStats("unknown_channel")
	require.NoError(t, err)
	require.Equal(t, 0, stats.NumClients)
	require.Equal(t, 0, stats.NumUsers)

	// remove non existing client ID.
	require.False(t, h.remove(testCh1, "unknown_client_id"))

	// valid remove.
	require.True(t, h.remove(testCh1, uid))

	// remove non existing channel.
	require.False(t, h.remove(testCh1, uid))

	require.Equal(t, 1, len(h.presence))
	require.Empty(t, h.get(testCh1))
	require.Len(t, h.get(testCh2), 1)
}

func BenchmarkMemoryAddPresence_OneChannel(b *testing.B) {
	e := testMemoryPresenceManager(b)
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := e.AddPresence(context.Background(), "channel", &ClientInfo{ClientID: "uid"}, AddPresenceOptions{})
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMemoryAddPresence_OneChannel_Parallel(b *testing.B) {
	e := testMemoryPresenceManager(b)
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	b.ResetTimer()
	b.SetParallelism(getBenchParallelism())
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, err := e.AddPresence(context.Background(), "channel", &ClientInfo{ClientID: "uid"}, AddPresenceOptions{})
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkMemoryPresence_OneChannel(b *testing.B) {
	e := testMemoryPresenceManager(b)
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	_, _ = e.AddPresence(context.Background(), "channel", &ClientInfo{ClientID: "uid"}, AddPresenceOptions{})
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := presenceAll(e, "channel")
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMemoryPresence_OneChannel_Parallel(b *testing.B) {
	e := testMemoryPresenceManager(b)
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	_, _ = e.AddPresence(context.Background(), "channel", &ClientInfo{ClientID: "uid"}, AddPresenceOptions{})
	b.SetParallelism(getBenchParallelism())
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, err := presenceAll(e, "channel")
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func memoryPresencePages(t *testing.T, m *MemoryPresenceManager, ch string, limit int, onPage func()) ([]string, map[string]*ClientInfo) {
	var order []string
	all := map[string]*ClientInfo{}
	cursor := ""
	for {
		res, err := m.Presence(context.Background(), ch, PresenceOptions{Cursor: cursor, Limit: limit})
		require.NoError(t, err)
		require.LessOrEqual(t, len(presenceByClient(res)), limit)
		page := make([]string, 0, len(presenceByClient(res)))
		for id, info := range presenceByClient(res) {
			_, dup := all[id]
			require.False(t, dup, id)
			all[id] = info
			page = append(page, id)
		}
		slices.Sort(page)
		order = append(order, page...)
		if res.Cursor == "" {
			return order, all
		}
		require.Equal(t, memoryPresencePageCursorPrefix+page[len(page)-1], res.Cursor)
		cursor = res.Cursor
		if onPage != nil {
			onPage()
		}
	}
}

func TestMemoryPresenceManagerPages(t *testing.T) {
	m := testMemoryPresenceManager(t)

	res, err := m.Presence(context.Background(), "ch", PresenceOptions{Limit: 10})
	require.NoError(t, err)
	require.Empty(t, presenceByClient(res))
	require.Empty(t, res.Cursor)

	const n = 1000
	for i := 0; i < n; i++ {
		id := "c" + strconv.Itoa(i)
		require.NoError(t, testAddPresence(m, "ch", &ClientInfo{ClientID: id}))
	}
	for _, limit := range []int{1, 7, 100, n, n + 1} {
		order, all := memoryPresencePages(t, m, "ch", limit, nil)
		require.Len(t, all, n)
		require.True(t, slices.IsSorted(order), "pages in client ID order")
	}

	// Changes during the pagination: the cursor client leaving does not
	// break it, clients present all along are returned once.
	removed := map[string]bool{}
	added := 0
	_, all := memoryPresencePages(t, m, "ch", 50, func() {
		id := "c" + strconv.Itoa(len(removed)*37)
		removed[id] = true
		require.NoError(t, testRemovePresence(m, "ch", id, ""))
		newID := "z" + strconv.Itoa(added)
		added++
		require.NoError(t, testAddPresence(m, "ch", &ClientInfo{ClientID: newID}))
	})
	for i := 0; i < n; i++ {
		id := "c" + strconv.Itoa(i)
		if !removed[id] {
			require.Contains(t, all, id)
		}
	}
}

func newOrderedMemoryPresenceManager(t *testing.T, ordered func(string) bool) (*MemoryPresenceManager, *atomic.Int64) {
	t.Helper()
	m, err := NewMemoryPresenceManager(defaultTestNodeT(t), MemoryPresenceManagerConfig{OrderedPresence: ordered})
	require.NoError(t, err)
	var clock atomic.Int64
	clock.Store(1_000_000)
	m.presenceHub.now = func() time.Time { return time.UnixMilli(clock.Load()) }
	return m, &clock
}

func memoryOrderedPages(t *testing.T, m *MemoryPresenceManager, ch string, limit int, reverse bool) ([]PresenceItem, []int) {
	t.Helper()
	var all []PresenceItem
	var sizes []int
	cursor := ""
	for {
		res, err := m.Presence(context.Background(), ch, PresenceOptions{Ordered: true, Reverse: reverse, Limit: limit, Cursor: cursor})
		require.NoError(t, err)
		for _, e := range res.Items {
			require.Positive(t, e.JoinedAt, "an ordered read carries join times")
		}
		all = append(all, res.Items...)
		sizes = append(sizes, len(res.Items))
		if res.Cursor == "" {
			return all, sizes
		}
		cursor = res.Cursor
		require.Less(t, len(sizes), 1000)
	}
}

// Ordered pages in memory: by (join time, client ID) both ways, exact,
// stable while members come and go; join times kept by refreshes.
func TestMemoryPresenceOrdered(t *testing.T) {
	m, clock := newOrderedMemoryPresenceManager(t, func(string) bool { return true })
	const ch = "room"
	add := func(id string) AddPresenceResult {
		res, err := m.AddPresence(context.Background(), ch, &ClientInfo{ClientID: id}, AddPresenceOptions{EmitJoin: true})
		require.NoError(t, err)
		return res
	}
	// Join times 1000000..1000009, two clients per millisecond, IDs against
	// the join order within a millisecond.
	var expected []string
	for i := 0; i < 10; i++ {
		clock.Store(1_000_000 + int64(i))
		b, a := "b"+strconv.Itoa(i), "a"+strconv.Itoa(i)
		require.Equal(t, clock.Load(), add(b).JoinedAt)
		require.Equal(t, clock.Load(), add(a).JoinedAt)
		expected = append(expected, a, b)
	}
	clock.Add(100)
	res := add("a3") // a refresh keeps the join time.
	require.False(t, res.Joined)
	require.EqualValues(t, 1_000_003, res.JoinedAt)

	all, sizes := memoryOrderedPages(t, m, ch, 3, false)
	require.Equal(t, expected, presenceEntryIDs(all))
	require.Equal(t, []int{3, 3, 3, 3, 3, 3, 2}, sizes)
	require.EqualValues(t, 1_000_000, all[0].JoinedAt)
	desc, _ := memoryOrderedPages(t, m, ch, 4, true)
	reversed := slices.Clone(expected)
	slices.Reverse(reversed)
	require.Equal(t, reversed, presenceEntryIDs(desc))
	full, err := m.Presence(context.Background(), ch, PresenceOptions{Ordered: true})
	require.NoError(t, err)
	require.Equal(t, expected, presenceEntryIDs(full.Items))
	require.Empty(t, full.Cursor)

	// Stable: the member at the position leaves, one ahead leaves, one joins.
	page, err := m.Presence(context.Background(), ch, PresenceOptions{Ordered: true, Limit: 4})
	require.NoError(t, err)
	require.Equal(t, expected[:4], presenceEntryIDs(page.Items))
	_, err = m.RemovePresence(context.Background(), ch, &ClientInfo{ClientID: expected[3]}, RemovePresenceOptions{})
	require.NoError(t, err)
	_, err = m.RemovePresence(context.Background(), ch, &ClientInfo{ClientID: expected[5]}, RemovePresenceOptions{})
	require.NoError(t, err)
	add("z")
	page, err = m.Presence(context.Background(), ch, PresenceOptions{Ordered: true, Limit: 100, Cursor: page.Cursor})
	require.NoError(t, err)
	rest := append(append([]string{expected[4]}, expected[6:]...), "z")
	require.Equal(t, rest, presenceEntryIDs(page.Items))
	require.Empty(t, page.Cursor)

	// Removed and added again: a new join time.
	clock.Add(1)
	require.Equal(t, clock.Load(), add(expected[3]).JoinedAt)

	// Bad cursors.
	for _, cursor := range []string{"c1", "o:", "o:1", "o:x:c1"} {
		_, err = m.Presence(context.Background(), ch, PresenceOptions{Ordered: true, Limit: 1, Cursor: cursor})
		require.ErrorIs(t, err, ErrorBadRequest, cursor)
	}
	_, err = m.Presence(context.Background(), ch, PresenceOptions{Limit: 1, Cursor: "o:1:a0"})
	require.ErrorIs(t, err, ErrorBadRequest, "an ordered cursor in an unordered read")
	_, err = m.Presence(context.Background(), ch, PresenceOptions{Limit: 1, Cursor: "c1"})
	require.ErrorIs(t, err, ErrorBadRequest, "not a cursor of an unordered read")
	unordered, err := m.Presence(context.Background(), ch, PresenceOptions{Limit: 1})
	require.NoError(t, err)
	require.NotEmpty(t, unordered.Cursor)
	_, err = m.Presence(context.Background(), ch, PresenceOptions{Ordered: true, Limit: 1, Cursor: unordered.Cursor})
	require.ErrorIs(t, err, ErrorBadRequest, "an unordered cursor in an ordered read")
	res2, err := m.Presence(context.Background(), "empty", PresenceOptions{Ordered: true, Limit: 2})
	require.NoError(t, err)
	require.Empty(t, res2.Items)
	require.Empty(t, res2.Cursor)
}

// Turning ordering on: members get a join time at their next add, ordered
// reads leave them out until then; ordered reads of channels without
// ordering are bad requests; SkipStore adds never get a join time.
func TestMemoryPresenceOrderedTurnedOn(t *testing.T) {
	var on atomic.Bool
	m, clock := newOrderedMemoryPresenceManager(t, func(string) bool { return on.Load() })
	const ch = "room"
	for _, id := range []string{"c1", "c2"} {
		res, err := m.AddPresence(context.Background(), ch, &ClientInfo{ClientID: id}, AddPresenceOptions{EmitJoin: true})
		require.NoError(t, err)
		require.Zero(t, res.JoinedAt)
	}
	_, err := m.Presence(context.Background(), ch, PresenceOptions{Ordered: true})
	require.ErrorIs(t, err, ErrorBadRequest)

	on.Store(true)
	res, err := m.Presence(context.Background(), ch, PresenceOptions{Ordered: true})
	require.NoError(t, err)
	require.Empty(t, res.Items)
	clock.Add(5)
	add, err := m.AddPresence(context.Background(), ch, &ClientInfo{ClientID: "c2"}, AddPresenceOptions{})
	require.NoError(t, err)
	require.Equal(t, clock.Load(), add.JoinedAt)
	res, err = m.Presence(context.Background(), ch, PresenceOptions{Ordered: true, Limit: 10})
	require.NoError(t, err)
	require.Equal(t, []string{"c2"}, presenceEntryIDs(res.Items))
	require.Equal(t, clock.Load(), res.Items[0].JoinedAt)

	add, err = m.AddPresence(context.Background(), ch, &ClientInfo{ClientID: "c3"}, AddPresenceOptions{EmitJoin: true, SkipStore: true})
	require.NoError(t, err)
	require.Zero(t, add.JoinedAt)

	// Removals take the join times with them.
	_, err = m.RemovePresence(context.Background(), ch, &ClientInfo{ClientID: "c2"}, RemovePresenceOptions{})
	require.NoError(t, err)
	require.NotContains(t, m.presenceHub.joined[ch], "c2")
	_, err = m.RemovePresence(context.Background(), ch, &ClientInfo{ClientID: "c1"}, RemovePresenceOptions{})
	require.NoError(t, err)
	require.Empty(t, m.presenceHub.joined)
}

// Removals take the join time also while ordering is off: turned on again, a
// client which left and came back meanwhile gets a new one (as in Redis, see
// TestRedisPresenceOrderedTurnedOff).
func TestMemoryPresenceOrderedTurnedOff(t *testing.T) {
	var on atomic.Bool
	on.Store(true)
	m, clock := newOrderedMemoryPresenceManager(t, func(string) bool { return on.Load() })
	const ch = "room"
	c1, c2 := &ClientInfo{ClientID: "c1"}, &ClientInfo{ClientID: "c2"}
	for _, info := range []*ClientInfo{c1, c2} {
		_, err := m.AddPresence(context.Background(), ch, info, AddPresenceOptions{})
		require.NoError(t, err)
	}
	joined := clock.Load()

	on.Store(false)
	_, err := m.RemovePresence(context.Background(), ch, c1, RemovePresenceOptions{})
	require.NoError(t, err)
	_, err = m.AddPresence(context.Background(), ch, c1, AddPresenceOptions{})
	require.NoError(t, err)

	on.Store(true)
	clock.Add(5)
	add, err := m.AddPresence(context.Background(), ch, c1, AddPresenceOptions{})
	require.NoError(t, err)
	require.Equal(t, clock.Load(), add.JoinedAt, "a new join time")
	add, err = m.AddPresence(context.Background(), ch, c2, AddPresenceOptions{})
	require.NoError(t, err)
	require.Equal(t, joined, add.JoinedAt, "kept while ordering was off")
	res, err := m.Presence(context.Background(), ch, PresenceOptions{Ordered: true})
	require.NoError(t, err)
	require.Equal(t, []string{"c2", "c1"}, presenceEntryIDs(res.Items))
}
