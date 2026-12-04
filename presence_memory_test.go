package centrifuge

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"testing"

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
	_, err := m.AddPresence("channel", "uid", &ClientInfo{ClientID: "uid"}, AddPresenceOptions{})
	require.NoError(t, err)
	p, err := presenceAll(m, "channel")
	require.NoError(t, err)
	require.Equal(t, 1, len(p))
	_, err = m.RemovePresence("channel", &ClientInfo{ClientID: "uid"}, RemovePresenceOptions{})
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

func TestMemoryPresenceManager_JoinLeave(t *testing.T) {
	t.Parallel()
	m := testMemoryPresenceManager(t)
	defer func() { _ = m.node.Shutdown(context.Background()) }()

	// No handler yet: nothing delivered, nothing fails.
	res, err := m.AddPresence("ch", "c0", &ClientInfo{ClientID: "c0"}, AddPresenceOptions{EmitJoin: true})
	require.NoError(t, err)
	require.False(t, res.Joined)

	h := &recordingPresenceHandler{}
	require.NoError(t, m.RegisterEventHandler(h))
	info := &ClientInfo{ClientID: "c1", UserID: "u1"}

	res, err = m.AddPresence("ch", "c1", info, AddPresenceOptions{EmitJoin: true})
	require.NoError(t, err)
	require.True(t, res.Joined)
	// A touch of a present client publishes nothing.
	res, err = m.AddPresence("ch", "c1", info, AddPresenceOptions{EmitJoin: true})
	require.NoError(t, err)
	require.False(t, res.Joined)
	// Without EmitJoin nothing either.
	_, err = m.AddPresence("ch", "c2", &ClientInfo{ClientID: "c2"}, AddPresenceOptions{})
	require.NoError(t, err)

	rres, err := m.RemovePresence("ch", info, RemovePresenceOptions{EmitLeave: true})
	require.NoError(t, err)
	require.True(t, rres.Left)
	// Not present any more: no leave.
	rres, err = m.RemovePresence("ch", info, RemovePresenceOptions{EmitLeave: true})
	require.NoError(t, err)
	require.False(t, rres.Left)

	// Join/leave without presence: unconditional, nothing stored.
	jo := &ClientInfo{ClientID: "j1"}
	for i := 0; i < 2; i++ {
		res, err = m.AddPresence("ch", "j1", jo, AddPresenceOptions{EmitJoin: true, SkipStore: true})
		require.NoError(t, err)
		require.True(t, res.Joined)
	}
	rres, err = m.RemovePresence("ch", jo, RemovePresenceOptions{EmitLeave: true, SkipStore: true})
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

	_ = h.add(testCh1, uid, info)
	require.Equal(t, 1, len(h.presence))

	_ = h.add(testCh2, uid, info)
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
	p, err := h.get(testCh1)
	require.NoError(t, err)
	require.Equal(t, 0, len(p))

	p, err = h.get(testCh2)
	require.NoError(t, err)
	require.Equal(t, 1, len(p))
}

func BenchmarkMemoryAddPresence_OneChannel(b *testing.B) {
	e := testMemoryPresenceManager(b)
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := e.AddPresence("channel", "uid", &ClientInfo{}, AddPresenceOptions{})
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
			_, err := e.AddPresence("channel", "uid", &ClientInfo{}, AddPresenceOptions{})
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkMemoryPresence_OneChannel(b *testing.B) {
	e := testMemoryPresenceManager(b)
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	_, _ = e.AddPresence("channel", "uid", &ClientInfo{}, AddPresenceOptions{})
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

	_, _ = e.AddPresence("channel", "uid", &ClientInfo{}, AddPresenceOptions{})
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
		res, err := m.Presence(ch, PresenceOptions{Cursor: cursor, Limit: limit})
		require.NoError(t, err)
		require.LessOrEqual(t, len(res.Presence), limit)
		page := make([]string, 0, len(res.Presence))
		for id, info := range res.Presence {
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
		require.Equal(t, page[len(page)-1], res.Cursor)
		cursor = res.Cursor
		if onPage != nil {
			onPage()
		}
	}
}

func TestMemoryPresenceManagerPages(t *testing.T) {
	m := testMemoryPresenceManager(t)

	res, err := m.Presence("ch", PresenceOptions{Limit: 10})
	require.NoError(t, err)
	require.Empty(t, res.Presence)
	require.Empty(t, res.Cursor)

	const n = 1000
	for i := 0; i < n; i++ {
		id := "c" + strconv.Itoa(i)
		require.NoError(t, testAddPresence(m, "ch", id, &ClientInfo{ClientID: id}))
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
		require.NoError(t, testAddPresence(m, "ch", newID, &ClientInfo{ClientID: newID}))
	})
	for i := 0; i < n; i++ {
		id := "c" + strconv.Itoa(i)
		if !removed[id] {
			require.Contains(t, all, id)
		}
	}
}
