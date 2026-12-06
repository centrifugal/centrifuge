package centrifuge

import (
	"container/heap"
	"context"
	"strings"
	"sync"
	"time"
)

// MemoryPresenceManager is builtin default PresenceManager which allows running
// Centrifuge-based server without any external storage. All data managed inside process
// memory.
//
// Join and leave messages are delivered to the local node only.
//
// With this PresenceManager you can only run single Centrifuge node. If you need to scale
// you should consider using another PresenceManager implementation instead – for example
// RedisPresenceManager.
//
// Running single node can be sufficient for many use cases especially when you
// need maximum performance and not too many online clients. Consider configuring
// your load balancer to have one backup Centrifuge node for HA in this case.
type MemoryPresenceManager struct {
	node         *Node
	config       MemoryPresenceManagerConfig
	presenceHub  *presenceHub
	eventHandler PresenceEventHandler
	// emitLocks order join/leave of a channel as decided: a decision and the
	// delivery of its join/leave happen under the channel's lock, so a leave
	// decided after a join is never delivered before it.
	emitLocks [numMemoryPresenceEmitLocks]sync.Mutex
}

const numMemoryPresenceEmitLocks = 64

var _ PresenceManager = (*MemoryPresenceManager)(nil)

// MemoryPresenceManagerConfig is a MemoryPresenceManager config.
type MemoryPresenceManagerConfig struct {
	// OrderedPresence when returns true turns on ordered presence for the
	// channel: entries get a join time and can be read ordered by it, see
	// PresenceOptions.Ordered and RedisPresenceManagerConfig.OrderedPresence.
	OrderedPresence func(channel string) bool
}

// NewMemoryPresenceManager initializes MemoryPresenceManager.
func NewMemoryPresenceManager(n *Node, c MemoryPresenceManagerConfig) (*MemoryPresenceManager, error) {
	return &MemoryPresenceManager{
		node:        n,
		config:      c,
		presenceHub: newPresenceHub(),
	}, nil
}

// RegisterEventHandler - see PresenceManager interface description.
func (m *MemoryPresenceManager) RegisterEventHandler(h PresenceEventHandler) error {
	m.eventHandler = h
	return nil
}

// Subscribe is noop here: join and leave are delivered locally.
func (m *MemoryPresenceManager) Subscribe(_ ...string) error {
	return nil
}

// Unsubscribe is noop here.
func (m *MemoryPresenceManager) Unsubscribe(_ ...string) error {
	return nil
}

// ordered tells whether the channel has ordered presence.
func (m *MemoryPresenceManager) ordered(ch string) bool {
	return m.config.OrderedPresence != nil && m.config.OrderedPresence(ch)
}

// AddPresence - see PresenceManager interface description.
func (m *MemoryPresenceManager) AddPresence(ctx context.Context, ch string, info *ClientInfo, opts AddPresenceOptions) (AddPresenceResult, error) {
	uid := info.ClientID
	ordered := m.ordered(ch)
	if opts.EmitJoin && !opts.SkipStore {
		if joinedAt, ok := m.presenceHub.updateIfPresent(ch, uid, info, ordered); ok {
			// A presence update of a present client: nothing to emit, so no
			// order to keep.
			return AddPresenceResult{JoinedAt: joinedAt}, nil
		}
	}
	if opts.EmitJoin && !opts.SkipStore {
		// Only a join decided by the store needs the order (see emitLocks):
		// an unconditional one is ordered by its caller.
		mu := &m.emitLocks[index(ch, numMemoryPresenceEmitLocks)]
		mu.Lock()
		defer mu.Unlock()
	}
	isNew := true
	var joinedAt int64
	if !opts.SkipStore {
		isNew, joinedAt = m.presenceHub.add(ch, uid, info, ordered)
	}
	if !opts.EmitJoin || !isNew || m.eventHandler == nil {
		return AddPresenceResult{JoinedAt: joinedAt}, nil
	}
	// Joined only when the handler delivered it (one publishing it elsewhere
	// may fail), as a Redis manager reports a published join.
	if err := m.eventHandler.HandleJoin(ch, info); err != nil {
		return AddPresenceResult{JoinedAt: joinedAt}, err
	}
	return AddPresenceResult{Joined: true, JoinedAt: joinedAt}, nil
}

// RemovePresence - see PresenceManager interface description.
func (m *MemoryPresenceManager) RemovePresence(ctx context.Context, ch string, info *ClientInfo, opts RemovePresenceOptions) (RemovePresenceResult, error) {
	if opts.EmitLeave && !opts.SkipStore {
		mu := &m.emitLocks[index(ch, numMemoryPresenceEmitLocks)]
		mu.Lock()
		defer mu.Unlock()
	}
	existed := true
	if !opts.SkipStore {
		existed = m.presenceHub.remove(ch, info.ClientID)
	}
	if !opts.EmitLeave || !existed || m.eventHandler == nil {
		return RemovePresenceResult{}, nil
	}
	if err := m.eventHandler.HandleLeave(ch, info); err != nil {
		return RemovePresenceResult{}, err
	}
	return RemovePresenceResult{Left: true}, nil
}

// memoryPresencePageCursorPrefix starts the cursor of an unordered page: the
// prefix tells it from an ordered one whatever the client IDs look like.
const memoryPresencePageCursorPrefix = "u:"

// Presence - see PresenceManager interface description. Pages are in client
// ID order, the cursor is the last client ID of the page (prefixed).
func (m *MemoryPresenceManager) Presence(ctx context.Context, ch string, opts PresenceOptions) (PresenceResult, error) {
	if opts.Ordered {
		if !m.ordered(ch) {
			return PresenceResult{}, ErrorBadRequest
		}
		var pos presencePosition
		if opts.Limit > 0 && opts.Cursor != "" {
			var ok bool
			if pos, ok = parseOrderedPresenceCursor(opts.Cursor); !ok {
				return PresenceResult{}, ErrorBadRequest
			}
		}
		entries, next := m.presenceHub.getOrdered(ch, pos, opts.Limit, opts.Reverse)
		var cursor string
		if next.clientID != "" {
			cursor = next.cursor()
		}
		return PresenceResult{Items: entries, Cursor: cursor}, nil
	}
	if opts.Limit > 0 {
		var after string
		if opts.Cursor != "" {
			var ok bool
			if after, ok = strings.CutPrefix(opts.Cursor, memoryPresencePageCursorPrefix); !ok {
				// The cursor of an ordered read, or not a cursor of ours.
				return PresenceResult{}, ErrorBadRequest
			}
		}
		entries, cursor := m.presenceHub.getPage(ch, after, opts.Limit)
		if cursor != "" {
			cursor = memoryPresencePageCursorPrefix + cursor
		}
		return PresenceResult{Items: entries, Cursor: cursor}, nil
	}
	return PresenceResult{Items: m.presenceHub.get(ch)}, nil
}

// PresenceStats - see PresenceManager interface description.
func (m *MemoryPresenceManager) PresenceStats(ctx context.Context, ch string) (PresenceStats, error) {
	return m.presenceHub.getStats(ch)
}

// Close is noop for now.
func (m *MemoryPresenceManager) Close(_ context.Context) error {
	return nil
}

type presenceHub struct {
	sync.RWMutex
	presence map[string]map[string]*ClientInfo
	// joined holds the join times (Unix ms) of entries in channels with
	// ordered presence.
	joined map[string]map[string]int64
	// now is time.Now, set by tests.
	now func() time.Time
}

func newPresenceHub() *presenceHub {
	return &presenceHub{
		presence: make(map[string]map[string]*ClientInfo),
		joined:   make(map[string]map[string]int64),
		now:      time.Now,
	}
}

// add reports whether the client was not present, and its join time (0 if
// not ordered).
func (h *presenceHub) add(ch string, uid string, info *ClientInfo, ordered bool) (bool, int64) {
	h.Lock()
	defer h.Unlock()

	_, ok := h.presence[ch]
	if !ok {
		h.presence[ch] = make(map[string]*ClientInfo)
	}
	_, existed := h.presence[ch][uid]
	h.presence[ch][uid] = info
	return !existed, h.stamp(ch, uid, !existed, ordered)
}

// stamp sets the join time of an entry when it is created, or when it has
// none (ordering turned on after it was created), and returns it. Called with
// the lock held.
func (h *presenceHub) stamp(ch string, uid string, created bool, ordered bool) int64 {
	if !ordered {
		return 0
	}
	times, ok := h.joined[ch]
	if !ok {
		times = make(map[string]int64)
		h.joined[ch] = times
	}
	if t, ok := times[uid]; ok && !created {
		return t
	}
	t := h.now().UnixMilli()
	times[uid] = t
	return t
}

// updateIfPresent updates the client's info if it is present, and reports
// its join time (0 if not ordered) and whether it was.
func (h *presenceHub) updateIfPresent(ch string, uid string, info *ClientInfo, ordered bool) (int64, bool) {
	h.Lock()
	defer h.Unlock()
	clients, ok := h.presence[ch]
	if !ok {
		return 0, false
	}
	if _, ok := clients[uid]; !ok {
		return 0, false
	}
	clients[uid] = info
	return h.stamp(ch, uid, false, ordered), true
}

// remove reports whether the client was present.
func (h *presenceHub) remove(ch string, uid string) bool {
	h.Lock()
	defer h.Unlock()

	if _, ok := h.presence[ch]; !ok {
		return false
	}
	if _, ok := h.presence[ch][uid]; !ok {
		return false
	}

	delete(h.presence[ch], uid)
	if times, ok := h.joined[ch]; ok {
		delete(times, uid)
	}

	// clean up map if needed
	if len(h.presence[ch]) == 0 {
		delete(h.presence, ch)
		delete(h.joined, ch)
	}

	return true
}

func (h *presenceHub) get(ch string) []PresenceItem {
	h.RLock()
	defer h.RUnlock()

	presence, ok := h.presence[ch]
	if !ok {
		return nil
	}

	entries := make([]PresenceItem, 0, len(presence))
	for _, v := range presence {
		entries = append(entries, PresenceItem{Info: v})
	}
	return entries
}

// getPage returns the limit smallest client IDs after cursor (in no order
// within the page), and
// the cursor of the next page ("" if there is none).
func (h *presenceHub) getPage(ch string, cursor string, limit int) ([]PresenceItem, string) {
	h.RLock()
	defer h.RUnlock()
	return presencePage(h.presence[ch], cursor, limit)
}

// presencePage selects the limit smallest client IDs after cursor with a
// bounded max-heap: O(N log limit) per page, no ordered index to maintain.
func presencePage(presence map[string]*ClientInfo, cursor string, limit int) ([]PresenceItem, string) {
	if len(presence) == 0 {
		return nil, ""
	}
	h := make(stringMaxHeap, 0, min(limit, len(presence)))
	more := false
	for id := range presence {
		if id <= cursor && cursor != "" {
			continue
		}
		if len(h) < limit {
			heap.Push(&h, id)
			continue
		}
		more = true
		if id < h[0] {
			h[0] = id
			heap.Fix(&h, 0)
		}
	}
	page := make([]PresenceItem, 0, len(h))
	last := ""
	for _, id := range h {
		page = append(page, PresenceItem{Info: presence[id]})
		if id > last {
			last = id
		}
	}
	if !more {
		return page, ""
	}
	return page, last
}

// getOrdered returns up to limit entries (all with limit <= 0) after pos in
// join time order (newest first with reverse), and the position to continue
// from (empty if nothing is left). Entries without a join time (created
// before ordering was turned on, not refreshed since) are left out.
func (h *presenceHub) getOrdered(ch string, pos presencePosition, limit int, reverse bool) ([]PresenceItem, presencePosition) {
	h.RLock()
	defer h.RUnlock()
	presence := h.presence[ch]
	times := h.joined[ch]
	if len(presence) == 0 || len(times) == 0 {
		return nil, presencePosition{}
	}
	// first tells whether a comes before b in the read's order.
	first := func(a, b presencePosition) bool {
		return a.joinedAt < b.joinedAt || a.joinedAt == b.joinedAt && a.clientID < b.clientID
	}
	if reverse {
		first = func(a, b presencePosition) bool {
			return a.joinedAt > b.joinedAt || a.joinedAt == b.joinedAt && a.clientID > b.clientID
		}
	}
	// A bounded heap whose top is the last of the limit first entries:
	// O(N log limit) per page, no ordered index to maintain.
	sel := &positionHeap{before: first}
	more := false
	for id, t := range times {
		if _, ok := presence[id]; !ok {
			continue
		}
		p := presencePosition{joinedAt: t, clientID: id}
		if pos.clientID != "" && !pos.after(t, id, reverse) {
			continue
		}
		if limit <= 0 || sel.Len() < limit {
			heap.Push(sel, p)
			continue
		}
		more = true
		if first(p, sel.items[0]) {
			sel.items[0] = p
			heap.Fix(sel, 0)
		}
	}
	page := make([]presencePosition, sel.Len())
	for i := len(page) - 1; i >= 0; i-- {
		page[i] = heap.Pop(sel).(presencePosition)
	}
	entries := make([]PresenceItem, len(page))
	for i, p := range page {
		entries[i] = PresenceItem{Info: presence[p.clientID], JoinedAt: p.joinedAt}
	}
	if !more {
		return entries, presencePosition{}
	}
	return entries, page[len(page)-1]
}

// positionHeap is a heap of positions whose top is the last in the read's
// order (before tells the order).
type positionHeap struct {
	items  []presencePosition
	before func(a, b presencePosition) bool
}

func (h *positionHeap) Len() int           { return len(h.items) }
func (h *positionHeap) Less(i, j int) bool { return h.before(h.items[j], h.items[i]) }
func (h *positionHeap) Swap(i, j int)      { h.items[i], h.items[j] = h.items[j], h.items[i] }
func (h *positionHeap) Push(x any)         { h.items = append(h.items, x.(presencePosition)) }
func (h *positionHeap) Pop() any {
	old := h.items
	x := old[len(old)-1]
	h.items = old[:len(old)-1]
	return x
}

type stringMaxHeap []string

func (h stringMaxHeap) Len() int           { return len(h) }
func (h stringMaxHeap) Less(i, j int) bool { return h[i] > h[j] }
func (h stringMaxHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *stringMaxHeap) Push(x any)        { *h = append(*h, x.(string)) }
func (h *stringMaxHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

func (h *presenceHub) getStats(ch string) (PresenceStats, error) {
	h.RLock()
	defer h.RUnlock()

	presence, ok := h.presence[ch]
	if !ok {
		// return empty map
		return PresenceStats{}, nil
	}

	numClients := len(presence)
	numUsers := 0
	uniqueUsers := map[string]struct{}{}

	for _, info := range presence {
		userID := info.UserID
		if _, ok := uniqueUsers[userID]; !ok {
			uniqueUsers[userID] = struct{}{}
			numUsers++
		}
	}

	return PresenceStats{
		NumClients: numClients,
		NumUsers:   numUsers,
	}, nil
}
