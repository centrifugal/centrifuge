package centrifuge

import (
	"container/heap"
	"context"
	"sync"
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
type MemoryPresenceManagerConfig struct{}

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

// AddPresence - see PresenceManager interface description.
func (m *MemoryPresenceManager) AddPresence(ch string, uid string, info *ClientInfo, opts AddPresenceOptions) (AddPresenceResult, error) {
	if opts.EmitJoin && !opts.SkipStore && m.presenceHub.updateIfPresent(ch, uid, info) {
		// A presence update of a present client: nothing to emit, so no
		// order to keep.
		return AddPresenceResult{}, nil
	}
	if opts.EmitJoin && !opts.SkipStore {
		// Only a join decided by the store needs the order (see emitLocks):
		// an unconditional one is ordered by its caller.
		mu := &m.emitLocks[index(ch, numMemoryPresenceEmitLocks)]
		mu.Lock()
		defer mu.Unlock()
	}
	isNew := true
	if !opts.SkipStore {
		isNew = m.presenceHub.add(ch, uid, info)
	}
	if !opts.EmitJoin || !isNew || m.eventHandler == nil {
		return AddPresenceResult{}, nil
	}
	return AddPresenceResult{Joined: true}, m.eventHandler.HandleJoin(ch, info)
}

// RemovePresence - see PresenceManager interface description.
func (m *MemoryPresenceManager) RemovePresence(ch string, info *ClientInfo, opts RemovePresenceOptions) (RemovePresenceResult, error) {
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
	return RemovePresenceResult{Left: true}, m.eventHandler.HandleLeave(ch, info)
}

// Presence - see PresenceManager interface description. Pages are in client
// ID order, the cursor is the last client ID of the page.
func (m *MemoryPresenceManager) Presence(ch string, opts PresenceOptions) (PresenceResult, error) {
	if opts.Limit > 0 {
		presence, cursor := m.presenceHub.getPage(ch, opts.Cursor, opts.Limit)
		return PresenceResult{Presence: presence, Cursor: cursor}, nil
	}
	presence, err := m.presenceHub.get(ch)
	return PresenceResult{Presence: presence}, err
}

// PresenceStats - see PresenceManager interface description.
func (m *MemoryPresenceManager) PresenceStats(ch string) (PresenceStats, error) {
	return m.presenceHub.getStats(ch)
}

// Close is noop for now.
func (m *MemoryPresenceManager) Close(_ context.Context) error {
	return nil
}

type presenceHub struct {
	sync.RWMutex
	presence map[string]map[string]*ClientInfo
}

func newPresenceHub() *presenceHub {
	return &presenceHub{
		presence: make(map[string]map[string]*ClientInfo),
	}
}

// add reports whether the client was not present.
func (h *presenceHub) add(ch string, uid string, info *ClientInfo) bool {
	h.Lock()
	defer h.Unlock()

	_, ok := h.presence[ch]
	if !ok {
		h.presence[ch] = make(map[string]*ClientInfo)
	}
	_, existed := h.presence[ch][uid]
	h.presence[ch][uid] = info
	return !existed
}

// updateIfPresent updates the client's info if it is present, and reports
// whether it was.
func (h *presenceHub) updateIfPresent(ch string, uid string, info *ClientInfo) bool {
	h.Lock()
	defer h.Unlock()
	clients, ok := h.presence[ch]
	if !ok {
		return false
	}
	if _, ok := clients[uid]; !ok {
		return false
	}
	clients[uid] = info
	return true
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

	// clean up map if needed
	if len(h.presence[ch]) == 0 {
		delete(h.presence, ch)
	}

	return true
}

func (h *presenceHub) get(ch string) (map[string]*ClientInfo, error) {
	h.RLock()
	defer h.RUnlock()

	presence, ok := h.presence[ch]
	if !ok {
		// return empty map
		return nil, nil
	}

	data := make(map[string]*ClientInfo, len(presence))
	for k, v := range presence {
		data[k] = v
	}
	return data, nil
}

// getPage returns up to limit clients with IDs after cursor, in ID order, and
// the cursor of the next page ("" if there is none).
func (h *presenceHub) getPage(ch string, cursor string, limit int) (map[string]*ClientInfo, string) {
	h.RLock()
	defer h.RUnlock()
	return presencePage(h.presence[ch], cursor, limit)
}

// presencePage selects the limit smallest client IDs after cursor with a
// bounded max-heap: O(N log limit) per page, no ordered index to maintain.
func presencePage(presence map[string]*ClientInfo, cursor string, limit int) (map[string]*ClientInfo, string) {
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
	page := make(map[string]*ClientInfo, len(h))
	last := ""
	for _, id := range h {
		page[id] = presence[id]
		if id > last {
			last = id
		}
	}
	if !more {
		return page, ""
	}
	return page, last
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
