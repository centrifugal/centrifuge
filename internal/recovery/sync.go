package recovery

import (
	"sync"
	"sync/atomic"

	"github.com/centrifugal/protocol"
)

// PubSubSync synchronizes the recovery of a subscription with publications which
// come from PUB/SUB while the client is subscribing. T is what the client queues to
// write a publication later.
//
// A channel the client subscribes to goes through three phases:
//
//  1. From StartBuffering until ReadBuffered (the sync point) publications are
//     collected. ReadBuffered returns them, and the subscriber merges them with
//     what it read from history into its subscribe result, unless one of them is
//     from another epoch than that history, or they didn't fit into the limit.
//  2. From ReadBuffered until StopBuffering publications are queued: the
//     subscription is not committed yet, and its result is not written.
//  3. StopBuffering is called by the subscriber once its result is written. It
//     writes the queued publications in order, and lets the following ones through.
//
// A publication without offset can't be merged: it is dropped in phase 1, and
// queued as any other in phase 2. The result is written in phase 2, so a
// publication which comes after it is never dropped.
//
// All buffers of a PubSubSync share one limit, passed to SyncPublication: it bounds
// what a connection holds while it subscribes, however many channels it subscribes
// to.
//
// SyncPublication never waits for the subscriber. A publication is broadcast with
// its channel's hub shard lock held, and the subscriber may need that lock (or wait
// for something which does) before it gets to StopBuffering.
//
// The zero value is ready to use.
type PubSubSync[T any] struct {
	// numBuffers is the number of buffers in the map, so that broadcasts to a
	// client which is not subscribing don't take the mutex.
	numBuffers atomic.Int32
	// held is the size of the data of the publications all buffers hold, counted
	// only with a limit.
	held    atomic.Int64
	mu      sync.RWMutex
	buffers map[string]*Buffer[T] // Made on first use: most clients never need it.
}

type bufferPhase uint8

const (
	phaseCollecting bufferPhase = iota
	phaseQueueing
	phaseStopped
)

// Buffer is the state of one subscribe attempt to a channel. A nil *Buffer is valid
// in all PubSubSync methods and means nothing is buffered.
type Buffer[T any] struct {
	channel string
	mu      sync.Mutex
	pubs    []*protocol.Publication
	// pubsSize is the size of the collected publications: they are held (merged
	// into the subscribe result) until StopBuffering.
	pubsSize int
	// epoch of the collected publications.
	epoch string
	// queue holds the items of phase 2 in chunks, so that growing it never copies
	// them. Chunks double in size up to maxQueueChunk items.
	queue [][]T
	// queueSize is the size of the queued items which are not written yet.
	queueSize int
	// latestOf is set by StartQueueingLatest.
	latestOf func(T) (string, bool)
	// skip is set by StartQueueingLatest.
	skip func(T) bool
	// sizes has the counted size of each queued item, with latestOf only.
	sizes []int
	phase bufferPhase
	// pubsOverflowed is set when the collected publications don't fit into the
	// limit: they are dropped then. overflowed is the same for the queue.
	pubsOverflowed bool
	overflowed     bool
	// mixedEpochs is set when the collected publications have more than one epoch.
	mixedEpochs bool
}

const (
	minQueueChunk = 4
	maxQueueChunk = 64
)

func (b *Buffer[T]) enqueue(item T) {
	n := len(b.queue)
	if n == 0 || len(b.queue[n-1]) == cap(b.queue[n-1]) {
		size := minQueueChunk
		if n > 0 {
			size = min(2*cap(b.queue[n-1]), maxQueueChunk)
		}
		b.queue = append(b.queue, make([]T, 0, size))
		n++
	}
	b.queue[n-1] = append(b.queue[n-1], item)
}

// StartBuffering starts phase 1 for the channel. It must be called before the
// subscription is added to the hub, so that no publication for it is missed.
func (s *PubSubSync[T]) StartBuffering(channel string) *Buffer[T] {
	return s.start(channel, phaseCollecting)
}

// StartQueueing starts phase 2 for the channel right away, for a subscription
// without positioning or recovery: there is nothing to merge its publications
// with, but they must still come after its result. Same rules as StartBuffering,
// then StopBuffering or CancelBuffering.
func (s *PubSubSync[T]) StartQueueing(channel string) *Buffer[T] {
	return s.start(channel, phaseQueueing)
}

// StartQueueingLatest is StartQueueing for a queue where a later item replaces the
// earlier ones with the same key: latestOf returns the key of an item, false for
// an item which must be kept. When the queue doesn't fit into the limit, the
// replaced items are dropped first. Publications skip returns true for are not
// queued: ones the subscriber doesn't get must neither replace others nor take the
// limit. It is for a queue which is filled for long, while a client loads the state
// of a map.
func (s *PubSubSync[T]) StartQueueingLatest(channel string, latestOf func(T) (string, bool), skip func(T) bool) *Buffer[T] {
	b := s.start(channel, phaseQueueing)
	b.mu.Lock()
	b.latestOf = latestOf
	b.skip = skip
	b.mu.Unlock()
	return b
}

// dropReplaced drops the queued items replaced by a later one, and next's key. It
// reports whether this freed enough to be worth it: a queue which stays more
// than half full of the limit would be scanned again and again.
func (s *PubSubSync[T]) dropReplaced(b *Buffer[T], next T, maxSize int) bool {
	if b.latestOf == nil {
		return false
	}
	seen := make(map[string]struct{})
	if key, ok := b.latestOf(next); ok {
		seen[key] = struct{}{}
	}
	items := make([]T, 0, len(b.sizes))
	for _, chunk := range b.queue {
		items = append(items, chunk...)
	}
	keep := make([]bool, len(items))
	for i := len(items) - 1; i >= 0; i-- {
		key, ok := b.latestOf(items[i])
		if ok {
			if _, replaced := seen[key]; replaced {
				continue
			}
			seen[key] = struct{}{}
		}
		keep[i] = true
	}
	sizes := b.sizes
	b.queue, b.sizes = nil, nil
	released := 0
	for i, item := range items {
		if keep[i] {
			b.enqueue(item)
			b.sizes = append(b.sizes, sizes[i])
		} else {
			released += sizes[i]
		}
	}
	b.queueSize -= released
	s.release(released)
	return b.queueSize <= maxSize/2
}

func (s *PubSubSync[T]) start(channel string, phase bufferPhase) *Buffer[T] {
	b := &Buffer[T]{channel: channel, phase: phase}
	s.mu.Lock()
	if s.buffers == nil {
		s.buffers = make(map[string]*Buffer[T])
	}
	if _, ok := s.buffers[channel]; !ok {
		s.numBuffers.Add(1)
	}
	s.buffers[channel] = b
	s.mu.Unlock()
	return b
}

// Buffering reports whether any channel is buffering. It lets the broadcast path
// skip SyncPublication (and building its queued item) for clients which are not
// subscribing. A subscription gets into the hub after StartBuffering, so a
// publication broadcast to it always sees its buffer.
func (s *PubSubSync[T]) Buffering() bool {
	return s.numBuffers.Load() > 0
}

// SyncPublication takes a publication of the given epoch into the channel's buffer
// if the channel is buffering: in phase 1 pub is collected, in phase 2 item is
// queued (a publication without offset is dropped in phase 1). It returns false
// if the channel isn't buffering, and then the caller writes the publication
// itself. It never blocks for long.
//
// size counts towards maxSize, the limit of the size of the data of the
// publications all buffers hold, zero means no limit. A publication over it
// overflows the buffer it comes to.
func (s *PubSubSync[T]) SyncPublication(channel string, pub *protocol.Publication, epoch string, size int, item T, maxSize int) bool {
	s.mu.RLock()
	b, ok := s.buffers[channel]
	s.mu.RUnlock()
	if !ok {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.phase {
	case phaseCollecting:
		if pub.Offset == 0 {
			// Can't be merged into the result, which is not written yet.
			return true
		}
		if b.pubsOverflowed {
			return true
		}
		counted, ok := reserve(&s.held, size, maxSize)
		if !ok {
			// Too much to keep. The subscriber learns about it from ReadBuffered.
			b.pubsOverflowed = true
			b.pubs = nil
			s.release(b.pubsSize)
			b.pubsSize = 0
			return true
		}
		b.pubsSize += counted
		if len(b.pubs) == 0 {
			b.epoch = epoch
		} else if epoch != b.epoch {
			b.mixedEpochs = true
		}
		b.pubs = append(b.pubs, pub)
		return true
	case phaseQueueing:
		if b.overflowed || (b.skip != nil && b.skip(item)) {
			return true
		}
		counted, ok := reserve(&s.held, size, maxSize)
		if !ok && s.dropReplaced(b, item, maxSize) {
			counted, ok = reserve(&s.held, size, maxSize)
		}
		if !ok {
			// Too much to keep. The subscriber learns about it from StopBuffering.
			b.overflowed = true
			b.queue, b.sizes = nil, nil
			s.release(b.queueSize)
			b.queueSize = 0
			return true
		}
		b.queueSize += counted
		b.enqueue(item)
		if b.latestOf != nil {
			b.sizes = append(b.sizes, counted)
		}
		return true
	default:
		// Stopped: everything queued has been written already.
		return false
	}
}

// SyncItem takes an item which is not a publication (a join or leave) into the
// channel's buffer if the channel is buffering: it is queued in phase 1 as in
// phase 2, and written by StopBuffering after the subscription's result, in
// order with the publications queued there. Unlike a publication without
// offset it is not dropped before the sync point: what it reports (the
// subscriber joined) is not covered by the subscribe result. The caller
// decides which items to queue (the subscriber's own join, or joins and
// leaves once the subscription is committed). It returns false if the
// channel isn't buffering, and then the caller writes the item itself.
//
// size counts towards maxSize as for SyncPublication. An item over it is
// dropped without overflowing the buffer: it is delivered at most once, and a
// subscription does not resync for it.
func (s *PubSubSync[T]) SyncItem(channel string, size int, item T, maxSize int) bool {
	s.mu.RLock()
	b, ok := s.buffers[channel]
	s.mu.RUnlock()
	if !ok {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.phase == phaseStopped {
		return false
	}
	if b.overflowed {
		// The subscription resyncs anyway.
		return true
	}
	counted, ok := reserve(&s.held, size, maxSize)
	if !ok {
		return true
	}
	b.queueSize += counted
	b.enqueue(item)
	if b.latestOf != nil {
		b.sizes = append(b.sizes, counted)
	}
	return true
}

// DropItems removes the queued items of the channel for which drop returns
// true, while the channel is buffering, and returns how many it removed. size
// is an item's size as given to SyncItem (or SyncPublication) with maxSize:
// it is released as StopBuffering would release it once written. Items
// StopBuffering already took to write are not removed.
func (s *PubSubSync[T]) DropItems(channel string, drop func(T) bool, size func(T) int, maxSize int) int {
	s.mu.RLock()
	b, ok := s.buffers[channel]
	s.mu.RUnlock()
	if !ok {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.phase == phaseStopped || !b.queueHas(drop) {
		return 0
	}
	removed, released := 0, 0
	var kept [][]T
	var sizes []int // Of the kept items, see Buffer.sizes.
	i := 0
	for _, chunk := range b.queue {
		for _, item := range chunk {
			if drop(item) {
				removed++
				if maxSize > 0 {
					released += size(item)
				}
				i++
				continue
			}
			if b.latestOf != nil {
				sizes = append(sizes, b.sizes[i])
			}
			i++
			n := len(kept)
			if n == 0 || len(kept[n-1]) == cap(kept[n-1]) {
				kept = append(kept, make([]T, 0, cap(chunk)))
				n++
			}
			kept[n-1] = append(kept[n-1], item)
		}
	}
	b.queue, b.sizes = kept, sizes
	b.queueSize -= released
	s.release(released)
	return removed
}

// queueHas reports whether a queued item matches, so that DropItems builds
// a new queue only when it drops something.
func (b *Buffer[T]) queueHas(match func(T) bool) bool {
	for _, chunk := range b.queue {
		for _, item := range chunk {
			if match(item) {
				return true
			}
		}
	}
	return false
}

// reserve counts size into held, unless it doesn't fit into maxSize. It returns
// what it counted: nothing without a limit. Not generic, so that it is inlined.
func reserve(held *atomic.Int64, size int, maxSize int) (counted int, ok bool) {
	if maxSize <= 0 {
		return 0, true
	}
	if held.Add(int64(size)) > int64(maxSize) {
		held.Add(-int64(size))
		return 0, false
	}
	return size, true
}

func (s *PubSubSync[T]) release(size int) {
	if size != 0 {
		s.held.Add(-int64(size))
	}
}

// Held returns the size of the data of the publications all buffers hold (counted
// only with a limit).
func (s *PubSubSync[T]) Held() int {
	return int(s.held.Load())
}

// ReadBuffered is the sync point: it returns the publications collected in phase 1
// and starts phase 2. epoch and offset are the stream position the subscriber read.
//
// Collected publications at or below offset are left out: the read covers them, and
// a late one (a PUB/SUB delivery which comes after the read saw it in history) must
// not be delivered twice. ok is false if the collected publications can't be merged
// into the subscribe result: they didn't fit into the limit, or one is from another
// epoch than epoch. They are compared with an empty epoch (the read knew nothing
// about the stream, a lagging replica) only among themselves: they must all be from
// one.
func (s *PubSubSync[T]) ReadBuffered(b *Buffer[T], epoch string, offset uint64) (pubs []*protocol.Publication, ok bool) {
	if b == nil {
		return nil, true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.phase != phaseCollecting {
		return nil, true
	}
	ok = !b.pubsOverflowed && (len(b.pubs) == 0 || (!b.mixedEpochs && (epoch == "" || b.epoch == epoch)))
	pubs = b.pubs[:0] // The buffer's own slice, filtered in place.
	for _, pub := range b.pubs {
		if pub.Offset > offset {
			pubs = append(pubs, pub)
		}
	}
	if len(pubs) == 0 {
		pubs = nil
	}
	b.pubs = nil
	b.phase = phaseQueueing
	return pubs, ok
}

// CollectedEpoch returns the epoch of the publications ReadBuffered returned. A
// subscriber whose read knew no epoch (a lagging replica) takes it for its
// position when it merged them: its offset is in that epoch then.
func (s *PubSubSync[T]) CollectedEpoch(b *Buffer[T]) string {
	if b == nil {
		return ""
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.epoch
}

// StopBuffering writes the items queued in phase 2 with write, in order, and lets
// the following publications through. It must be called after the subscription is
// committed and its result is written. It returns true if the queue overflowed:
// then publications were dropped, and the caller must make the client resubscribe.
// Calls after the first one (and after CancelBuffering) do nothing.
func (s *PubSubSync[T]) StopBuffering(b *Buffer[T], write func(T)) (overflowed bool) {
	if b == nil {
		return false
	}
	for {
		b.mu.Lock()
		if b.phase == phaseStopped {
			b.mu.Unlock()
			return false
		}
		// The result is written: the collected publications are not held here any more.
		s.release(b.pubsSize)
		b.pubsSize = 0
		if len(b.queue) == 0 {
			// Only once the queue is empty: a publication which comes while the
			// previous batch is written must be queued behind it.
			overflowed = b.overflowed
			s.stopLocked(b)
			b.mu.Unlock()
			s.remove(b)
			return overflowed
		}
		queue, queueSize := b.queue, b.queueSize
		b.queue, b.sizes, b.queueSize = nil, nil, 0
		// The state is written: from here on every item is.
		b.latestOf = nil
		b.mu.Unlock()
		for _, chunk := range queue {
			for _, item := range chunk {
				write(item)
			}
		}
		// Counted until written, so never left out of the limit.
		s.release(queueSize)
	}
}

// CancelBuffering drops everything buffered for a subscribe attempt which failed.
// Calls after the first one (and after StopBuffering) do nothing.
func (s *PubSubSync[T]) CancelBuffering(b *Buffer[T]) {
	if b == nil {
		return
	}
	b.mu.Lock()
	if b.phase == phaseStopped {
		b.mu.Unlock()
		return
	}
	s.stopLocked(b)
	b.mu.Unlock()
	s.remove(b)
}

func (s *PubSubSync[T]) stopLocked(b *Buffer[T]) {
	s.release(b.pubsSize + b.queueSize)
	b.pubsSize, b.queueSize = 0, 0
	b.phase = phaseStopped
	b.pubs = nil
	b.queue, b.sizes = nil, nil
}

// remove deletes b from the map, unless a newer subscribe attempt to the channel
// has replaced it.
func (s *PubSubSync[T]) remove(b *Buffer[T]) {
	s.mu.Lock()
	if s.buffers[b.channel] == b {
		delete(s.buffers, b.channel)
		s.numBuffers.Add(-1)
	}
	s.mu.Unlock()
}
