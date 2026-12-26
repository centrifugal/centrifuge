package centrifuge

import (
	"container/heap"
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/centrifugal/centrifuge/internal/memstream"
	"github.com/centrifugal/centrifuge/internal/priority"
)

// MemoryBroker is builtin default Broker which allows running Centrifuge-based
// server without any external broker. All data managed inside process memory.
//
// With this Broker you can only run single Centrifuge node. If you need to scale
// you should consider using another Broker implementation instead – for example
// RedisBroker.
//
// Running single node can be sufficient for many use cases especially when you
// need maximum performance and not too many online clients. Consider configuring
// your load balancer to have one backup Centrifuge node for HA in this case.
type MemoryBroker struct {
	node         *Node
	historyHub   *historyHub
	eventHandler BrokerEventHandler

	// pubLocks synchronize access to publishing. We have to sync publish
	// to handle publications in the order of offset to prevent InsufficientState
	// errors.
	// TODO: maybe replace with sharded pool of workers with buffered channels.
	pubLocks map[int]*sync.Mutex

	closeOnce sync.Once
	closeCh   chan struct{}

	nextExpireCheck   int64
	resultExpireQueue priority.Queue
	resultCache       map[string]resultCacheEntry
	resultCacheMu     sync.RWMutex
}

var _ Broker = (*MemoryBroker)(nil)

// MemoryBrokerConfig is a memory broker config.
type MemoryBrokerConfig struct{}

const numPubLocks = 4096

const defaultIdempotentResultExpireSeconds = 300

// NewMemoryBroker initializes MemoryBroker.
func NewMemoryBroker(n *Node, _ MemoryBrokerConfig) (*MemoryBroker, error) {
	pubLocks := make(map[int]*sync.Mutex, numPubLocks)
	for i := 0; i < numPubLocks; i++ {
		pubLocks[i] = &sync.Mutex{}
	}
	closeCh := make(chan struct{})
	b := &MemoryBroker{
		node:        n,
		historyHub:  newHistoryHub(n.config.HistoryMetaTTL, closeCh),
		pubLocks:    pubLocks,
		closeCh:     closeCh,
		resultCache: make(map[string]resultCacheEntry),
	}
	b.historyHub.setInitialMetaTTL(n.config.HistoryMetaTTLInitial)
	return b, nil
}

// RegisterEventHandler runs memory broker.
func (b *MemoryBroker) RegisterEventHandler(h BrokerEventHandler) error {
	b.eventHandler = h
	go b.expireResultCache()
	b.historyHub.runCleanups()
	return nil
}

// Close is noop for now.
func (b *MemoryBroker) Close(_ context.Context) error {
	b.closeOnce.Do(func() {
		close(b.closeCh)
	})
	return nil
}

func (b *MemoryBroker) pubLock(ch string) *sync.Mutex {
	return b.pubLocks[index(ch, numPubLocks)]
}

// Publish adds message into history hub and calls node method to handle message.
// We don't have any PUB/SUB here as MemoryBroker is single node only.
func (b *MemoryBroker) Publish(ctx context.Context, ch string, data []byte, opts PublishOptions) (PublishResult, error) {
	mu := b.pubLock(ch)
	mu.Lock()
	defer mu.Unlock()

	if opts.IdempotencyKey != "" {
		if res, ok := b.getResultFromCache(ch, opts.IdempotencyKey); ok {
			return PublishResult{StreamPosition: res, Suppressed: true, SuppressReason: SuppressReasonIdempotency}, nil
		}
	}

	pub := &Publication{
		Data:    data,
		Info:    opts.ClientInfo,
		Tags:    opts.Tags,
		Time:    time.Now().UnixMilli(),
		Key:     opts.Key,
		Removed: opts.Removed,
		Score:   opts.score,
		Version: opts.Version,
		Epoch:   opts.Epoch,
	}
	var prevPub *Publication
	if opts.HistorySize > 0 && opts.HistoryTTL > 0 {
		var err error
		var streamTop StreamPosition
		var skip bool
		streamTop, prevPub, skip, err = b.historyHub.add(ch, pub, opts)
		if err != nil {
			return PublishResult{}, err
		}
		if skip {
			return PublishResult{StreamPosition: streamTop, Suppressed: true, SuppressReason: SuppressReasonVersion}, nil
		}
		// pub.Offset is already set by historyHub.add under the history lock, and
		// pub is shared with concurrent History readers (subscribe-time recovery),
		// so setting it again here — outside the lock — is a redundant write that
		// races those reads. streamTop.Offset equals what add stamped.
		if opts.IdempotencyKey != "" {
			resultExpireSeconds := int64(defaultIdempotentResultExpireSeconds)
			if opts.IdempotentResultTTL != 0 {
				resultExpireSeconds = int64(opts.IdempotentResultTTL.Seconds())
			}
			b.saveResultToCache(ch, opts.IdempotencyKey, streamTop, resultExpireSeconds)
		}
		return PublishResult{StreamPosition: streamTop}, b.eventHandler.HandlePublication(ch, pub, streamTop, opts.UseDelta, prevPub)
	}
	streamPosition := StreamPosition{}
	if opts.IdempotencyKey != "" {
		resultExpireSeconds := int64(defaultIdempotentResultExpireSeconds)
		if opts.IdempotentResultTTL != 0 {
			resultExpireSeconds = int64(opts.IdempotentResultTTL.Seconds())
		}
		b.saveResultToCache(ch, opts.IdempotencyKey, streamPosition, resultExpireSeconds)
	}
	return PublishResult{StreamPosition: streamPosition}, b.eventHandler.HandlePublication(ch, pub, StreamPosition{}, opts.UseDelta, prevPub)
}

// memoryResultCacheKey joins channel and idempotency key with a NUL byte (the separator
// MemoryMapBroker uses for its result expiry keys), so that pairs such as ("a", "b_c") and
// ("a_b", "c") do not share a key.
func memoryResultCacheKey(ch string, key string) string {
	return ch + "\x00" + key
}

func (b *MemoryBroker) getResultFromCache(ch string, key string) (StreamPosition, bool) {
	b.resultCacheMu.RLock()
	defer b.resultCacheMu.RUnlock()
	res, ok := b.resultCache[memoryResultCacheKey(ch, key)]
	if !ok || res.ExpireAt <= time.Now().UnixMilli() {
		return StreamPosition{}, false
	}
	return res.Position, true
}

func (b *MemoryBroker) saveResultToCache(ch string, key string, sp StreamPosition, resultExpireSeconds int64) {
	b.resultCacheMu.Lock()
	defer b.resultCacheMu.Unlock()
	cacheKey := memoryResultCacheKey(ch, key)
	expireAt := time.Now().UnixMilli() + resultExpireSeconds*1000
	b.resultCache[cacheKey] = resultCacheEntry{Position: sp, ExpireAt: expireAt}
	heap.Push(&b.resultExpireQueue, &priority.Item{Value: cacheKey, Priority: expireAt})
	if b.nextExpireCheck == 0 || b.nextExpireCheck > expireAt {
		b.nextExpireCheck = expireAt
	}
}

func (b *MemoryBroker) expireResultCache() {
	tm := time.NewTimer(time.Second)
	defer tm.Stop()
	var nextExpireCheck int64
	for {
		select {
		case <-tm.C:
		case <-b.closeCh:
			return
		}
		b.resultCacheMu.Lock()
		now := time.Now().UnixMilli()
		if b.nextExpireCheck == 0 || b.nextExpireCheck > now {
			b.resultCacheMu.Unlock()
			tm.Reset(time.Second)
			continue
		}
		nextExpireCheck = 0
		for b.resultExpireQueue.Len() > 0 {
			item := heap.Pop(&b.resultExpireQueue).(*priority.Item)
			expireAt := item.Priority
			if expireAt > now {
				heap.Push(&b.resultExpireQueue, item)
				nextExpireCheck = expireAt
				break
			}
			cacheKey := item.Value
			if entry, ok := b.resultCache[cacheKey]; ok && entry.ExpireAt <= now {
				delete(b.resultCache, cacheKey)
			}
		}
		// Compact heap when stale entries accumulate from repeated publishes
		// with the same idempotency key — each call pushes a new heap item
		// without removing the old one.
		if b.resultExpireQueue.Len() > 2*len(b.resultCache)+100 {
			b.resultExpireQueue = priority.MakeQueue()
			for k, entry := range b.resultCache {
				heap.Push(&b.resultExpireQueue, &priority.Item{Value: k, Priority: entry.ExpireAt})
			}
			if b.resultExpireQueue.Len() > 0 {
				nextExpireCheck = b.resultExpireQueue[0].Priority
			}
		}
		b.nextExpireCheck = nextExpireCheck
		b.resultCacheMu.Unlock()
		tm.Reset(time.Second)
	}
}

// Subscribe is noop here.
func (b *MemoryBroker) Subscribe(_ ...string) error {
	return nil
}

// Unsubscribe node from channel. Noop here.
func (b *MemoryBroker) Unsubscribe(_ ...string) error {
	return nil
}

// History - see Broker interface description.
func (b *MemoryBroker) History(ctx context.Context, ch string, opts HistoryOptions) ([]*Publication, StreamPosition, error) {
	return b.historyHub.get(ch, opts)
}

// RemoveHistory - see Broker interface description.
func (b *MemoryBroker) RemoveHistory(ctx context.Context, ch string) error {
	return b.historyHub.remove(ch)
}

// numHistoryShards is the number of independently locked parts of the
// in-memory history. Publications to different channels take different shard
// locks, so they don't serialize on one lock (order within a channel comes from
// MemoryBroker.pubLock).
const numHistoryShards = 64

type historyHub struct {
	shards  [numHistoryShards]*historyShard
	closeCh chan struct{}
}

// historyShard keeps the streams of the channels which hash to it, with their
// expiration and removal schedules.
type historyShard struct {
	sync.RWMutex
	streams         map[string]*memstream.Stream
	nextExpireCheck int64
	expireQueue     priority.Queue
	expires         map[string]int64
	historyMetaTTL  time.Duration
	// initialMetaTTL is Config.HistoryMetaTTLInitial (0: off).
	initialMetaTTL  time.Duration
	nextRemoveCheck int64
	removeQueue     priority.Queue
	removes         map[string]int64
}

func newHistoryHub(historyMetaTTL time.Duration, closeCh chan struct{}) *historyHub {
	h := &historyHub{closeCh: closeCh}
	for i := range h.shards {
		h.shards[i] = &historyShard{
			streams:        make(map[string]*memstream.Stream),
			expireQueue:    priority.MakeQueue(),
			expires:        make(map[string]int64),
			historyMetaTTL: historyMetaTTL,
			removeQueue:    priority.MakeQueue(),
			removes:        make(map[string]int64),
		}
	}
	return h
}

// setInitialMetaTTL sets the TTL of streams without publications, see
// Config.HistoryMetaTTLInitial.
func (h *historyHub) setInitialMetaTTL(ttl time.Duration) {
	for _, s := range h.shards {
		s.initialMetaTTL = ttl
	}
}

func (h *historyHub) shard(ch string) *historyShard {
	return h.shards[index(ch, numHistoryShards)]
}

func (h *historyHub) close() {
	close(h.closeCh)
}

func (h *historyHub) runCleanups() {
	go h.runEverySecond((*historyShard).removeStreams)
	go h.runEverySecond((*historyShard).expireStreams)
}

// runEverySecond runs f on every shard once a second until the hub is closed.
func (h *historyHub) runEverySecond(f func(*historyShard)) {
	for {
		select {
		case <-time.After(time.Second):
		case <-h.closeCh:
			return
		}
		for _, s := range h.shards {
			f(s)
		}
	}
}

func (h *historyShard) removeStreams() {
	h.Lock()
	defer h.Unlock()
	if h.nextRemoveCheck == 0 || h.nextRemoveCheck > time.Now().Unix() {
		return
	}
	var nextRemoveCheck int64
	for h.removeQueue.Len() > 0 {
		item := heap.Pop(&h.removeQueue).(*priority.Item)
		expireAt := item.Priority
		if expireAt > time.Now().Unix() {
			heap.Push(&h.removeQueue, item)
			nextRemoveCheck = expireAt
			break
		}
		ch := item.Value
		exp, ok := h.removes[ch]
		if !ok {
			continue
		}
		if exp <= expireAt {
			delete(h.removes, ch)
			delete(h.streams, ch)
		} else {
			heap.Push(&h.removeQueue, &priority.Item{Value: ch, Priority: exp})
		}
	}
	h.nextRemoveCheck = nextRemoveCheck
}

func (h *historyShard) expireStreams() {
	h.Lock()
	defer h.Unlock()
	if h.nextExpireCheck == 0 || h.nextExpireCheck > time.Now().Unix() {
		return
	}
	var nextExpireCheck int64
	for h.expireQueue.Len() > 0 {
		item := heap.Pop(&h.expireQueue).(*priority.Item)
		expireAt := item.Priority
		if expireAt > time.Now().Unix() {
			heap.Push(&h.expireQueue, item)
			nextExpireCheck = expireAt
			break
		}
		ch := item.Value
		exp, ok := h.expires[ch]
		if !ok {
			continue
		}
		if exp <= expireAt {
			delete(h.expires, ch)
			if stream, ok := h.streams[ch]; ok {
				stream.Clear()
			}
		} else {
			heap.Push(&h.expireQueue, &priority.Item{Value: ch, Priority: exp})
		}
	}
	h.nextExpireCheck = nextExpireCheck
}

func (h *historyHub) add(ch string, pub *Publication, opts PublishOptions) (StreamPosition, *Publication, bool, error) {
	return h.shard(ch).add(ch, pub, opts)
}

func (h *historyHub) get(ch string, opts HistoryOptions) ([]*Publication, StreamPosition, error) {
	return h.shard(ch).get(ch, opts)
}

func (h *historyHub) remove(ch string) error {
	return h.shard(ch).remove(ch)
}

func (h *historyShard) add(ch string, pub *Publication, opts PublishOptions) (StreamPosition, *Publication, bool, error) {
	h.Lock()
	defer h.Unlock()

	var prevPub *Publication // May be nil is there were no previous publications.
	if opts.UseDelta {
		pubs, _, err := h.getLocked(ch, HistoryOptions{Filter: HistoryFilter{
			Limit:   1,
			Reverse: true,
		}, MetaTTL: opts.HistoryMetaTTL})
		if err != nil {
			return StreamPosition{}, nil, false, fmt.Errorf("error getting previous publication from stream: %w", err)
		}
		if len(pubs) > 0 {
			prevPub = pubs[0]
		}
	}

	var offset uint64
	var epoch string

	expireAt := time.Now().Unix() + int64(opts.HistoryTTL.Seconds())
	if _, ok := h.expires[ch]; !ok {
		heap.Push(&h.expireQueue, &priority.Item{Value: ch, Priority: expireAt})
	}
	h.expires[ch] = expireAt
	if h.nextExpireCheck == 0 || h.nextExpireCheck > expireAt {
		h.nextExpireCheck = expireAt
	}

	historyMetaTTL := opts.HistoryMetaTTL
	if historyMetaTTL == 0 {
		historyMetaTTL = h.historyMetaTTL
	}

	if historyMetaTTL > 0 {
		removeAt := time.Now().Unix() + int64(historyMetaTTL.Seconds())
		if _, ok := h.removes[ch]; !ok {
			heap.Push(&h.removeQueue, &priority.Item{Value: ch, Priority: removeAt})
		}
		h.removes[ch] = removeAt
		if h.nextRemoveCheck == 0 || h.nextRemoveCheck > removeAt {
			h.nextRemoveCheck = removeAt
		}
	}

	if opts.Version > 0 {
		if stream, ok := h.streams[ch]; ok {
			topVersion := stream.TopVersion()
			topVersionEpoch := stream.TopVersionEpoch()
			if (opts.VersionEpoch == "" || opts.VersionEpoch == topVersionEpoch) &&
				opts.Version <= topVersion {
				// We can skip the unordered publication.
				return StreamPosition{Offset: stream.Top(), Epoch: stream.Epoch()}, nil, true, nil
			}
		}
	}

	if stream, ok := h.streams[ch]; ok {
		offset, _ = stream.Add(pub, opts.HistorySize, opts.Version, opts.VersionEpoch)
		epoch = stream.Epoch()
	} else {
		stream := memstream.New()
		offset, _ = stream.Add(pub, opts.HistorySize, opts.Version, opts.VersionEpoch)
		epoch = stream.Epoch()
		h.streams[ch] = stream
	}
	pub.Offset = offset

	return StreamPosition{Offset: offset, Epoch: epoch}, prevPub, false, nil
}

// Lock must be held outside.
func (h *historyShard) createStream(ch string) StreamPosition {
	stream := memstream.New()
	h.streams[ch] = stream
	streamPosition := StreamPosition{}
	streamPosition.Offset = 0
	streamPosition.Epoch = stream.Epoch()
	return streamPosition
}

func getPosition(stream *memstream.Stream) StreamPosition {
	streamPosition := StreamPosition{}
	streamPosition.Offset = stream.Top()
	streamPosition.Epoch = stream.Epoch()
	return streamPosition
}

func (h *historyShard) get(ch string, opts HistoryOptions) ([]*Publication, StreamPosition, error) {
	h.Lock()
	defer h.Unlock()
	return h.getLocked(ch, opts)
}

// Lock must be held outside.
func (h *historyShard) getLocked(ch string, opts HistoryOptions) ([]*Publication, StreamPosition, error) {
	filter := opts.Filter

	historyMetaTTL := opts.MetaTTL
	if historyMetaTTL == 0 {
		historyMetaTTL = h.historyMetaTTL
	}

	initial := initialMetaTTLFor(opts.MetaTTLInitial, h.initialMetaTTL)

	if initial > 0 {
		// A stream without publications gets the initial TTL, kept alive by
		// the reads of position checks; the first publication sets the usual
		// one.
		if s, ok := h.streams[ch]; !ok || s.Top() == 0 {
			historyMetaTTL = emptyMetaTTL(historyMetaTTL, initial)
		}
		scheduleRemove(&h.removeQueue, h.removes, &h.nextRemoveCheck, ch, time.Now().Unix()+int64(historyMetaTTL.Seconds()))
	} else if historyMetaTTL > 0 {
		removeAt := time.Now().Unix() + int64(historyMetaTTL.Seconds())
		if _, ok := h.removes[ch]; !ok {
			heap.Push(&h.removeQueue, &priority.Item{Value: ch, Priority: removeAt})
		}
		h.removes[ch] = removeAt
		if h.nextRemoveCheck == 0 || h.nextRemoveCheck > removeAt {
			h.nextRemoveCheck = removeAt
		}
	}

	stream, ok := h.streams[ch]
	if !ok {
		return nil, h.createStream(ch), nil
	}

	if filter.Since == nil {
		if filter.Limit == 0 {
			return nil, getPosition(stream), nil
		}
		items, _, err := stream.Get(0, false, filter.Limit, filter.Reverse)
		if err != nil {
			return nil, StreamPosition{}, err
		}
		pubs := make([]*Publication, 0, len(items))
		for _, item := range items {
			pub := item.Value.(*Publication)
			pubs = append(pubs, pub)
		}
		return pubs, getPosition(stream), nil
	}

	since := filter.Since

	streamPosition := getPosition(stream)

	if !filter.Reverse {
		if streamPosition.Offset == since.Offset && since.Epoch == stream.Epoch() {
			return nil, streamPosition, nil
		}
	}

	streamOffset := since.Offset + 1
	if filter.Reverse {
		if since.Offset == 0 {
			// Nothing is before the first offset.
			return nil, streamPosition, nil
		}
		streamOffset = since.Offset - 1
	}

	items, _, err := stream.Get(streamOffset, true, filter.Limit, filter.Reverse)
	if err != nil {
		return nil, StreamPosition{}, err
	}

	pubs := make([]*Publication, 0, len(items))
	for _, item := range items {
		pub := item.Value.(*Publication)
		pubs = append(pubs, pub)
	}
	return pubs, streamPosition, nil
}

func (h *historyShard) remove(ch string) error {
	h.Lock()
	defer h.Unlock()
	if stream, ok := h.streams[ch]; ok {
		stream.Clear()
	}
	return nil
}
