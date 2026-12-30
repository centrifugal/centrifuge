package centrifuge

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// ChannelMediumOptions is an EXPERIMENTAL way to enable using a channel medium layer in Centrifuge.
// Note, channel medium layer is very unstable at the moment – do not use it in production!
// Channel medium layer is an optional per-channel intermediary between Broker PUB/SUB and Client
// connections. This intermediary layer may be used for various per-channel tweaks and optimizations.
// Channel medium comes with memory overhead depending on ChannelMediumOptions. At the same time, it
// can provide significant benefits in terms of overall system efficiency and flexibility.
type ChannelMediumOptions struct {
	// KeepLatestPublication enables keeping latest publication which was broadcasted to channel subscribers on
	// this Node in the channel medium layer. This is helpful for supporting deltas in at most once scenario.
	KeepLatestPublication bool

	// SharedPositionSync when true delegates connection position checks to the channel medium. In that case
	// stream top is normally read once in Config.ClientChannelPositionCheckDelay thus reducing the load on
	// broker in cases when channel has many subscribers, and position of each connection is compared with it.
	// When the read detects message loss medium layer tells caller about this and also marks all channel
	// subscribers with insufficient state flag. For a connection behind the top read, only connections which
	// are still behind it after a short pause are marked: publications may be on their way. By default,
	// medium is not used for sync – in that case each individual connection syncs position independently.
	SharedPositionSync bool

	// GapRepair makes the medium fill a gap in the channel's offsets from history before subscribers see
	// it. A node may lose PUB/SUB messages while the history still has them: its broker connection dropped
	// for a moment, or the broker cut off a slow PUB/SUB connection. Without repair every positioned
	// subscriber of the channel on the node then gets insufficient state and resubscribes. With it the node
	// reads the missing publications once for the channel and broadcasts them in order before the
	// publication which showed the gap. Publications coming meanwhile wait for the repair, and position
	// checks of the channel's subscriptions are put off. When history can't fill the gap (another epoch,
	// trimmed past it, the read failed or took longer than a second, too long a gap, or too many
	// publications came meanwhile), the waiting publications are broadcast as they came, and subscribers
	// get insufficient state as without repair. Costs nothing until a gap: one offset comparison per
	// publication.
	GapRepair bool

	// Gap repair limits, zero means the default: the longest gap repaired, how many publications may
	// wait for a repair, and how long they may wait.
	gapRepairMaxPublications int
	gapRepairMaxPending      int
	gapRepairTimeout         time.Duration
}

func (o ChannelMediumOptions) isMediumEnabled() bool {
	return o.SharedPositionSync || o.KeepLatestPublication || o.GapRepair
}

const (
	defaultGapRepairMaxPublications = 256
	defaultGapRepairMaxPending      = 4096
	defaultGapRepairTimeout         = time.Second
)

// channelMedium is initialized when first subscriber comes into channel, and dropped as soon as last
// subscriber leaves the channel on the Node.
type channelMedium struct {
	channel string
	node    nodeSubset
	options ChannelMediumOptions
	isMap   bool

	mu      sync.RWMutex
	closeCh chan struct{}
	// We must synchronize broadcast method between general publications and insufficient state notifications.
	broadcastMu sync.Mutex
	// latestPublication is a publication last sent to connections on this Node.
	latestPublication *Publication
	// positionCheckTime is a time (Unix Nanoseconds) when last position check was performed.
	positionCheckTime int64
	// verifiedTop is the stream top confirmed by the last position check, if hasVerifiedTop. Positions of
	// connections are compared with it until the next check.
	verifiedTop    StreamPosition
	hasVerifiedTop bool
	// receivedTop is the position of the latest publication the node received in the channel.
	receivedTop StreamPosition

	// Gap repair state, guarded by broadcastMu. lastPosition is the position of the latest
	// publication broadcast, if hasLastPosition.
	lastPosition    StreamPosition
	hasLastPosition bool
	// tailRepair tells whether the running repair was started by a position check.
	tailRepair bool
	// tailTop is the stream top the position check starting the last tail repair read.
	tailTop     StreamPosition
	repairing   bool
	repairGen   uint64
	repairTimer *time.Timer
	// pending are the publications waiting for the repair, the first one showed the gap.
	pending []queuedPub
	// repairSeq is incremented when a repair starts and when it ends: it is odd
	// while one runs. Position checks read it without broadcastMu.
	repairSeq atomic.Uint64
	// metaTTL is the history meta TTL for repair reads, guarded by mu: the longest one channel
	// subscriptions use, so that a repair read never shortens the meta's expiration.
	metaTTL time.Duration

	// nowFn is the clock used by this medium. Defaults to time.Now in
	// newChannelMedium; tests override it on the medium instance instead of
	// mutating a package-level variable (which races with parallel readers).
	nowFn func() time.Time
}

type nodeSubset interface {
	handlePublication(ch string, sp StreamPosition, pub, prevPub *Publication, localPrevPub *Publication) error
	positionCheckTop(ch string, isMap bool, historyMetaTTL, historyMetaTTLInitial time.Duration) (StreamPosition, error)
	// readStreamSince reads at most limit publications after since, and the stream top.
	readStreamSince(ctx context.Context, ch string, isMap bool, since StreamPosition, limit int, historyMetaTTL time.Duration) ([]*Publication, StreamPosition, error)
	incGapRepair(ch string, result string, publications int)
	afterPositionRecheckPause(f func())
	recheckPositions(ch string, top StreamPosition)
	tellAhead(ch string, top StreamPosition, readTop func() (StreamPosition, error))
}

func newChannelMedium(channel string, node nodeSubset, options ChannelMediumOptions) *channelMedium {
	c := &channelMedium{
		channel: channel,
		node:    node,
		options: options,
		closeCh: make(chan struct{}),
		nowFn:   time.Now,
	}
	c.positionCheckTime = c.nowFn().UnixNano()
	return c
}

type queuedPub struct {
	pub                 *Publication
	sp                  StreamPosition
	prevPub             *Publication
	delta               bool
	isInsufficientState bool
}

func (c *channelMedium) broadcastPublication(pub *Publication, sp StreamPosition, delta bool, prevPub *Publication) {
	bp := queuedPub{pub: pub, sp: sp, prevPub: prevPub, delta: delta}
	// Publication without offset does not move positions, so it can't postpone their check.
	if pub.Offset > 0 {
		c.mu.Lock()
		c.positionCheckTime = c.nowFn().UnixNano()
		if sp.Epoch != c.receivedTop.Epoch || pub.Offset > c.receivedTop.Offset {
			c.receivedTop = StreamPosition{Offset: pub.Offset, Epoch: sp.Epoch}
		}
		c.mu.Unlock()
	}

	c.broadcastMu.Lock()
	defer c.broadcastMu.Unlock()
	if c.options.GapRepair {
		c.deliverLocked(bp)
		return
	}
	c.broadcast(bp)
}

func (c *channelMedium) broadcastInsufficientState() {
	c.broadcastInsufficientStateAt(StreamPosition{})
}

// broadcastInsufficientStateAt is broadcastInsufficientState with the stream top
// read, for subscribers to see if the stream went back (see errStreamWentBack).
func (c *channelMedium) broadcastInsufficientStateAt(streamTop StreamPosition) {
	bp := queuedPub{prevPub: nil, sp: streamTop, isInsufficientState: true}
	c.mu.Lock()
	c.positionCheckTime = c.nowFn().UnixNano()
	c.mu.Unlock()
	c.broadcastMu.Lock()
	defer c.broadcastMu.Unlock()
	if c.options.GapRepair {
		c.deliverLocked(bp)
		return
	}
	c.broadcast(bp)
}

func (c *channelMedium) broadcast(qp queuedPub) {
	pubToBroadcast := qp.pub
	spToBroadcast := qp.sp
	if qp.isInsufficientState {
		// using math.MaxUint64 as a special offset to trigger insufficient state.
		pubToBroadcast = &Publication{Offset: math.MaxUint64}
		if spToBroadcast.Epoch == "" {
			spToBroadcast.Offset = math.MaxUint64
		}
	}

	prevPub := qp.prevPub
	var localPrevPub *Publication
	useLocalLatestPub := c.options.KeepLatestPublication && !qp.isInsufficientState
	if useLocalLatestPub && qp.delta && qp.pub.Key == "" {
		// Only provide localPrevPub for non-map publications. For map subs,
		// keys are independent streams — a single latestPublication can't serve
		// as a correct delta base across different keys. Map subs rely on the
		// broker-level prevPub (positioned path) for delta instead.
		localPrevPub = c.latestPublication
	}
	if qp.isInsufficientState {
		prevPub = nil
	}
	_ = c.node.handlePublication(c.channel, spToBroadcast, pubToBroadcast, prevPub, localPrevPub)
	if useLocalLatestPub && qp.pub.Key == "" {
		c.latestPublication = qp.pub
	}
}

// errPositionNotChecked means there was nothing to check a position against. Caller must not consider
// the position checked, otherwise a connection which is behind may never be compared.
var errPositionNotChecked = errors.New("position not checked")

// CheckPosition checks position of one connection. When check delay passed it reads stream top, otherwise
// it compares with the top verified by the last read:
//   - same position is valid;
//   - behind in the same epoch is errPositionBehind, for this connection only;
//   - ahead or in another epoch can't be decided without reading again. While that read is in flight, or
//     if it fails, there is no verified top, so such positions do not multiply reads.
func (c *channelMedium) CheckPosition(historyMetaTTL, historyMetaTTLInitial time.Duration, clientPosition StreamPosition, checkDelay time.Duration) (bool, error) {
	repairSeq, repairing := c.repairState()
	if repairing {
		// The stream has publications the repair holds: nothing to compare yet.
		return false, errPositionNotChecked
	}
	nowUnixNano := c.nowFn().UnixNano()
	c.mu.Lock()
	if nowUnixNano-c.positionCheckTime < checkDelay.Nanoseconds() {
		if !c.hasVerifiedTop {
			c.mu.Unlock()
			return false, errPositionNotChecked
		}
		top := c.verifiedTop
		if clientPosition.Epoch == top.Epoch && clientPosition.Offset <= top.Offset {
			c.mu.Unlock()
			if clientPosition.isBehind(top) {
				return false, errPositionBehind{top: top}
			}
			return true, nil
		}
	}
	c.positionCheckTime = nowUnixNano
	c.hasVerifiedTop = false
	c.mu.Unlock()

	streamTop, validPosition, err := c.checkPositionWithRetry(historyMetaTTL, historyMetaTTLInitial, clientPosition)
	if err != nil {
		// Position will be checked again later.
		return false, err
	}
	if !validPosition {
		if c.repairedSince(repairSeq) {
			// A gap showed during the read: the top it got may be held by the repair.
			return false, errPositionNotChecked
		}
		if c.repairTail(streamTop) {
			// The last publications were lost: they are being repaired.
			return false, errPositionNotChecked
		}
		received := c.verifyReceivedTop(streamTop, clientPosition)
		if clientPosition.isBehind(streamTop) {
			if !received {
				// Lost, or on its way to the node: known after a pause. Until then
				// others are compared with the top too.
				c.mu.Lock()
				c.verifiedTop, c.hasVerifiedTop = streamTop, true
				c.mu.Unlock()
				c.node.afterPositionRecheckPause(func() { c.recheckTop(streamTop) })
				c.node.tellAhead(c.channel, streamTop, func() (StreamPosition, error) {
					return c.node.positionCheckTop(c.channel, c.isMap, historyMetaTTL, historyMetaTTLInitial)
				})
			}
			return false, errPositionBehind{top: streamTop}
		}
		if received {
			return false, nil
		}
		c.broadcastInsufficientStateAt(streamTop)
		return false, nil
	}
	c.mu.Lock()
	c.verifiedTop, c.hasVerifiedTop = streamTop, true
	c.mu.Unlock()
	return true, nil
}

// verifyReceivedTop tells whether the node received the publication at streamTop, or a later one: it
// came while the check was reading, after clientPosition was taken. Then the channel lost nothing at
// its end, and an earlier gap was seen by each connection when it got that publication. So only the
// connection checked may be behind (it knows if it moved meanwhile), the others are compared with
// streamTop as the verified top. A position ahead of streamTop is another case: the stream went back.
func (c *channelMedium) verifyReceivedTop(streamTop, clientPosition StreamPosition) bool {
	if clientPosition.Epoch == streamTop.Epoch && clientPosition.Offset > streamTop.Offset {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.receivedLocked(streamTop) {
		return false
	}
	c.verifiedTop, c.hasVerifiedTop = streamTop, true
	return true
}

// receivedLocked tells whether the node received the publication at top, or a
// later one of its epoch. mu must be held.
func (c *channelMedium) receivedLocked(top StreamPosition) bool {
	return c.receivedTop.Offset > 0 && c.receivedTop.Epoch == top.Epoch && c.receivedTop.Offset >= top.Offset
}

// checkPositionWithRetry reads the stream top again after an error or a mismatch,
// but not for a position behind the top: it is compared again after a pause.
func (c *channelMedium) checkPositionWithRetry(historyMetaTTL, historyMetaTTLInitial time.Duration, clientPosition StreamPosition) (StreamPosition, bool, error) {
	sp, validPosition, err := c.checkPositionOnce(historyMetaTTL, historyMetaTTLInitial, clientPosition)
	if err != nil || !validPosition && !clientPosition.isBehind(sp) {
		return c.checkPositionOnce(historyMetaTTL, historyMetaTTLInitial, clientPosition)
	}
	return sp, validPosition, err
}

func (c *channelMedium) checkPositionOnce(historyMetaTTL, historyMetaTTLInitial time.Duration, clientPosition StreamPosition) (StreamPosition, bool, error) {
	streamTop, err := c.node.positionCheckTop(c.channel, c.isMap, historyMetaTTL, historyMetaTTLInitial)
	if err != nil {
		return StreamPosition{}, false, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	isValidPosition := streamTop.Epoch == clientPosition.Epoch && clientPosition.Offset == streamTop.Offset
	return streamTop, isValidPosition, nil
}

func (c *channelMedium) close() {
	close(c.closeCh)
}
