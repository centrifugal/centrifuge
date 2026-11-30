package centrifuge

import (
	"context"
	"time"
)

// Gap repair results, the result label of the gap repair metric.
const (
	gapRepairRepaired = "repaired"
	gapRepairFailed   = "failed"
	gapRepairTimeout  = "timeout"
	gapRepairOverflow = "overflow"
	gapRepairTooLarge = "too_large"
)

func (c *channelMedium) gapRepairMaxPublications() uint64 {
	if c.options.gapRepairMaxPublications > 0 {
		return uint64(c.options.gapRepairMaxPublications)
	}
	return defaultGapRepairMaxPublications
}

func (c *channelMedium) gapRepairMaxPending() int {
	if c.options.gapRepairMaxPending > 0 {
		return c.options.gapRepairMaxPending
	}
	return defaultGapRepairMaxPending
}

func (c *channelMedium) gapRepairTimeout() time.Duration {
	if c.options.gapRepairTimeout > 0 {
		return c.options.gapRepairTimeout
	}
	return defaultGapRepairTimeout
}

// observeHistoryMetaTTL records the history meta TTLs of a channel subscription
// for repair reads. A read sets the meta's expiration, so it uses the longest
// TTL seen.
func (c *channelMedium) observeHistoryMetaTTL(metaTTL, metaTTLInitial time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if metaTTL > c.metaTTL {
		c.metaTTL = metaTTL
	}
	// Negative is off: the meta keeps its usual TTL, longer than any initial one.
	if metaTTLInitial < 0 || c.metaTTLInitial < 0 {
		c.metaTTLInitial = -1
	} else if metaTTLInitial > c.metaTTLInitial {
		c.metaTTLInitial = metaTTLInitial
	}
}

// observeSubscribedPosition gives the channel a position from a subscriber's
// stream read, so that a gap before the first publication broadcast on the node
// (an idle channel) is repaired too. It never moves a position of the same epoch:
// a read ahead of it means publications PUB/SUB has not delivered yet, or lost,
// which older subscribers still need. A position of another epoch is replaced, as
// publications of the read epoch are not checked against it.
func (c *channelMedium) observeSubscribedPosition(sp StreamPosition) {
	if sp.Epoch == "" {
		return
	}
	c.broadcastMu.Lock()
	defer c.broadcastMu.Unlock()
	if c.repairing || (c.hasLastPosition && c.lastPosition.Epoch == sp.Epoch) {
		return
	}
	c.lastPosition = sp
	c.hasLastPosition = true
}

// deliverLocked broadcasts qp, unless it shows a gap a repair may fill: then qp
// waits for the repair, as does everything coming while it runs. broadcastMu
// must be held.
func (c *channelMedium) deliverLocked(qp queuedPub) {
	if c.repairing {
		if len(c.pending) < c.gapRepairMaxPending() {
			c.pending = append(c.pending, heldPub(qp))
			return
		}
		c.node.incGapRepair(c.channel, gapRepairOverflow, 0)
		tail := c.tailRepair
		c.endRepairLocked()
		c.failRepairLocked(tail)
		c.broadcastTrackedLocked(qp)
		return
	}
	if !qp.isInsufficientState && qp.pub.Offset > 0 && c.hasLastPosition &&
		qp.sp.Epoch == c.lastPosition.Epoch && qp.pub.Offset > c.lastPosition.Offset+1 {
		missing := qp.pub.Offset - c.lastPosition.Offset - 1
		if missing <= c.gapRepairMaxPublications() {
			c.startRepairLocked(&qp, int(missing), qp.delta || qp.prevPub != nil)
			return
		}
		c.node.incGapRepair(c.channel, gapRepairTooLarge, 0)
	}
	c.broadcastTrackedLocked(qp)
}

// broadcastTrackedLocked broadcasts qp and moves the channel position to it.
// A publication behind the position (a late one, which subscribers skip) does
// not move it back. broadcastMu must be held.
func (c *channelMedium) broadcastTrackedLocked(qp queuedPub) {
	if !qp.isInsufficientState && qp.pub.Offset > 0 &&
		(!c.hasLastPosition || qp.sp.Epoch != c.lastPosition.Epoch || qp.pub.Offset > c.lastPosition.Offset) {
		c.lastPosition = StreamPosition{Offset: qp.pub.Offset, Epoch: qp.sp.Epoch}
		c.hasLastPosition = true
		c.lastDelta = qp.delta || qp.prevPub != nil
	}
	c.broadcast(qp)
}

// repairState returns the repair sequence, and whether a repair runs. Always
// false without gap repair.
func (c *channelMedium) repairState() (uint64, bool) {
	if !c.options.GapRepair {
		return 0, false
	}
	seq := c.repairSeq.Load()
	return seq, seq%2 == 1
}

// repairedSince tells whether a repair started or ended since repairState
// returned seq: a position check reading the stream meanwhile may have got a top
// the repair holds publications of.
func (c *channelMedium) repairedSince(seq uint64) bool {
	return c.options.GapRepair && c.repairSeq.Load() != seq
}

// repairTail starts a repair of publications a position check found in the
// stream top but the channel never got, with nothing after them to show the
// gap: the last ones published. It tells whether a repair runs. The check runs
// after the channel was quiet for the check delay, so they are lost, not on
// their way; a late one is skipped by subscribers anyway.
func (c *channelMedium) repairTail(top StreamPosition) bool {
	if !c.options.GapRepair {
		return false
	}
	c.broadcastMu.Lock()
	defer c.broadcastMu.Unlock()
	if c.repairing {
		return true
	}
	if !c.hasLastPosition || top.Epoch != c.lastPosition.Epoch || top.Offset <= c.lastPosition.Offset {
		return false
	}
	missing := top.Offset - c.lastPosition.Offset
	if missing > c.gapRepairMaxPublications() {
		c.node.incGapRepair(c.channel, gapRepairTooLarge, 0)
		return false
	}
	c.startRepairLocked(nil, int(missing), c.lastDelta)
	c.tailRepair = true
	c.tailTop = top
	return true
}

// startRepairLocked starts a repair of the missing publications after the
// channel position. qp, if not nil, showed the gap and waits for the repair.
func (c *channelMedium) startRepairLocked(qp *queuedPub, missing int, delta bool) {
	c.repairSeq.Add(1)
	c.repairing = true
	c.repairGen++
	gen := c.repairGen
	if qp != nil {
		c.pending = append(c.pending, heldPub(*qp))
	}
	since := c.lastPosition
	timeout := c.gapRepairTimeout()
	c.repairTimer = time.AfterFunc(timeout, func() { c.abandonRepair(gen) })
	c.mu.RLock()
	metaTTL, metaTTLInitial := c.metaTTL, c.metaTTLInitial
	c.mu.RUnlock()
	// A delta channel gets deltas between the repaired publications too.
	go c.repair(gen, since, missing, timeout, metaTTL, metaTTLInitial, delta)
}

// repair reads the missing publications and broadcasts them with the waiting ones.
func (c *channelMedium) repair(gen uint64, since StreamPosition, missing int, timeout, metaTTL, metaTTLInitial time.Duration, delta bool) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	pubs, top, err := c.node.readStreamSince(ctx, c.channel, c.isMap, since, missing, metaTTL, metaTTLInitial)
	if err != nil || top.Epoch != since.Epoch || len(pubs) < missing {
		pubs = nil
	} else {
		pubs = pubs[:missing]
		for i, pub := range pubs {
			if pub.Offset != since.Offset+uint64(i)+1 {
				pubs = nil
				break
			}
		}
	}
	c.finishRepair(gen, since.Epoch, pubs, delta)
}

func (c *channelMedium) closed() bool {
	select {
	case <-c.closeCh:
		return true
	default:
		return false
	}
}

// finishRepair broadcasts the repaired publications, nil if the repair failed,
// then the waiting ones. Nothing is done for a repair already given up.
func (c *channelMedium) finishRepair(gen uint64, epoch string, repaired []*Publication, delta bool) {
	c.broadcastMu.Lock()
	defer c.broadcastMu.Unlock()
	if !c.repairing || c.repairGen != gen {
		return
	}
	tail := c.tailRepair
	c.endRepairLocked()
	if c.closed() {
		// No subscribers left on the node.
		c.pending = nil
		return
	}
	if repaired == nil {
		c.node.incGapRepair(c.channel, gapRepairFailed, 0)
		c.failRepairLocked(tail)
		return
	}
	c.node.incGapRepair(c.channel, gapRepairRepaired, len(repaired))
	var prevPub *Publication
	for _, pub := range repaired {
		// A copy: a broker may share history publications with its other readers.
		// No time, so that the PUB/SUB lag check, meant for PUB/SUB delivery, does
		// not count how long the publication was missing.
		repairedPub := *pub
		repairedPub.Time = 0
		qp := queuedPub{pub: &repairedPub, sp: StreamPosition{Offset: pub.Offset, Epoch: epoch}, delta: delta}
		if delta && !c.isMap {
			// Map deltas are per key: the stream predecessor is not the base.
			qp.prevPub = prevPub
		}
		c.broadcastTrackedLocked(qp)
		prevPub = pub
	}
	c.flushPendingLocked(true)
}

// abandonRepair gives up a repair which took too long: the waiting publications
// are broadcast as they came.
func (c *channelMedium) abandonRepair(gen uint64) {
	c.broadcastMu.Lock()
	defer c.broadcastMu.Unlock()
	if !c.repairing || c.repairGen != gen {
		return
	}
	tail := c.tailRepair
	c.endRepairLocked()
	if c.closed() {
		c.pending = nil
		return
	}
	c.node.incGapRepair(c.channel, gapRepairTimeout, 0)
	c.failRepairLocked(tail)
}

// failRepairLocked broadcasts the waiting publications as they came. After a
// failed repair started by a position check, nothing may come to show the gap:
// subscribers get insufficient state first, as the check would have given them.
func (c *channelMedium) failRepairLocked(tail bool) {
	if tail {
		c.broadcastTrackedLocked(queuedPub{isInsufficientState: true})
		// Subscribers resubscribe at the top: a gap up to it is no longer theirs,
		// and the next publication must not start another repair for it.
		if c.tailTop.Epoch == c.lastPosition.Epoch && c.tailTop.Offset > c.lastPosition.Offset {
			c.lastPosition = c.tailTop
		}
	}
	c.flushPendingLocked(false)
}

func (c *channelMedium) endRepairLocked() {
	c.repairing = false
	c.tailRepair = false
	c.repairSeq.Add(1)
	if c.repairTimer != nil {
		c.repairTimer.Stop()
		c.repairTimer = nil
	}
}

// heldPub returns qp to hold for a repair. Its publication goes without its
// publish time (a copy, as the broker may share it), so that the PUB/SUB lag
// check does not count the time it waited for the repair.
func heldPub(qp queuedPub) queuedPub {
	if qp.pub != nil && qp.pub.Time != 0 {
		pub := *qp.pub
		pub.Time = 0
		qp.pub = &pub
	}
	return qp
}

// flushPendingLocked broadcasts the waiting publications in order. With
// mayRepair, another gap among them starts another repair, which the rest wait
// for. Without it they are broadcast as they came: the repair failed, and
// subscribers see the gap.
func (c *channelMedium) flushPendingLocked(mayRepair bool) {
	pending := c.pending
	c.pending = nil
	for i, qp := range pending {
		if !mayRepair {
			c.broadcastTrackedLocked(qp)
			continue
		}
		c.deliverLocked(qp)
		if c.repairing {
			c.pending = append(c.pending, pending[i+1:]...)
			return
		}
	}
}
