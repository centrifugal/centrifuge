package centrifuge

import "time"

// A periodic position check reads the stream top, and a publication may be in the
// stream already but still on its way to the client: then the client is behind
// the top although nothing was lost. So a position behind the top in its epoch
// is not a loss yet (errPositionBehind). It is compared with the same top again
// after a pause, without another read, and only a subscription which has not
// reached that top by then gets insufficient state. The pause is a timer, so
// clients waiting for it hold neither locks nor position check workers.
//
// With SharedPositionSync the channel's other subscribers are compared after the
// pause too, if the node has not received the publication at the top by then
// (channelMedium.recheckTop). A subscriber ahead of the top does not wait for
// that, nor for its own check: the stream went back (Redis lost writes), and once
// it passes the position again the client would miss the reused offsets (tellAhead).
//
// A position in another epoch, or ahead of the top, is no matter of delivery:
// the client is told at once.

// positionRecheckDelay is the pause: well above the time PUB/SUB needs to
// deliver a publication, and short compared to the time between position checks.
const positionRecheckDelay = time.Second

// errPositionBehind is the result of a position check which found the position
// behind the stream top in the same epoch.
type errPositionBehind struct {
	top StreamPosition
}

func (errPositionBehind) Error() string { return "position behind the stream top" }

func (s StreamPosition) isBehind(top StreamPosition) bool {
	return s.Epoch == top.Epoch && s.Offset < top.Offset
}

// afterPositionRecheckPause calls f in its own goroutine after the pause.
func (n *Node) afterPositionRecheckPause(f func()) {
	n.positionRecheckPause(f)
}

// recheckPositions compares the channel's subscriptions on the node with a
// stream top read before the pause.
func (n *Node) recheckPositions(ch string, top StreamPosition) {
	for _, c := range n.hub.subscriberClients(ch) {
		c.comparePosition(ch, 0, top)
	}
}

// aheadSubscription is a subscription which was ahead of a stream top.
type aheadSubscription struct {
	client   *Client
	subGen   uint64
	position StreamPosition
}

// tellAhead tells the channel's subscribers on the node which are ahead of the
// stream, without a delay also if they wait already (see insufficient_state_spread.go).
// A client ahead of top may just have subscribed after top was read: readTop reads
// the top again, only if there are such clients, after their positions were taken.
func (n *Node) tellAhead(ch string, top StreamPosition, readTop func() (StreamPosition, error)) {
	var ahead []aheadSubscription
	for _, c := range n.hub.subscriberClients(ch) {
		c.mu.RLock()
		chCtx, ok := c.channels[ch]
		c.mu.RUnlock()
		if ok && channelHasFlag(chCtx.flags, flagSubscribed) && channelHasFlag(chCtx.flags, flagPositioning) &&
			chCtx.streamPosition.isAheadOf(top) {
			ahead = append(ahead, aheadSubscription{client: c, subGen: chCtx.subGen, position: chCtx.streamPosition})
		}
	}
	if len(ahead) == 0 {
		return
	}
	top, err := readTop()
	if err != nil {
		return // found by their own checks
	}
	for _, sub := range ahead {
		if !sub.position.isAheadOf(top) {
			continue
		}
		sub.client.mu.RLock()
		chCtx, ok := sub.client.channels[ch]
		sub.client.mu.RUnlock()
		if ok && chCtx.subGen == sub.subGen {
			go sub.client.tellInsufficientState(ch, sub.subGen, channelHasFlag(chCtx.flags, flagServerSide))
		}
	}
}

// gapRepairRunning tells whether the channel's medium holds publications for a
// gap repair.
func (n *Node) gapRepairRunning(ch string) bool {
	if n.config.GetChannelMediumOptions == nil {
		return false
	}
	mu := n.mediumLock(ch)
	mu.Lock()
	medium, ok := n.mediumShard(ch)[ch]
	mu.Unlock()
	return ok && medium.repairRunning()
}

// repairRunning is repairState for a comparison with positions of clients: it
// also waits until the publications of a repair which just ended are broadcast.
func (c *channelMedium) repairRunning() bool {
	if !c.options.GapRepair {
		return false
	}
	c.broadcastMu.Lock()
	defer c.broadcastMu.Unlock()
	return c.repairing
}

// recheckTop runs after the pause which follows a check of a position behind top
// while the node had not received the publication at top. If it still has not,
// the publication is lost for the whole channel. Subscriptions are compared with
// top one by one: some may have started since, at top or after it.
func (c *channelMedium) recheckTop(top StreamPosition) {
	if c.closed() {
		return
	}
	if c.repairRunning() {
		c.node.afterPositionRecheckPause(func() { c.recheckTop(top) })
		return
	}
	c.mu.RLock()
	received := c.receivedLocked(top)
	c.mu.RUnlock()
	if received {
		return
	}
	c.node.recheckPositions(c.channel, top)
}

// startPositionRecheck starts the pause for a subscription found behind top. The
// check is done then, its time is nowUnix: the comparison after the pause always
// has a result. If the subscription moved during the check nothing is started,
// it is checked again later.
func (c *Client) startPositionRecheck(ch string, subGen uint64, position, top StreamPosition, nowUnix int64) {
	c.mu.Lock()
	chCtx, ok := c.channels[ch]
	if !ok || chCtx.subGen != subGen || chCtx.streamPosition != position {
		c.mu.Unlock()
		return
	}
	chCtx.positionCheckTime = nowUnix
	c.channels[ch] = chCtx
	c.mu.Unlock()
	c.node.afterPositionRecheckPause(func() { c.recheckPosition(ch, subGen, top) })
}

// recheckPosition runs after the pause.
func (c *Client) recheckPosition(ch string, subGen uint64, top StreamPosition) {
	if c.node.gapRepairRunning(ch) {
		// The repair may hold what the client misses. It ends soon: with the
		// publications, or with insufficient state.
		c.node.afterPositionRecheckPause(func() { c.recheckPosition(ch, subGen, top) })
		return
	}
	c.comparePosition(ch, subGen, top)
}

// comparePosition ends a subscription with insufficient state if it is still
// behind top. A non-zero subGen restricts it to that subscription.
func (c *Client) comparePosition(ch string, subGen uint64, top StreamPosition) {
	c.mu.Lock()
	defer c.mu.Unlock()
	chCtx, ok := c.channels[ch]
	if c.status == statusClosed || !ok || subGen != 0 && chCtx.subGen != subGen ||
		!channelHasFlag(chCtx.flags, flagSubscribed) || !channelHasFlag(chCtx.flags, flagPositioning) {
		return
	}
	serverSide := channelHasFlag(chCtx.flags, flagServerSide)
	if channelHasFlag(chCtx.flags, flagInsufficientState) || !chCtx.streamPosition.isBehind(top) {
		return
	}
	if c.node.logger.enabled(LogLevelDebug) {
		c.node.logger.log(newLogEntry(LogLevelDebug, "client insufficient state from periodic check", map[string]any{"channel": ch, "user": c.user, "client": c.uid, "offset": chCtx.streamPosition.Offset, "topOffset": top.Offset}))
	}
	c.insufficientStateLocked(ch, chCtx.subGen, serverSide)
}
