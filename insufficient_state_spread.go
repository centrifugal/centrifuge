package centrifuge

import (
	"errors"
	"math"
	"math/rand/v2"
	"time"

	"github.com/centrifugal/protocol"
)

// Spreading insufficient states over time (Config.GetInsufficientStateMaxDelay).
//
// When PUB/SUB loses publications, all subscribers of the affected channels get
// insufficient state at once, and all of them resubscribe and recover at once.
// With a max delay each one waits a random part of it first. A waiting
// subscription is marked with flagInsufficientState in the critical section which
// detected the loss and gets no publications from then on: the client recovers
// them, in order, when it resubscribes. Only the mark is set there. The max delay
// is asked for afterwards, without locks: an application's function may use the
// client. A subscription which has none is marked too and ended at once.
//
// The wait of a client-side subscription ends with an unsubscribe of exactly that
// subscription. Server-side subscriptions end with a disconnect, so the
// connection has one wait for all of them: with one for each, a connection with
// many channels would get the shortest of many random delays. Its timer
// disconnects if any server-side subscription is marked by then, whichever
// started it.
//
// A subscription ahead of the stream top never waits: the stream went back in the
// same epoch (Redis lost writes) and gives the offsets out again. The client is
// told at once, while recovery still sees that its position does not exist. After
// a wait the stream could have passed the position, and the client would count as
// recovered without the new publications at the offsets it has. If the stream goes
// back during a wait, a publication with an offset the client has already ends it.

// errStreamWentBack: the position is invalid as it is ahead of the stream top.
// Only returned with Config.GetInsufficientStateMaxDelay.
var errStreamWentBack = errors.New("stream went back")

func (s StreamPosition) isAheadOf(top StreamPosition) bool {
	return s.Epoch == top.Epoch && s.Epoch != "" && s.Offset > top.Offset
}

// heldByInsufficientStateLocked tells whether a waiting subscription holds back
// the publication. With insufficient state of the whole channel (broadcast with
// the offset math.MaxUint64 and the stream top read) it also ends the wait of a
// subscription which is ahead of the top, or tells the client without a wait.
//
// A publication with an offset the client has already ends the wait too: the
// stream went back, or PUB/SUB delivered an old publication late, then the client
// is only told earlier. Not one which exceeds the max lag: PUB/SUB which lags
// delivers many old ones, to all clients which wait because of the lag.
func (c *Client) heldByInsufficientStateLocked(ch string, chCtx ChannelContext, pub *protocol.Publication, sp StreamPosition, maxLagExceeded bool) bool {
	waits := channelHasFlag(chCtx.flags, flagInsufficientState)
	wentBack := false
	if pub.Offset == math.MaxUint64 {
		wentBack = channelHasFlag(chCtx.flags, flagPositioning) && chCtx.streamPosition.isAheadOf(sp)
	} else if waits && pub.Offset > 0 && !maxLagExceeded {
		wentBack = sp.Epoch == chCtx.streamPosition.Epoch && pub.Offset <= chCtx.streamPosition.Offset
	}
	if wentBack {
		go c.tellInsufficientState(ch, chCtx.subGen, channelHasFlag(chCtx.flags, flagServerSide))
		return true
	}
	return waits
}

// insufficientStateLocked is handleInsufficientState for callers holding c.mu.
// With a max delay function it only marks the subscription here, the rest is done
// without locks by endInsufficientState.
func (c *Client) insufficientStateLocked(ch string, subGen uint64, serverSide bool) {
	if c.node.config.GetInsufficientStateMaxDelay == nil {
		go c.tellInsufficientState(ch, subGen, serverSide)
		return
	}
	chCtx, ok := c.channels[ch]
	if !ok || subGen != 0 && chCtx.subGen != subGen {
		return // it ended: nothing to tell
	}
	if !channelHasFlag(chCtx.flags, flagSubscribed) || !channelHasFlag(chCtx.flags, flagPositioning) {
		go c.tellInsufficientState(ch, subGen, serverSide)
		return
	}
	if channelHasFlag(chCtx.flags, flagInsufficientState) {
		return // it waits already
	}
	chCtx.flags |= flagInsufficientState
	c.channels[ch] = chCtx
	go c.endInsufficientState(ch, chCtx.subGen, serverSide)
}

// endInsufficientState ends a marked subscription: after a random delay, or at
// once if the channel has none. It calls the function of an application, so no
// locks may be held.
func (c *Client) endInsufficientState(ch string, subGen uint64, serverSide bool) {
	maxDelay := c.node.config.GetInsufficientStateMaxDelay(ch)
	if maxDelay <= 0 {
		c.tellInsufficientState(ch, subGen, serverSide)
		return
	}
	delay := rand.N(maxDelay) //nolint:gosec // Spreads load. Not security-sensitive.
	if c.node.logger.enabled(LogLevelDebug) {
		c.node.logger.log(newLogEntry(LogLevelDebug, "client insufficient state delayed", map[string]any{"channel": ch, "user": c.user, "client": c.uid, "delay": delay.String()}))
	}
	if c.isAsyncUnsubscribe(serverSide) {
		time.AfterFunc(delay, func() { c.tellInsufficientState(ch, subGen, serverSide) })
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	if !c.insufficientStateAt.IsZero() && !c.insufficientStateAt.After(now.Add(maxDelay)) {
		return // the pending timer is early enough
	}
	c.insufficientStateAt = now.Add(delay)
	time.AfterFunc(delay, c.disconnectInsufficientState)
}

// disconnectInsufficientState ends the wait of the server-side subscriptions.
func (c *Client) disconnectInsufficientState() {
	c.mu.Lock()
	c.insufficientStateAt = time.Time{}
	waits := false
	for _, chCtx := range c.channels {
		if channelHasFlag(chCtx.flags, flagInsufficientState) && channelHasFlag(chCtx.flags, flagServerSide) {
			waits = true
			break
		}
	}
	c.mu.Unlock()
	if waits {
		c.handleInsufficientStateDisconnect()
	}
}
