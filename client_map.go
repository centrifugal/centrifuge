package centrifuge

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/centrifugal/centrifuge/internal/convert"
	"github.com/centrifugal/centrifuge/internal/filter"
	"github.com/centrifugal/centrifuge/internal/recovery"

	"github.com/centrifugal/protocol"
	"github.com/centrifugal/protocol/cfjson"
)

// Map subscriptions provide synchronized state across clients. Unlike normal pub/sub
// subscriptions, map subscriptions maintain a state of key-value entries plus a stream
// of changes for recovery.
//
// Subscription protocol phases:
//
//  1. State phase: Client paginates through current key-value state. Each response
//     includes a stream position (offset/epoch) marking the state's point in time.
//
//  2. Stream phase (optional): Client paginates through stream history to catch up on
//     changes since the state was taken. May skip if state is up-to-date.
//
//  3. Live phase: Server coordinates the transition to real-time:
//     - Starts buffering pub/sub messages before subscribing
//     - Subscribes to pub/sub channel
//     - Reads final stream catch-up since client's position
//     - Merges stream with buffered messages (deduplication by offset)
//     - Sends merged publications to client and enables live updates
//
// This buffering mechanism ensures no messages are lost during the gap between
// the final stream read and pub/sub subscription becoming active.
//
// Key differences from normal subscriptions:
//
// EnablePositioning and EnableRecovery are auto-set from the channel's Mode
// (configured in MapChannelOptions via GetMapChannelOptions resolver):
//
//   - MapModeEphemeral: Streamless mode. No stream history is maintained.
//     State is always available, but recovery on reconnect requires a full state re-sync.
//     CAS (ExpectedPosition) and Version-based dedup are not available.
//     EnablePositioning and EnableRecovery are both set to false.
//
//   - MapModeRecoverable / MapModePersistent: Stream mode. Publications are tracked with
//     offsets, stream history is maintained, and clients can recover missed publications
//     on reconnect. CAS and Version features are available.
//     EnablePositioning and EnableRecovery are both set to true.
//
// When Type is SubscriptionTypeMap in SubscribeOptions, the subscription gets:
//   - State delivery (always)
//   - Stream position tracking (if Mode.HasStream())
//   - Stream-based recovery (if Mode.HasStream())
//   - Delta compression support for stream catch-up (if negotiated)
//   - Tags filtering for stream and live publications (if allowed)
//
// Map Presence Subscriptions
//
// Map presence subscriptions allow clients to watch who is online in a channel.
// They are a special type of map subscription that tracks client or user presence.
//
// Presence is configured using full channel names:
//
//   - MapClientPresenceChannel (e.g., "presence-clients:game1") - When set, client presence
//     is published to this channel. Each entry is keyed by client ID and contains
//     full ClientInfo. Use for tracking individual connections.
//
//   - MapUserPresenceChannel (e.g., "presence-users:game1") - When set, user presence is
//     published to this channel. Each entry is keyed by user ID with minimal data.
//     Provides natural deduplication when users have multiple connections.
//
// Authorization flow:
//
// Presence subscriptions go through OnSubscribe handler with SubscribeEvent.Type set
// to SubscriptionTypeMap (same as map data subscriptions). The handler can use the
// channel name to distinguish presence channels from data channels.
//
// Client subscribes to presence channel -> OnSubscribe called with Type=SubscriptionTypeMap
// -> Handler returns SubscribeReply{Options: SubscribeOptions{Type: SubscriptionTypeMap}}
// -> Subscription proceeds
//
// Presence data lifecycle:
//
//   - On subscribe (with configured presence prefix): presence published
//   - Periodically refreshed via TTL to handle connection drops
//   - On unsubscribe/disconnect: presence removed (with stream entry for real-time notification)
//   - TTL expiration: automatic cleanup if client disappears without clean disconnect

// Map subscription phase constants.
const (
	MapPhaseLive   int32 = 0 // Join live pub/sub, switch to real-time streaming (default)
	MapPhaseStream int32 = 1 // Paginating over stream (history catch-up)
	MapPhaseState  int32 = 2 // Paginating over state (map state)
)

// subscribeResultTypeMap is the Type value for map subscriptions in protocol.SubscribeResult.
const subscribeResultTypeMap = 1

const (
	// defaultMapPageSize is the default page size when client does not specify one.
	defaultMapPageSize = 100
	// defaultMapMinPageSize is the default minimum page size for map pagination.
	defaultMapMinPageSize = 100
	// defaultMapMaxPageSize is the default maximum page size for map pagination.
	defaultMapMaxPageSize = 1000
)

// validateAndCreateTagsFilter validates the tags filter from the request and creates a tagsFilter.
// Returns (nil, nil) if req.Tf is nil. Returns (nil, error) if validation fails.
func (c *Client) validateAndCreateTagsFilter(req *protocol.SubscribeRequest, allowTagsFilter bool, channel string) (*tagsFilter, error) {
	if req.Tf == nil {
		return nil, nil
	}
	if !allowTagsFilter {
		c.node.logger.log(newLogEntry(LogLevelInfo, "tags filter not allowed for map channel", map[string]any{
			"channel": channel, "user": c.user, "client": c.uid,
		}))
		return nil, ErrorBadRequest
	}
	if err := filter.Validate(req.Tf); err != nil {
		c.node.logger.log(newLogEntry(LogLevelInfo, "invalid tags filter for map channel", map[string]any{
			"channel": channel, "user": c.user, "client": c.uid,
		}))
		return nil, ErrorBadRequest
	}
	return &tagsFilter{
		filter: req.Tf,
		hash:   filter.Hash(req.Tf),
	}, nil
}

// escapeStateForDelta JSON-escapes Data in state publications for delta-enabled JSON
// transport. This ensures the client receives data as JSON strings (matching the format
// used for real-time and recovered publications), so it can store exact bytes for delta.
func escapeStateForDelta(pubs []*protocol.Publication, deltaEnabled bool, isJSON bool) []*protocol.Publication {
	if !deltaEnabled || !isJSON {
		return pubs
	}
	for i, pub := range pubs {
		if len(pub.Data) > 0 {
			pubs[i] = copyMapPubWithData(pub, cfjson.AppendString(nil, convert.BytesToString(pub.Data)), false)
		}
	}
	return pubs
}

// mapSubscribeState tracks state for map subscriptions that are still loading.
// Each one is the reservation of a subscribe attempt SubscribeHandler allowed
// (only a request which called SubscribeHandler installs one, see
// mapSubscribeAttempt), so whoever removes it without committing it ends the
// attempt with endSubscribeAttempt.
type mapSubscribeState struct {
	options             SubscribeOptions // From OnSubscribe callback
	clientSideRefresh   bool             // From OnSubscribe callback: the client refreshes the subscription
	epoch               string           // Epoch from first response (for validation)
	offset              uint64           // Offset from first state page (frozen for consistency)
	startedAt           int64            // UnixNano when catch-up started (for timeout)
	streamStart         uint64           // Stream top captured on first stream request
	offsetCaptured      bool             // True after offset is captured (since 0 is valid offset)
	streamStartCaptured bool             // True after streamStart is captured (since 0 is valid offset)
	isPresence          bool             // True if this is a presence subscription
	subscribingCh       chan struct{}    // Closed when subscription completes (for race handling)
	subGen              uint64           // Subscription generation, stable from this reservation through the live c.channels entry and the hub subInfo. See subInfo.subGen.
	tagsFilter          *tagsFilter      // Client tags filter for state/stream publications
	serverTagsFilter    *tagsFilter      // Server tags filter for state/stream publications
	// join is set for a streamless map, which joins PUB/SUB before its first state
	// page is read, see joinStreamlessMap. Guarded by c.mu.
	join *mapLoadJoin
}

// mapLoadJoin is the PUB/SUB subscription of a streamless map which is loading:
// its publications are queued until the load is live.
type mapLoadJoin struct {
	sub    subInfo
	buf    *recovery.Buffer[pendingPublication]
	chanID int64
	// expire ends a load which the client abandoned, nil without catch-up timeout.
	expire *time.Timer
}

// newMapSubInfo builds the hub entry of a map subscription and negotiates its
// delta type. Delta compression isn't used together with tags filters, as for
// stream subscriptions (see subscribeCmd).
func (c *Client) newMapSubInfo(req *protocol.SubscribeRequest, opts SubscribeOptions, subGen uint64, tf, serverTf *tagsFilter) subInfo {
	sub := subInfo{
		client: c, deltaType: deltaTypeNone, isMap: true, subGen: subGen, pushJoinLeave: opts.PushJoinLeave,
		useID:      opts.AllowChannelCompaction && req.Flag&subscriptionFlagChannelCompression != 0,
		tagsFilter: tf, serverTagsFilter: serverTf,
	}
	if dt := DeltaType(req.Delta); req.Delta != "" && tf == nil && serverTf == nil && slices.Contains(opts.AllowedDeltaTypes, dt) {
		sub.deltaType = dt
	}
	return sub
}

// joinStreamlessMap subscribes a loading streamless map to its channel. There is
// no stream to catch up from after the load, so this must come before the first
// state page is read: an update is then in the pages read after it, or in the
// queue, or in both. The queue is written after the last page, and the last
// update of a key comes last in it, so the client ends up with the current state.
// Whoever removes the reservation undoes it with leaveStreamlessMap.
func (c *Client) joinStreamlessMap(req *protocol.SubscribeRequest, state *mapSubscribeState) error {
	channel := req.Channel
	join := &mapLoadJoin{sub: c.newMapSubInfo(req, state.options, state.subGen, state.tagsFilter, state.serverTagsFilter)}
	join.buf = c.pubSubSync.StartQueueingLatest(channel, pendingPublicationKey, pendingPublicationFiltered)
	chanID, err := c.node.addSubscription(channel, join.sub)
	if err != nil {
		c.pubSubSync.CancelBuffering(join.buf)
		c.cleanupMapSubscribingState(channel, state)
		c.node.logger.log(newErrorLogEntry(err, "error adding map subscription", map[string]any{
			"channel": channel, "user": c.user, "client": c.uid,
		}))
		var clientErr *Error
		if errors.As(err, &clientErr) && !errors.Is(clientErr, ErrorInternal) {
			return clientErr
		}
		return ErrorInternal
	}
	join.chanID = chanID
	chOpts, _ := c.node.resolveMapChannelOptions(channel)
	c.mu.Lock()
	owned := c.mapSubscribing[channel] == state
	if owned {
		state.join = join
		if timeout := mapCatchUpTimeout(chOpts); timeout > 0 {
			join.expire = time.AfterFunc(timeout, func() { c.expireStreamlessMap(channel, state) })
		}
	}
	c.mu.Unlock()
	if !owned {
		// The reservation was removed meanwhile, by close() or an unsubscribe.
		c.leaveStreamlessMap(channel, join)
		return ErrorInternal
	}
	return nil
}

// leaveStreamlessMap undoes joinStreamlessMap for a load which doesn't go live.
// It does nothing to a later subscription of the channel. Must be called
// without c.mu.
func (c *Client) leaveStreamlessMap(channel string, join *mapLoadJoin) {
	if join == nil {
		return
	}
	join.stopExpire()
	c.pubSubSync.CancelBuffering(join.buf)
	_ = c.node.removeSubscription(channel, c, join.sub.subGen)
}

func (j *mapLoadJoin) stopExpire() {
	if j.expire != nil {
		j.expire.Stop()
	}
}

// expireStreamlessMap ends a streamless map load past the catch-up timeout. It
// holds a subscription and a queue, so it can't wait for the client's next map
// subscribe request as the reservation of another load does
// (sweepExpiredMapSubscribing).
func (c *Client) expireStreamlessMap(channel string, state *mapSubscribeState) {
	c.mu.Lock()
	if c.mapSubscribing[channel] != state {
		c.mu.Unlock()
		return
	}
	if _, inRequest := c.mapPaginationLocks[channel]; inRequest {
		// A request which started in time may still finish the load.
		state.join.expire.Reset(time.Second)
		c.mu.Unlock()
		return
	}
	c.sweepMapSubscribingLocked(channel, state, time.Now().UnixNano())
	c.signalLocked()
	c.mu.Unlock()
	c.leaveStreamlessMap(channel, state.join)
	c.endSubscribeAttempt(channel, nil, nil)
}

// mapSubscribeAttempt is passed down the phase handlers by a map subscribe
// request which SubscribeHandler allowed: such a request must install its own
// mapSubscribing reservation, while a continuation request (nil attempt) must
// find an existing one. Until reserved is set, the attempt is ended by the
// subscribe callback (finish), and subscribeTracking.mapSubscribePending marks
// the channel: other subscribes and unsubscribes can't see the attempt before it
// reserves.
type mapSubscribeAttempt struct {
	client   *Client
	channel  string
	answered bool // The SubscribeCallback was invoked. Guarded by c.mu.
	reserved bool
}

// start marks the channel for the attempt's SubscribeHandler call. It returns
// an error instead on a closed client or a channel another subscribe attempt
// holds (it may have reserved after the request was validated), and mustWait
// true instead of marking while mustWaitAttemptEndsLocked.
func (a *mapSubscribeAttempt) start(waitDeadline *time.Time) (mustWait bool, err error) {
	c := a.client
	c.mu.Lock()
	defer c.mu.Unlock()
	_, inChannels := c.channels[a.channel]
	_, inMapSubscribing := c.mapSubscribing[a.channel]
	if inChannels || inMapSubscribing || c.mapSubscribePendingLocked(a.channel) {
		return false, ErrorAlreadySubscribed
	}
	if c.status == statusClosed {
		return false, DisconnectConnectionClosed
	}
	if c.mustWaitAttemptEndsLocked(a.channel, waitDeadline) {
		return true, nil
	}
	c.trackingLocked().mapSubscribePending.add(a.channel)
	return false, nil
}

// unregisterLocked undoes start, waking waitChannelMapSubscribePending. Called
// under c.mu.
func (a *mapSubscribeAttempt) unregisterLocked() {
	a.client.tracking.mapSubscribePending.remove(a.channel)
	a.client.signalLocked()
}

// waitAllMapSubscribesPending waits at most timeout until no map subscribe of
// the client is in SubscribeHandler. Called by close().
func (c *Client) waitAllMapSubscribesPending(timeout time.Duration) {
	c.mu.RLock()
	pending := c.tracking != nil && len(c.tracking.mapSubscribePending) > 0
	c.mu.RUnlock()
	if !pending {
		return
	}
	if !c.waitUntil(func() bool { return len(c.tracking.mapSubscribePending) == 0 }, timeout) {
		c.node.logger.log(newLogEntry(LogLevelInfo, "timeout waiting for map subscribe to finish", map[string]any{"user": c.user, "client": c.uid}))
	}
}

// waitChannelMapSubscribePending waits at most timeout until a map subscribe of
// the channel in SubscribeHandler reserved the channel or ended: an unsubscribe
// calls it, since the attempt holds no reservation it could remove before. Like
// the wait for a regular subscribe in progress, it disconnects the client when
// it times out: the attempt may still become a subscription after the
// unsubscribe.
func (c *Client) waitChannelMapSubscribePending(channel string, timeout time.Duration) {
	c.mu.RLock()
	pending := c.mapSubscribePendingLocked(channel)
	c.mu.RUnlock()
	if !pending {
		return
	}
	if !c.waitUntil(func() bool { return !c.mapSubscribePendingLocked(channel) }, timeout) {
		go func() {
			_ = c.close(DisconnectServerError)
		}()
		c.node.logger.log(newLogEntry(LogLevelInfo, "timeout waiting for map subscribe to finish", map[string]any{"channel": channel, "user": c.user, "client": c.uid}))
	}
}

// reserve records that the attempt installed its reservation, which close() and
// other subscribes see from now on, and whose remover ends the attempt. Called
// under c.mu.
func (a *mapSubscribeAttempt) reserve() {
	if a != nil {
		a.reserved = true
		a.unregisterLocked()
	}
}

// finish unregisters the SubscribeHandler call of an attempt which did not
// reserve, ending it (end: SubscribeHandler allowed it) in the same critical
// section, so that close() and a new subscribe to the channel see one or the
// other.
func (a *mapSubscribeAttempt) finish(end bool) {
	c := a.client
	c.mu.Lock()
	if a.reserved {
		c.mu.Unlock()
		return
	}
	if end {
		c.addAttemptEndLocked(a.channel)
	}
	a.unregisterLocked()
	c.mu.Unlock()
	if end {
		c.endSubscribeAttempt(a.channel, nil, nil)
	}
}

// handleMapSubscribeCommand handles the full map subscribe command flow:
// validates, checks for continuation, calls OnSubscribe handler for initial requests.
func (c *Client) handleMapSubscribeCommand(
	req *protocol.SubscribeRequest,
	cmd *protocol.Command,
	started time.Time,
	rw *replyWriter,
) error {
	if c.eventHub.subscribeHandler == nil {
		return ErrorNotAvailable
	}

	_, _, replyError, disconnect := c.validateSubscribeRequest(req, nil)
	if disconnect != nil || replyError != nil {
		if disconnect != nil {
			return *disconnect
		}
		return replyError
	}

	// Sweep expired catch-ups on other channels. Handles abandoned catch-ups where
	// the client stopped sending requests but stayed connected. The current channel
	// is skipped — its expiry is checked below with a proper DisconnectStale.
	c.sweepExpiredMapSubscribing(req.Channel)
	if c.sweptMapContinuation(req) {
		c.node.logger.log(newLogEntry(LogLevelInfo, "map subscribe catch-up timeout", map[string]any{
			"channel": req.Channel, "user": c.user, "client": c.uid,
		}))
		return DisconnectSlow
	}

	// For map subscription continuation requests (pagination or non-state phase with existing state),
	// bypass the OnSubscribe callback - we already authorized on the first request.
	c.mu.RLock()
	state, hasState := c.mapSubscribing[req.Channel]
	c.mu.RUnlock()

	if req.Cursor != "" {
		if !hasState {
			return c.mapContinuationError(req.Channel)
		}
		catchUpChOpts, _ := c.node.resolveMapChannelOptions(req.Channel)
		if c.isMapCatchUpExpired(state, catchUpChOpts) {
			c.node.logger.log(newLogEntry(LogLevelInfo, "map subscribe catch-up timeout", map[string]any{
				"channel": req.Channel, "user": c.user, "client": c.uid,
			}))
			c.cleanupMapSubscribing(req.Channel)
			return DisconnectSlow
		}
		reply := SubscribeReply{Options: state.options, ClientSideRefresh: state.clientSideRefresh}
		if handleErr := c.handleMapSubscribe(req, reply, nil, cmd, started, rw); handleErr != nil {
			c.writeDisconnectOrErrorFlush(req.Channel, protocol.FrameTypeSubscribe, cmd, handleErr, started, rw)
		}
		return nil
	}

	if req.Phase != MapPhaseState && hasState {
		catchUpChOpts, _ := c.node.resolveMapChannelOptions(req.Channel)
		if c.isMapCatchUpExpired(state, catchUpChOpts) {
			c.node.logger.log(newLogEntry(LogLevelInfo, "map subscribe catch-up timeout", map[string]any{
				"channel": req.Channel, "user": c.user, "client": c.uid,
			}))
			c.cleanupMapSubscribing(req.Channel)
			return DisconnectSlow
		}
		reply := SubscribeReply{Options: state.options, ClientSideRefresh: state.clientSideRefresh}
		if handleErr := c.handleMapSubscribe(req, reply, nil, cmd, started, rw); handleErr != nil {
			c.writeDisconnectOrErrorFlush(req.Channel, protocol.FrameTypeSubscribe, cmd, handleErr, started, rw)
		}
		return nil
	}

	event := SubscribeEvent{
		Channel: req.Channel,
		Token:   req.Token,
		Data:    req.Data,
		Type:    SubscriptionType(req.Type),
	}

	// No reservation cleanup here: map subscribes reserve c.mapSubscribing, not
	// c.channels (validateSubscribeRequest returns before the regular install for
	// Type >= 1), and c.channels is only written by commitSubscription — which is
	// followed by a nil return on every path. So there is never a c.channels entry
	// of this subscribe's to undo, and removing "the entry for this channel" could
	// only delete a reservation belonging to a different, concurrent subscribe.
	// The map reservation and hub entry are rolled back inside the phase handlers,
	// identity-matched via cleanupMapSubscribingState.
	// Once the attempt reserved, whoever removes the reservation ends it.
	attempt := &mapSubscribeAttempt{client: c, channel: req.Channel}
	cb := func(reply SubscribeReply, err error) {
		c.mu.Lock()
		if attempt.answered {
			c.mu.Unlock()
			c.node.logger.log(newLogEntry(LogLevelError, "subscribe callback invoked more than once", map[string]any{"channel": req.Channel, "user": c.user, "client": c.uid}))
			return
		}
		attempt.answered = true
		closed := c.status == statusClosed
		c.mu.Unlock()

		replyErr := err
		if err == nil {
			switch {
			case closed:
				// The client is closed. The disconnect reply only completes the
				// command (event, metrics): the transport is closed.
				replyErr = DisconnectConnectionClosed
			case reply.Options.Type != event.Type:
				replyErr = ErrorBadRequest
			default:
				if _, _, expired := subscriptionExpiration(reply.Options.ExpireAt, reply.ClientSideRefresh); expired {
					c.node.logger.log(newLogEntry(LogLevelInfo, "subscription expiration must be greater than now", map[string]any{"channel": req.Channel, "client": c.uid, "user": c.UserID()}))
					replyErr = ErrorExpired
				} else {
					replyErr = c.handleMapSubscribe(req, reply, attempt, cmd, started, rw)
				}
			}
		}
		// An allowed attempt which did not reserve ends here. Before the reply: a
		// client subscribing again once it got the reply must not find this
		// attempt pending, but its ending (waitAttemptEnds).
		attempt.finish(err == nil && (closed || replyErr != nil))
		if replyErr != nil {
			c.writeDisconnectOrErrorFlush(req.Channel, protocol.FrameTypeSubscribe, cmd, replyErr, started, rw)
		}
	}

	var waitDeadline time.Time
	for {
		mustWait, err := attempt.start(&waitDeadline)
		if err != nil {
			return err
		}
		if !mustWait {
			break
		}
		c.waitAttemptEnds(req.Channel, waitDeadline)
	}
	c.eventHub.subscribeHandler(event, cb)
	return nil
}

// handleMapSubscribe routes map subscription requests to the appropriate phase handler.
// This is called after OnSubscribe callback has authorized the map subscription.
func (c *Client) handleMapSubscribe(
	req *protocol.SubscribeRequest,
	reply SubscribeReply,
	attempt *mapSubscribeAttempt,
	cmd *protocol.Command,
	started time.Time,
	rw *replyWriter,
) error {
	channel := req.Channel

	// Auto-set positioning flags from Mode.
	chOpts, err := c.node.resolveMapChannelOptions(channel)
	if err == nil {
		// Checked here, not on every resolve: the position checks of a
		// subscription keep the meta alive, while publishing or resetting a
		// stream must work whatever the initial TTL.
		err = checkMetaTTLInitial("MetaTTLInitial", chOpts.MetaTTLInitial, c.node.config)
	}
	if err != nil {
		c.cleanupContinuationMapSubscribing(channel, attempt)
		return err
	}
	if chOpts.Mode.HasStream() {
		reply.Options.EnablePositioning = true
		reply.Options.EnableRecovery = true
	} else {
		reply.Options.EnablePositioning = false
		reply.Options.EnableRecovery = false
	}

	// Route based on phase.
	switch req.Phase {
	case MapPhaseState:
		return c.handleMapStatePhase(req, reply, attempt, cmd, started, rw)
	case MapPhaseStream:
		return c.handleMapStreamPhase(req, reply, attempt, cmd, started, rw)
	case MapPhaseLive:
		return c.handleMapLivePhase(req, reply, attempt, cmd, started, rw)
	default:
		c.cleanupContinuationMapSubscribing(channel, attempt)
		c.node.logger.log(newLogEntry(LogLevelInfo, "invalid map phase", map[string]any{
			"channel": channel, "phase": req.Phase, "user": c.user, "client": c.uid,
		}))
		return ErrorBadRequest
	}
}

// handleMapStatePhase handles stateless state pagination.
func (c *Client) handleMapStatePhase(
	req *protocol.SubscribeRequest,
	reply SubscribeReply,
	attempt *mapSubscribeAttempt,
	cmd *protocol.Command,
	started time.Time,
	rw *replyWriter,
) error {
	channel := req.Channel

	// Acquire pagination lock for this channel.
	if !c.acquireMapPaginationLock(channel) {
		return ErrorConcurrentPagination
	}
	defer c.releaseMapPaginationLock(channel)

	// Track map subscription state on first state request (no cursor).
	if req.Cursor == "" {
		// Validate and store tags filter on first request.
		tf, err := c.validateAndCreateTagsFilter(req, reply.Options.AllowTagsFilter, channel)
		if err != nil {
			return err
		}
		c.mu.Lock()
		if c.status == statusClosed {
			// See errMapSubscribeClosed.
			c.mu.Unlock()
			return errMapSubscribeClosed
		}
		if c.mapSubscribing == nil {
			c.mapSubscribing = make(map[string]*mapSubscribeState)
		}
		if c.channelReservedLocked(channel) {
			c.mu.Unlock()
			return ErrorAlreadySubscribed
		}
		if _, exists := c.mapSubscribing[channel]; exists {
			// A concurrent initial subscribe for this channel installed its state
			// between validateSubscribeRequest's check and this lock (pagination
			// spans multiple commands, so the pagination lock alone does not close
			// that window). Overwriting would orphan the existing reservation's
			// subscribingCh — an unsubscribe waiting on it would hit the 5s timeout
			// and force-disconnect the client — and hand this request a generation
			// that no longer matches the map entry. Reject the duplicate, same as
			// the recovery-mode guard in handleMapStreamPhase.
			c.mu.Unlock()
			return ErrorAlreadySubscribed
		}
		stf, err := newServerTagsFilter(reply.Options.ServerTagsFilter)
		if err != nil {
			c.mu.Unlock()
			c.logInvalidServerTagsFilter(channel, err)
			return ErrorInternal
		}
		c.mapSubscribing[channel] = &mapSubscribeState{
			options:           reply.Options,
			clientSideRefresh: reply.ClientSideRefresh,
			startedAt:         time.Now().UnixNano(),
			isPresence:        reply.Options.Type.IsMapPresence(),
			subscribingCh:     make(chan struct{}),
			subGen:            c.subGenCounter.Add(1),
			tagsFilter:        tf,
			serverTagsFilter:  stf,
		}
		state := c.mapSubscribing[channel]
		attempt.reserve()
		c.mu.Unlock()
		if !reply.Options.EnablePositioning && !reply.Options.EnableRecovery {
			if err := c.joinStreamlessMap(req, state); err != nil {
				return err
			}
		}
	} else {
		// Subsequent request - verify we have authorization.
		c.mu.RLock()
		state, ok := c.mapSubscribing[channel]
		c.mu.RUnlock()
		if !ok {
			c.node.logger.log(newLogEntry(LogLevelInfo, "map subscription not authorized", map[string]any{
				"channel": channel, "user": c.user, "client": c.uid,
			}))
			return c.mapContinuationError(channel)
		}
		// Use stored options.
		reply.Options = state.options
	}

	// Build read options.
	chOpts, _ := c.node.resolveMapChannelOptions(channel)
	limit := c.getMapPageSize(req, chOpts)

	opts := MapReadStateOptions{
		AllowCached: true, // Use cache for subscription state delivery
		Cursor:      req.Cursor,
		Limit:       limit,
		Asc:         req.Asc,
	}

	// If client provided position, validate epoch.
	if req.Offset > 0 || req.Epoch != "" {
		opts.Revision = &StreamPosition{
			Offset: req.Offset,
			Epoch:  req.Epoch,
		}
	}

	// Read state page.
	stateResult, err := c.node.MapStateRead(c.ctx, channel, opts)
	if err != nil {
		if errors.Is(err, ErrorUnrecoverablePosition) {
			c.cleanupMapSubscribing(channel)
			return ErrorUnrecoverablePosition
		}
		c.node.logger.log(newErrorLogEntry(err, "error reading map state", map[string]any{
			"channel": channel, "user": c.user, "client": c.uid,
		}))
		c.cleanupMapSubscribing(channel)
		return ErrorInternal
	}
	pubs := stateResult.Publications
	streamPos := stateResult.Position
	nextCursor := stateResult.Cursor

	// Get state for tags filter and epoch update.
	c.mu.RLock()
	state := c.mapSubscribing[channel]
	c.mu.RUnlock()

	// Capture epoch and offset on first page (frozen for consistency).
	// The offset is used to return a consistent value on all subsequent pages,
	// ensuring the stream catch-up starts from where the first state page was read.
	if req.Cursor == "" && state != nil {
		c.mu.Lock()
		state.epoch = streamPos.Epoch
		state.offset = streamPos.Offset
		state.offsetCaptured = true
		c.mu.Unlock()
	}

	// Filter state entries modified after client's position (for subsequent pages).
	// This ensures entries that were updated after the first page was read don't appear
	// in later pages, which would cause duplicates when client catches up from stream.
	if opts.Revision != nil {
		filteredPubs := make([]*Publication, 0, len(pubs))
		for _, pub := range pubs {
			// Keep entries with offset <= client's saved offset.
			// These are guaranteed to not appear in stream catch-up.
			if pub.Offset <= opts.Revision.Offset {
				filteredPubs = append(filteredPubs, pub)
			}
		}
		pubs = filteredPubs
	}

	// Apply server tags filter to state publications.
	if state != nil && state.serverTagsFilter != nil {
		filteredPubs := make([]*Publication, 0, len(pubs))
		for _, pub := range pubs {
			match, _ := filter.Match(state.serverTagsFilter.filter, pub.Tags)
			if match {
				filteredPubs = append(filteredPubs, pub)
			}
		}
		pubs = filteredPubs
	}
	// Apply client tags filter to state publications.
	if state != nil && state.tagsFilter != nil {
		filteredPubs := make([]*Publication, 0, len(pubs))
		for _, pub := range pubs {
			match, _ := filter.Match(state.tagsFilter.filter, pub.Tags)
			if match {
				filteredPubs = append(filteredPubs, pub)
			}
		}
		pubs = filteredPubs
	}

	// Check for direct STATE→LIVE transition on last page.
	if nextCursor == "" {
		if state == nil {
			// The reservation was removed during MapStateRead: by close(), or by a
			// sweep of another channel's subscribe (unsubscribes wait for the
			// pagination lock). The catch-up timed out then, so the reply is the
			// one its own request would get.
			c.mu.RLock()
			closed := c.status == statusClosed
			c.mu.RUnlock()
			if closed {
				return nil
			}
			return DisconnectSlow
		}
		positioning := state.options.EnablePositioning || state.options.EnableRecovery

		// Use frozen offset from first page when available (multi-page pagination).
		// stateResult.Position reflects the stream top at the time of THIS page read,
		// but publications made during pagination won't appear in state pages AND would
		// be missed by stream catch-up if we use the current page's offset. The frozen
		// offset from the first page ensures stream catch-up covers the full gap.
		effectivePos := streamPos
		if state.offsetCaptured && req.Cursor != "" {
			effectivePos = StreamPosition{Offset: state.offset, Epoch: state.epoch}
		}

		if !positioning {
			// Streamless: always go LIVE on last page (no stream to paginate through).
			return c.handleMapStateToLive(req, reply, state, cmd, started, rw, pubs, effectivePos)
		}
		// Positioned: skip STREAM phase if stream hasn't advanced much.
		currentStreamPos, err := c.node.mapStreamPosition(c.ctx, channel)
		if err == nil {
			// Use limit as threshold - if stream is within one page, go LIVE.
			if effectivePos.Offset+uint64(limit) >= currentStreamPos.Offset {
				return c.handleMapStateToLive(req, reply, state, cmd, started, rw, pubs, effectivePos)
			}
		}
		// If error or stream too far ahead, fall through to normal STATE response.
	}

	// Use frozen offset from first page for consistency. On subsequent pages,
	// stream.Top() may have advanced, but we return the first page's offset so
	// the client's stream catch-up starts from a consistent point.
	responseOffset := streamPos.Offset
	if state != nil && state.offsetCaptured && req.Cursor != "" {
		responseOffset = state.offset
	}

	// Build response.
	res := &protocol.SubscribeResult{
		Type:   subscribeResultTypeMap,
		Phase:  MapPhaseState,
		Cursor: nextCursor,
		Epoch:  streamPos.Epoch,
		Offset: responseOffset,
	}

	// Convert state entries (use State field, not Publications).
	stateProtos := make([]*protocol.Publication, 0, len(pubs))
	for _, pub := range pubs {
		stateProtos = append(stateProtos, pubToProto(pub))
	}
	// JSON-escape state data for delta-enabled JSON transport so the client can
	// store exact bytes for subsequent delta application.
	deltaWillBeEnabled := req.Delta != "" && state != nil && state.tagsFilter == nil && state.serverTagsFilter == nil && slices.Contains(state.options.AllowedDeltaTypes, DeltaType(req.Delta))
	res.State = escapeStateForDelta(stateProtos, deltaWillBeEnabled, c.transport.Protocol() == ProtocolTypeJSON)

	return c.writeMapSubscribeReply(channel, cmd, res, started, rw)
}

// mapTransitionToLiveParams holds parameters that differ between the four
// methods that transition a map subscription to the live phase. The shared
// protocol (buffer -> subscribe -> stream-read -> merge -> respond -> finalize)
// is implemented once in handleMapTransitionToLive.
type mapTransitionToLiveParams struct {
	sincePosition             StreamPosition // Stream position to read from
	statePubs                 []*Publication // State publications for the response (nil when not applicable)
	isRecovery                bool           // Whether this is a recovery (sets WasRecovering/Recovered)
	tagsFilterFromState       *tagsFilter    // Inherited client tags filter from prior phase
	serverTagsFilterFromState *tagsFilter    // Inherited server tags filter from prior phase
	metricsAction             string         // Metrics action string
	// expectedState is the mapSubscribing reservation this transition started
	// from, or nil for a direct-to-LIVE recovery join that never ran a
	// STATE/STREAM phase. Non-nil: the transition proceeds only while that exact
	// reservation is still installed (a timed-out unsubscribe may have consumed
	// it, and a fresh subscribe may have re-reserved the channel with a new
	// generation). Nil: a reservation is installed on entry so the commit's
	// generation check and the unsubscribe wait-gate cover this path too.
	expectedState *mapSubscribeState
	// attempt is the subscribe attempt a direct-to-LIVE recovery join reserves
	// for (expectedState nil).
	attempt *mapSubscribeAttempt
}

// handleMapTransitionToLive implements the shared buffer-subscribe-read-merge protocol
// used by all four methods that transition a map subscription to the live phase:
// handleMapStateToLive, handleMapStreamToLive, and handleMapRecoveryJoin.
func (c *Client) handleMapTransitionToLive(
	req *protocol.SubscribeRequest,
	reply SubscribeReply,
	opts SubscribeOptions,
	isPresence bool,
	cmd *protocol.Command,
	started time.Time,
	rw *replyWriter,
	params mapTransitionToLiveParams,
) error {
	channel := req.Channel

	// One generation per map subscription attempt, taken from the mapSubscribing
	// reservation so it is stable from reservation through the live c.channels
	// entry and the hub subInfo. This lets a racing unsubscribe identity-match and
	// avoid clobbering a fresh concurrent map resubscribe (see subInfo.subGen).
	c.mu.Lock()
	var subGen uint64
	// ourState is the reservation this transition owns; every rollback below
	// identity-matches against it so a stalled transition can never tear down a
	// fresh resubscribe's reservation.
	var ourState *mapSubscribeState
	st, hasReservation := c.mapSubscribing[channel]
	if params.expectedState != nil {
		// State/stream → live: the transition must still own its reservation. A
		// timed-out unsubscribe may have consumed it — and a fresh subscribe may
		// have installed a new one — while this transition was in flight. Pointer
		// identity, same check unsubscribe and cleanupMapSubscribing use.
		if !hasReservation || st != params.expectedState {
			c.mu.Unlock()
			return ErrorInternal
		}
		subGen = st.subGen
		if subGen == 0 {
			// Reservation without a generation (hand-constructed in tests;
			// production phases always mint one). Stamp it so the commit's
			// identity check holds.
			subGen = c.subGenCounter.Add(1)
			st.subGen = subGen
		}
		ourState = st
	} else if hasReservation {
		// Direct-to-LIVE recovery join racing another subscribe that already
		// reserved the channel — reject the duplicate, same as the guards in the
		// state and stream phases.
		c.mu.Unlock()
		return ErrorAlreadySubscribed
	} else if c.status == statusClosed {
		// See errMapSubscribeClosed.
		c.mu.Unlock()
		return errMapSubscribeClosed
	} else if c.channelReservedLocked(channel) {
		c.mu.Unlock()
		return ErrorAlreadySubscribed
	} else {
		// Direct-to-LIVE recovery join: no STATE/STREAM phase ran, so no
		// reservation exists. Install one — it carries the generation the commit
		// identity-checks, and its subscribingCh lets a concurrent unsubscribe
		// wait for this transition instead of racing it. commitSubscription
		// consumes it (and the caller closes subscribingCh) on every exit path
		// below via cleanupMapSubscribing/commit.
		if c.mapSubscribing == nil {
			c.mapSubscribing = make(map[string]*mapSubscribeState)
		}
		subGen = c.subGenCounter.Add(1)
		ourState = &mapSubscribeState{
			options:           opts,
			clientSideRefresh: reply.ClientSideRefresh,
			startedAt:         time.Now().UnixNano(),
			isPresence:        isPresence,
			subscribingCh:     make(chan struct{}),
			subGen:            subGen,
			epoch:             req.Epoch,
			tagsFilter:        params.tagsFilterFromState,
			serverTagsFilter:  params.serverTagsFilterFromState,
		}
		c.mapSubscribing[channel] = ourState
		params.attempt.reserve()
	}
	c.mu.Unlock()

	// rollback undoes everything this transition installed, in the order the
	// rest of the file uses (buffer → hub → reservation). Identity-matched on
	// ourState and subGen so it is a no-op for state a concurrent resubscribe
	// owns.
	var pubSubBuf *recovery.Buffer[pendingPublication]
	rollback := func(cancelBuffering bool) {
		if cancelBuffering {
			c.pubSubSync.CancelBuffering(pubSubBuf)
		}
		_ = c.node.removeSubscription(channel, c, subGen)
		c.cleanupMapSubscribingState(channel, ourState)
	}

	// Build subscription info first, validate before subscribing.
	clientTf := params.tagsFilterFromState
	// Process tags filter if provided.
	if req.Tf != nil {
		tf, err := c.validateAndCreateTagsFilter(req, opts.AllowTagsFilter, channel)
		if err != nil {
			// Nothing added to the hub or buffered yet — only the reservation.
			c.cleanupMapSubscribingState(channel, ourState)
			return err
		}
		clientTf = tf
	}
	// Server tags filter is always inherited from the state set at subscribe time.
	sub := c.newMapSubInfo(req, opts, subGen, clientTf, params.serverTagsFilterFromState)
	c.mu.RLock()
	join := ourState.join
	c.mu.RUnlock()
	if join != nil {
		// Joined with the options of the first request.
		sub = join.sub
		join.stopExpire()
	}
	deltaEnabled := sub.deltaType != deltaTypeNone

	positioning := opts.EnablePositioning || opts.EnableRecovery

	// Start coordination: buffer -> add subscription -> read stream -> merge. A
	// streamless subscription has nothing to merge: its publications are queued
	// until its reply is written, since before its state was read.
	var chanID int64
	var err error
	switch {
	case join != nil:
		pubSubBuf, chanID = join.buf, join.chanID
	case positioning:
		pubSubBuf = c.pubSubSync.StartBuffering(channel)
		chanID, err = c.node.addSubscription(channel, sub)
	default:
		pubSubBuf = c.pubSubSync.StartQueueing(channel)
		chanID, err = c.node.addSubscription(channel, sub)
	}
	if err != nil {
		// addSubscription failed, so there is no hub entry to remove here.
		c.pubSubSync.CancelBuffering(pubSubBuf)
		c.cleanupMapSubscribingState(channel, ourState)
		c.node.logger.log(newErrorLogEntry(err, "error adding map subscription", map[string]any{
			"channel": channel, "user": c.user, "client": c.uid,
		}))
		var clientErr *Error
		if errors.As(err, &clientErr) && !errors.Is(clientErr, ErrorInternal) {
			return clientErr
		}
		return ErrorInternal
	}

	var recoveredPubs []*protocol.Publication
	var latestOffset uint64
	streamPos := params.sincePosition

	// Only a positioned subscription has a stream to read and merge the buffered
	// publications with. A streamless one (state then LIVE, or LIVE directly) has
	// nothing to merge, and clients don't read the publications of its result.
	if positioning {
		// Positioned mode: read stream from sincePosition to catch any updates.
		chOpts, _ := c.node.resolveMapChannelOptions(channel)
		liveTransitionLimit := chOpts.LiveTransitionMaxPublicationLimit
		if liveTransitionLimit == 0 {
			// Default to MaxPageSize.
			liveTransitionLimit = chOpts.MaxPageSize
			if liveTransitionLimit <= 0 {
				liveTransitionLimit = defaultMapMaxPageSize
			}
		}
		streamLimit := -1 // No limit by default.
		if liveTransitionLimit > 0 {
			streamLimit = liveTransitionLimit
		}

		// Read limit+1 to distinguish "exactly at limit" from "too far behind".
		readLimit := streamLimit
		if readLimit > 0 {
			readLimit = streamLimit + 1
		}

		streamOpts := MapReadStreamOptions{
			Filter: StreamFilter{
				Since: &StreamPosition{
					Offset: params.sincePosition.Offset,
					Epoch:  params.sincePosition.Epoch,
				},
				Limit: readLimit,
			},
			AllowCached: true,
		}

		streamResult, err := c.node.MapStreamRead(c.ctx, channel, streamOpts)
		if err != nil {
			rollback(true)
			if errors.Is(err, ErrorUnrecoverablePosition) {
				return ErrorUnrecoverablePosition
			}
			c.node.logger.log(newErrorLogEntry(err, "error reading stream for live phase", map[string]any{
				"channel": channel, "user": c.user, "client": c.uid,
			}))
			return ErrorInternal
		}
		if mapStreamHasGap(params.sincePosition.Offset, streamResult) {
			rollback(true)
			return ErrorUnrecoverablePosition
		}
		pubs := streamResult.Publications
		streamPos = streamResult.Position

		// If recovering and the epoch doesn't match, force full re-subscribe.
		// This covers: empty→real (client never had epoch), real→empty (after MapClear
		// deleted meta row), and real→different (after Clear + new publications).
		//
		// For state→live (isRecovery=false), params.sincePosition.Epoch is the
		// epoch returned by the broker during the state phase. A mismatch here
		// means the broker flipped epochs between state and stream reads (e.g.
		// MapClear or meta-TTL eviction landed in between); without this check
		// the client would merge the prior-epoch state with new-epoch live pubs
		// and silently lose any keys not republished. The `!= ""` guard keeps
		// ephemeral-mode subscribes (which have no epoch) working.
		if (params.isRecovery || params.sincePosition.Epoch != "") && params.sincePosition.Epoch != streamPos.Epoch {
			rollback(true)
			return ErrorUnrecoverablePosition
		}

		// If we got more than the limit, client is too far behind.
		if streamLimit > 0 && len(pubs) > streamLimit {
			rollback(true)
			return ErrorUnrecoverablePosition
		}

		// Convert stream publications to protocol format.
		// The tags filters are applied before the merge, as the hub does with the
		// buffered publications: a filtered one leaves a marker of its offset.
		for _, pub := range pubs {
			if !tagsMatch(pub.Tags, sub.serverTagsFilter, sub.tagsFilter) {
				if !tagsFilterRemoves(pub, sub.serverTagsFilter, sub.tagsFilter) {
					recoveredPubs = append(recoveredPubs, &protocol.Publication{Offset: pub.Offset, Time: -1})
					continue
				}
				pub = tagsFilterRemoval(pub)
			}
			recoveredPubs = append(recoveredPubs, pubToProto(pub))
		}

		// Sync point: read buffered publications, queue the following ones.
		bufferedPubs, canMerge := c.pubSubSync.ReadBuffered(pubSubBuf, streamPos.Epoch, streamPos.Offset)
		if isInTest.Load() && strings.HasPrefix(channel, testChannelRecoveryOrderingPrefix) { // Only for tests.
			testSyncPoint(channel)
		}

		if !canMerge {
			// Too many publications came meanwhile, or the stream changed its
			// epoch after it was read: they can't be merged with it.
			rollback(true)
			return &DisconnectInsufficientState
		}

		// Merge recovered and buffered publications.
		var maxSeenOffset uint64
		var okMerge bool
		recoveredPubs, maxSeenOffset, okMerge = recovery.MergePublications(recoveredPubs, bufferedPubs, streamPos.Epoch, streamPos.Offset)
		if !okMerge {
			rollback(true)
			return &DisconnectInsufficientState
		}
		if streamPos.Epoch == "" && len(bufferedPubs) > 0 {
			// The read knew no epoch (a lagging replica): the merged publications
			// move the position into theirs.
			streamPos.Epoch = c.pubSubSync.CollectedEpoch(pubSubBuf)
		}

		// Update offset if we saw higher.
		latestOffset = streamPos.Offset
		if maxSeenOffset > latestOffset {
			latestOffset = maxSeenOffset
		}
		if len(recoveredPubs) > 0 {
			lastPubOffset := recoveredPubs[len(recoveredPubs)-1].Offset
			if lastPubOffset > latestOffset {
				latestOffset = lastPubOffset
			}
		}
		c.node.observeSubscribedPosition(channel, StreamPosition{Offset: latestOffset, Epoch: streamPos.Epoch})

		// Apply delta compression to recovered publications if enabled.
		if deltaEnabled && req.Delta == string(DeltaTypeFossil) {
			recoveredPubs = c.makeRecoveredMapPubsDeltaFossil(recoveredPubs)
		}
	}

	// Convert state publications to protocol format (if any).
	isJSON := c.transport.Protocol() == ProtocolTypeJSON
	var protoStatePubs []*protocol.Publication
	if len(params.statePubs) > 0 {
		protoStatePubs = make([]*protocol.Publication, 0, len(params.statePubs))
		for _, pub := range params.statePubs {
			protoStatePubs = append(protoStatePubs, pubToProto(pub))
		}
		protoStatePubs = escapeStateForDelta(protoStatePubs, deltaEnabled, isJSON)
	}

	// Build response with phase=0 (LIVE).
	res := &protocol.SubscribeResult{
		Type:         subscribeResultTypeMap,
		Phase:        MapPhaseLive,
		Epoch:        streamPos.Epoch,
		Offset:       latestOffset,
		Delta:        deltaEnabled,
		State:        protoStatePubs,
		Publications: recoveredPubs,
	}
	if d := opts.ClientPublishDebounceInterval; d > 0 {
		res.PublishDebounce = uint32(d.Milliseconds())
	}
	// Tell the client when the subscription expires, so that it refreshes the
	// token in time. Already expired subscriptions are rejected on the first request.
	res.Expires, res.Ttl, _ = subscriptionExpiration(opts.ExpireAt, reply.ClientSideRefresh)
	if positioning {
		res.Recoverable = true
	}
	if params.isRecovery {
		res.WasRecovering = req.Recover
		if req.Recover {
			res.Recovered = true
		}
	}
	if chanID > 0 {
		res.Id = chanID
	}

	// Encode reply first so an encode failure is surfaced before we touch
	// c.channels — keeps the rollback path simple.
	protoReply, err := c.getSubscribeCommandReply(res)
	if err != nil {
		rollback(true)
		c.node.logger.log(newErrorLogEntry(err, "error encoding map subscribe reply", map[string]any{
			"channel": channel, "user": c.user, "client": c.uid,
		}))
		return ErrorInternal
	}

	// Build channel context with map flag.
	channelFlags := c.buildMapChannelFlags(deltaEnabled, req.Delta, isPresence, opts, reply)

	channelContext := ChannelContext{
		flags:    channelFlags,
		expireAt: opts.ExpireAt,
		info:     opts.ChannelInfo,
		streamPosition: StreamPosition{
			Offset: latestOffset,
			Epoch:  streamPos.Epoch,
		},
		metaTTLSeconds:           int64(opts.HistoryMetaTTL.Seconds()),
		positionCheckTime:        time.Now().Unix(),
		Source:                   opts.Source,
		mapClientPresenceChannel: opts.MapClientPresenceChannel,
		mapUserPresenceChannel:   opts.MapUserPresenceChannel,
		subGen:                   subGen,
	}
	if opts.EmitPresence || opts.EmitJoinLeave || opts.MapClientPresenceChannel != "" {
		// Presence and join are done after the commit.
		channelContext.joinGate = &joinGate{}
	}

	// Install channelContext BEFORE writing the reply so that any follow-up
	// commands from the SDK that arrive between the reply send and StopBuffering
	// observe the channel as subscribed. Buffered PUB/SUB publications stay
	// queued until StopBuffering below — they cannot reach the client yet.
	// commitSubscription moves the reservation from mapSubscribing to c.channels
	// (or rolls back the hub entry if the client closed mid-subscribe) — the same
	// consistency-critical commit the normal subscribe path uses.
	subscribingCh, committed := c.commitSubscription(channel, channelContext, reservationMap)
	if !committed {
		c.releaseSubscribeCommandReply(protoReply)
		c.pubSubSync.CancelBuffering(pubSubBuf)
		return ErrorInternal
	}
	if isInTest.Load() && strings.HasPrefix(channel, testChannelRecoveryOrderingPrefix) { // Only for tests.
		if f := testAfterMapCommit.Load(); f != nil {
			(*f)(channel)
		}
	}

	c.writeEncodedCommandReply(channel, protocol.FrameTypeSubscribe, cmd, protoReply, rw)
	// Only now release an unsubscribe waiting for this subscribe: its push must not
	// come before the reply, the client would consider itself subscribed after it.
	if subscribingCh != nil {
		close(subscribingCh)
	}
	c.handleCommandFinished(cmd, protocol.FrameTypeSubscribe, nil, protoReply, started, "")
	c.releaseSubscribeCommandReply(protoReply)
	c.node.metrics.incActionCount(params.metricsAction, channel)
	if params.isRecovery && req.Recover {
		c.node.metrics.incRecover(true, channel, len(recoveredPubs) > 0, c)
		c.node.metrics.observeRecoveredPublications(len(recoveredPubs), channel, c)
	}

	// The reply is written, so the publications queued since the sync point can
	// follow it.
	if c.pubSubSync.StopBuffering(pubSubBuf, c.writePendingPublication) {
		go c.handleInsufficientState(channel, subGen, false)
	}

	// Add presence and join handling.
	c.setupMapPresenceAndJoin(channel, opts, channelContext.joinGate)
	c.finishJoin(channel, channelContext)

	return nil
}

// handleMapStateToLive handles direct transition from STATE to LIVE phase.
// This is called on the last state page when stream is close enough to go LIVE directly.
func (c *Client) handleMapStateToLive(
	req *protocol.SubscribeRequest,
	reply SubscribeReply,
	state *mapSubscribeState,
	cmd *protocol.Command,
	started time.Time,
	rw *replyWriter,
	statePubs []*Publication,
	statePos StreamPosition,
) error {
	return c.handleMapTransitionToLive(req, reply, state.options, state.isPresence, cmd, started, rw, mapTransitionToLiveParams{
		sincePosition:             statePos,
		statePubs:                 statePubs,
		isRecovery:                false,
		tagsFilterFromState:       state.tagsFilter,
		serverTagsFilterFromState: state.serverTagsFilter,
		metricsAction:             "map_subscribe_state_to_live",
		expectedState:             state,
	})
}

// handleMapStreamPhase handles stateless stream pagination (history catch-up).
// Server controls when to transition to LIVE based on captured streamStart.
func (c *Client) handleMapStreamPhase(
	req *protocol.SubscribeRequest,
	reply SubscribeReply,
	attempt *mapSubscribeAttempt,
	cmd *protocol.Command,
	started time.Time,
	rw *replyWriter,
) error {
	channel := req.Channel

	// Reject stream phase in streamless mode.
	if !reply.Options.EnablePositioning && !reply.Options.EnableRecovery {
		c.cleanupContinuationMapSubscribing(channel, attempt)
		return ErrorBadRequest
	}

	// Acquire pagination lock for this channel. Before the recovery reservation
	// below: one installed and then refused here would stay behind.
	if !c.acquireMapPaginationLock(channel) {
		return ErrorConcurrentPagination
	}
	defer c.releaseMapPaginationLock(channel)

	// Check for existing subscription state or recovery mode.
	c.mu.RLock()
	state, hasState := c.mapSubscribing[channel]
	c.mu.RUnlock()

	if hasState && attempt != nil {
		// A concurrent subscribe reserved the channel after this request was
		// validated: the reservation belongs to that attempt.
		return ErrorAlreadySubscribed
	}
	if !hasState {
		if !req.Recover || attempt == nil {
			// No existing state and not recovering (or a continuation whose
			// reservation is gone) - permission denied.
			c.node.logger.log(newLogEntry(LogLevelInfo, "map subscription not authorized for stream", map[string]any{
				"channel": channel, "user": c.user, "client": c.uid,
			}))
			return c.mapContinuationError(channel)
		}
		// Recovery mode: create subscription state on the fly.
		// Client is reconnecting with offset/epoch, skip state phase.
		//
		// subGen must be assigned here (as in handleMapStatePhase), not left 0.
		// A 0 generation makes handleMapTransitionToLive mint a fresh one at
		// go-live time, which no longer matches the targetSubGen an unsubscribe
		// captured from this state while it was still loading — the unsubscribe
		// would then fail its identity check and leak the subscription.
		state = &mapSubscribeState{
			options:           reply.Options,
			clientSideRefresh: reply.ClientSideRefresh,
			startedAt:         time.Now().UnixNano(),
			isPresence:        reply.Options.Type.IsMapPresence(),
			subscribingCh:     make(chan struct{}),
			subGen:            c.subGenCounter.Add(1),
			epoch:             req.Epoch,
		}
		tf, err := c.validateAndCreateTagsFilter(req, reply.Options.AllowTagsFilter, channel)
		if err != nil {
			return err
		}
		state.tagsFilter = tf
		stf, err := newServerTagsFilter(reply.Options.ServerTagsFilter)
		if err != nil {
			c.logInvalidServerTagsFilter(channel, err)
			return ErrorInternal
		}
		state.serverTagsFilter = stf
		c.mu.Lock()
		if c.status == statusClosed {
			// See errMapSubscribeClosed.
			c.mu.Unlock()
			return errMapSubscribeClosed
		}
		if c.channelReservedLocked(channel) {
			c.mu.Unlock()
			return ErrorAlreadySubscribed
		}
		if c.mapSubscribing == nil {
			c.mapSubscribing = make(map[string]*mapSubscribeState)
		}
		if _, exists := c.mapSubscribing[channel]; exists {
			// A concurrent recovery subscribe for this channel installed its state
			// between the lock-free hasState check above and this lock. Do not
			// overwrite it: that would leave this goroutine paginating a local
			// `state` that is no longer the one in the map (go-live and unsubscribe
			// identity follow the map entry), and orphan our just-built state.
			// Reject the duplicate cleanly — our state was never published, so it
			// has no waiters and is safe to drop. The pagination lock below would
			// reject one of the two racers anyway; this rejects earlier, at the
			// reservation, mirroring validateSubscribeRequest. It's a single map
			// lookup under the lock already held — no measurable overhead.
			c.mu.Unlock()
			return ErrorAlreadySubscribed
		}
		c.mapSubscribing[channel] = state
		attempt.reserve()
		c.mu.Unlock()
	}

	// Validate epoch if provided.
	if req.Epoch != "" && state.epoch != "" && req.Epoch != state.epoch {
		c.cleanupMapSubscribing(channel)
		return ErrorUnrecoverablePosition
	}

	// Capture stream top on first stream request.
	if !state.streamStartCaptured {
		streamPos, err := c.node.mapStreamPosition(c.ctx, channel)
		if err != nil {
			if errors.Is(err, ErrorUnrecoverablePosition) {
				c.cleanupMapSubscribing(channel)
				return ErrorUnrecoverablePosition
			}
			c.node.logger.log(newErrorLogEntry(err, "error getting stream position", map[string]any{
				"channel": channel, "user": c.user, "client": c.uid,
			}))
			c.cleanupMapSubscribing(channel)
			return ErrorInternal
		}
		c.mu.Lock()
		state.streamStart = streamPos.Offset
		state.streamStartCaptured = true
		c.mu.Unlock()
	}

	chOpts, _ := c.node.resolveMapChannelOptions(channel)
	limit := c.getMapPageSize(req, chOpts)

	// Check if close enough to go LIVE: offset + limit >= streamStart
	// This means client can catch up to streamStart in one more read.
	if req.Offset+uint64(limit) >= state.streamStart {
		// Transition to LIVE - do the buffering/merge flow.
		return c.handleMapStreamToLive(req, reply, state, cmd, started, rw)
	}

	// Not close enough yet - return stream page with phase=1 so client continues.
	opts := MapReadStreamOptions{
		Filter: StreamFilter{
			Since: &StreamPosition{
				Offset: req.Offset,
				Epoch:  req.Epoch,
			},
			Limit: limit,
		},
		AllowCached: true,
	}

	// Read stream.
	streamResult, err := c.node.MapStreamRead(c.ctx, channel, opts)
	if err != nil {
		if errors.Is(err, ErrorUnrecoverablePosition) {
			c.cleanupMapSubscribing(channel)
			return ErrorUnrecoverablePosition
		}
		c.node.logger.log(newErrorLogEntry(err, "error reading map stream", map[string]any{
			"channel": channel, "user": c.user, "client": c.uid,
		}))
		c.cleanupMapSubscribing(channel)
		return ErrorInternal
	}
	if mapStreamHasGap(req.Offset, streamResult) {
		c.cleanupMapSubscribing(channel)
		return ErrorUnrecoverablePosition
	}
	pubs := streamResult.Publications
	streamPos := streamResult.Position

	// For intermediate STREAM pages, use the last publication's offset rather than
	// stream.Top(). Returning stream.Top() would cause the client to jump ahead,
	// skipping publications between the last returned pub and stream.Top().
	responseOffset := req.Offset
	if len(pubs) > 0 {
		responseOffset = pubs[len(pubs)-1].Offset
	}

	// Apply server tags filter to stream publications. Must run alongside the
	// client filter (AND semantics) so intermediate catch-up pages never leak a
	// publication the server filter excludes.
	if state.serverTagsFilter != nil || state.tagsFilter != nil {
		filteredPubs := make([]*Publication, 0, len(pubs))
		for _, pub := range pubs {
			if !tagsMatch(pub.Tags, state.serverTagsFilter, state.tagsFilter) {
				if !tagsFilterRemoves(pub, state.serverTagsFilter, state.tagsFilter) {
					continue
				}
				pub = tagsFilterRemoval(pub)
			}
			filteredPubs = append(filteredPubs, pub)
		}
		pubs = filteredPubs
	}

	// Build response.
	res := &protocol.SubscribeResult{
		Type:   subscribeResultTypeMap,
		Phase:  MapPhaseStream,
		Epoch:  streamPos.Epoch,
		Offset: responseOffset,
	}

	// Convert publications.
	protoPubs := make([]*protocol.Publication, 0, len(pubs))
	for _, pub := range pubs {
		protoPubs = append(protoPubs, pubToProto(pub))
	}
	// JSON-escape stream publication data for delta-enabled JSON transport so the client
	// can store exact bytes for subsequent delta application.
	deltaWillBeEnabled := req.Delta != "" && state != nil && state.tagsFilter == nil && state.serverTagsFilter == nil && slices.Contains(state.options.AllowedDeltaTypes, DeltaType(req.Delta))
	res.Publications = escapeStateForDelta(protoPubs, deltaWillBeEnabled, c.transport.Protocol() == ProtocolTypeJSON)

	return c.writeMapSubscribeReply(channel, cmd, res, started, rw)
}

// mapStreamHasGap reports whether a forward stream read since sinceOffset lost
// entries. Node.MapStreamRead already rejects gaps for offsets > 0, but lets
// offset 0 through (API reads treat it as "from the retained start"). For a
// subscriber offset 0 is a real position, so check here too.
func mapStreamHasGap(sinceOffset uint64, res MapStreamResult) bool {
	if len(res.Publications) == 0 {
		return res.Position.Offset > sinceOffset
	}
	return res.Publications[0].Offset > sinceOffset+1
}

func (c *Client) getMapPageSize(req *protocol.SubscribeRequest, chOpts MapChannelOptions) int {
	limit := int(req.Limit)
	defaultLimit := chOpts.DefaultPageSize
	if defaultLimit <= 0 {
		defaultLimit = defaultMapPageSize
	}
	minLimit := chOpts.MinPageSize
	if minLimit <= 0 {
		minLimit = defaultMapMinPageSize
	}
	maxLimit := chOpts.MaxPageSize
	if maxLimit <= 0 {
		maxLimit = defaultMapMaxPageSize
	}
	if limit <= 0 {
		limit = defaultLimit
	}
	if limit < minLimit {
		limit = minLimit
	}
	if limit > maxLimit {
		limit = maxLimit
	}
	return limit
}

// handleMapStreamToLive transitions from stream pagination to live phase.
// This is called when client is close enough to catch up in one read.
func (c *Client) handleMapStreamToLive(
	req *protocol.SubscribeRequest,
	reply SubscribeReply,
	state *mapSubscribeState,
	cmd *protocol.Command,
	started time.Time,
	rw *replyWriter,
) error {
	return c.handleMapTransitionToLive(req, reply, state.options, state.isPresence, cmd, started, rw, mapTransitionToLiveParams{
		sincePosition:             StreamPosition{Offset: req.Offset, Epoch: req.Epoch},
		statePubs:                 nil,
		isRecovery:                true,
		tagsFilterFromState:       state.tagsFilter,
		serverTagsFilterFromState: state.serverTagsFilter,
		metricsAction:             "map_subscribe_stream_to_live",
		expectedState:             state,
	})
}

// handleMapLivePhase handles joining pub/sub with coordination.
// Used for recovery or paginated join: after pagination or reconnect, returns only stream catch-up.
func (c *Client) handleMapLivePhase(
	req *protocol.SubscribeRequest,
	reply SubscribeReply,
	attempt *mapSubscribeAttempt,
	cmd *protocol.Command,
	started time.Time,
	rw *replyWriter,
) error {
	channel := req.Channel

	if c.node.getMapBroker(channel) == nil {
		return ErrorNotAvailable
	}

	// Serialize with the STATE and STREAM phases, which take this same lock.
	// validateSubscribeRequest deliberately lets any non-STATE subscribe through
	// while a mapSubscribing reservation exists (pagination spans commands), so
	// without this a second command would adopt the reservation this transition
	// is using — two transitions sharing one reservation and therefore one
	// subGen, where the loser's rollback removes the winner's hub entry and
	// leaves the client live in c.channels with no routing. The transition below
	// runs to completion under the lock; nested callers (handleMapStateToLive,
	// handleMapStreamToLive) go straight to handleMapTransitionToLive and never
	// re-enter here, so this cannot self-deadlock.
	if !c.acquireMapPaginationLock(channel) {
		return ErrorConcurrentPagination
	}
	defer c.releaseMapPaginationLock(channel)

	// Get stored state if exists (for two-phase), or use reply options (for direct live).
	var opts SubscribeOptions
	var isPresence bool
	var tagsFilterFromState *tagsFilter
	var serverTagsFilterFromState *tagsFilter
	c.mu.RLock()
	state, hasState := c.mapSubscribing[channel]
	c.mu.RUnlock()

	if hasState && attempt != nil {
		// A concurrent subscribe reserved the channel after this request was
		// validated: the reservation belongs to that attempt.
		return ErrorAlreadySubscribed
	}
	if !hasState && attempt == nil {
		// A continuation whose reservation is gone.
		return c.mapContinuationError(channel)
	}

	if hasState {
		opts = state.options
		isPresence = state.isPresence
		tagsFilterFromState = state.tagsFilter
		serverTagsFilterFromState = state.serverTagsFilter
		// Validate epoch if client provided one. Identity-matched: tear down the
		// reservation we just read, never one a concurrent resubscribe installed.
		if req.Epoch != "" && state.epoch != "" && req.Epoch != state.epoch {
			c.cleanupMapSubscribingState(channel, state)
			return ErrorUnrecoverablePosition
		}
	} else {
		opts = reply.Options
		isPresence = opts.Type.IsMapPresence()
		// Direct-LIVE recovery: no STATE phase ran, so the server filter from
		// reply.Options never landed in mapSubscribing. Inherit it here so it
		// applies to recovered + live publications. Without this the server-side
		// RBAC filter is bypassed on clean reconnect.
		stf, err := newServerTagsFilter(opts.ServerTagsFilter)
		if err != nil {
			c.logInvalidServerTagsFilter(channel, err)
			return ErrorInternal
		}
		serverTagsFilterFromState = stf
	}

	// Recovery or paginated join - stream catch-up needed. state is nil on the
	// direct-to-LIVE path (no STATE/STREAM phase ran) — the transition installs
	// a fresh reservation in that case.
	return c.handleMapRecoveryJoin(req, reply, opts, isPresence, state, attempt, tagsFilterFromState, serverTagsFilterFromState, cmd, started, rw)
}

// handleMapRecoveryJoin handles recovery or paginated join (stream catch-up only).
func (c *Client) handleMapRecoveryJoin(
	req *protocol.SubscribeRequest,
	reply SubscribeReply,
	opts SubscribeOptions,
	isPresence bool,
	state *mapSubscribeState,
	attempt *mapSubscribeAttempt,
	tagsFilterFromState *tagsFilter,
	serverTagsFilterFromState *tagsFilter,
	cmd *protocol.Command,
	started time.Time,
	rw *replyWriter,
) error {
	return c.handleMapTransitionToLive(req, reply, opts, isPresence, cmd, started, rw, mapTransitionToLiveParams{
		sincePosition:             StreamPosition{Offset: req.Offset, Epoch: req.Epoch},
		statePubs:                 nil,
		isRecovery:                true,
		tagsFilterFromState:       tagsFilterFromState,
		serverTagsFilterFromState: serverTagsFilterFromState,
		metricsAction:             "map_subscribe_recovery_join",
		expectedState:             state,
		attempt:                   attempt,
	})
}

// buildMapChannelFlags builds channel flags for map subscriptions.
func (c *Client) buildMapChannelFlags(deltaEnabled bool, delta string, isPresence bool, opts SubscribeOptions, reply SubscribeReply) uint16 {
	var channelFlags uint16
	channelFlags |= flagSubscribed
	if opts.EnablePositioning || opts.EnableRecovery {
		channelFlags |= flagPositioning
	}
	channelFlags |= flagMap // Mark as map subscription.
	if deltaEnabled && delta == string(DeltaTypeFossil) {
		channelFlags |= flagDeltaAllowed
	}
	if isPresence {
		channelFlags |= flagMapPresence
	}
	if opts.EmitPresence {
		channelFlags |= flagEmitPresence
	}
	if opts.EmitJoinLeave {
		channelFlags |= flagEmitJoinLeave
	}
	if opts.PushJoinLeave {
		channelFlags |= flagPushJoinLeave
	}
	if reply.ClientSideRefresh {
		channelFlags |= flagClientSideRefresh
	}
	if opts.MapClientPresenceChannel != "" {
		channelFlags |= flagMapClientPresence
	}
	if opts.MapUserPresenceChannel != "" {
		channelFlags |= flagMapUserPresence
	}
	if opts.MapRemoveClientOnUnsubscribe {
		channelFlags |= flagCleanupOnUnsubscribe
	}
	if opts.ServerTagsFilter != nil {
		// As for stream subscriptions: history is not filtered.
		channelFlags |= flagServerTagsFilter
	}
	return channelFlags
}

// setupMapPresenceAndJoin handles presence and join event setup for map subscriptions.
func (c *Client) setupMapPresenceAndJoin(channel string, opts SubscribeOptions, gate *joinGate) {
	info := &ClientInfo{
		ClientID: c.uid,
		UserID:   c.user,
		ConnInfo: c.connInfo(),
		ChanInfo: opts.ChannelInfo,
	}
	// Add presence if enabled. With join/leave it is added below, together
	// with the join.
	if opts.EmitPresence && !opts.EmitJoinLeave {
		if err := c.node.addPresence(channel, info, AddPresenceOptions{}); err != nil {
			c.node.logger.log(newErrorLogEntry(err, "error adding client presence", map[string]any{
				"channel": channel, "user": c.user, "client": c.uid,
			}))
		} else {
			gate.setAdded()
		}
	}

	// Add map client presence if channel is configured.
	if opts.MapClientPresenceChannel != "" {
		if err := c.addMapClientPresence(opts.MapClientPresenceChannel, info); err != nil {
			c.node.logger.log(newErrorLogEntry(err, "error adding map client presence", map[string]any{
				"channel": channel, "user": c.user, "client": c.uid,
			}))
		}
	}

	// Add map user presence if channel is configured.
	if opts.MapUserPresenceChannel != "" {
		if err := c.addMapUserPresence(opts.MapUserPresenceChannel); err != nil {
			c.node.logger.log(newErrorLogEntry(err, "error adding map user presence", map[string]any{
				"channel": channel, "user": c.user, "client": c.uid,
			}))
		}
	}

	// Emit join event if enabled, with the presence add if presence is on.
	// Synchronous (NOT `go`) so the join reaches the presence manager before
	// this function returns. If we spawned a goroutine, a quick disconnect's
	// synchronous leave could win the race — observers would see [leave, join]
	// on the wire, corrupting any membership state derived from join/leave
	// events.
	if opts.EmitJoinLeave {
		if err := c.node.addPresence(channel, info, AddPresenceOptions{EmitJoin: true, SkipStore: !opts.EmitPresence}); err == nil {
			gate.setAdded()
		} else if opts.EmitPresence {
			c.node.logger.log(newErrorLogEntry(err, "error adding client presence", map[string]any{
				"channel": channel, "user": c.user, "client": c.uid,
			}))
		}
	}
}

// writeMapSubscribeReply writes a map subscribe result to the client.
func (c *Client) writeMapSubscribeReply(
	channel string,
	cmd *protocol.Command,
	res *protocol.SubscribeResult,
	started time.Time,
	rw *replyWriter,
) error {
	protoReply, err := c.getSubscribeCommandReply(res)
	if err != nil {
		c.node.logger.log(newErrorLogEntry(err, "error encoding map subscribe reply", map[string]any{
			"channel": channel, "user": c.user, "client": c.uid,
		}))
		return ErrorInternal
	}
	c.writeEncodedCommandReply(channel, protocol.FrameTypeSubscribe, cmd, protoReply, rw)
	c.handleCommandFinished(cmd, protocol.FrameTypeSubscribe, nil, protoReply, started, "")
	c.releaseSubscribeCommandReply(protoReply)
	return nil
}

// mapCatchUpTimeout returns the time a map subscription may load for, negative if it
// isn't limited.
func mapCatchUpTimeout(chOpts MapChannelOptions) time.Duration {
	if chOpts.SubscribeCatchUpTimeout == 0 {
		return 5 * time.Second
	}
	return chOpts.SubscribeCatchUpTimeout
}

// isMapCatchUpExpired checks whether the map catch-up has exceeded the configured timeout.
func (c *Client) isMapCatchUpExpired(state *mapSubscribeState, chOpts MapChannelOptions) bool {
	timeout := mapCatchUpTimeout(chOpts)
	if timeout < 0 {
		return false // Disabled.
	}
	return time.Duration(time.Now().UnixNano()-state.startedAt) > timeout
}

// acquireMapPaginationLock tries to acquire a pagination lock for the channel.
// Returns true if lock acquired, false if another pagination is in progress.
func (c *Client) acquireMapPaginationLock(channel string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.mapPaginationLocks == nil {
		c.mapPaginationLocks = make(map[string]struct{})
	}
	if _, locked := c.mapPaginationLocks[channel]; locked {
		return false
	}
	c.mapPaginationLocks[channel] = struct{}{}
	return true
}

// releaseMapPaginationLock releases the pagination lock for the channel, waking
// an unsubscribe waiting for the request in progress.
func (c *Client) releaseMapPaginationLock(channel string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.mapPaginationLocks, channel)
	c.signalLocked()
}

// sweepMapSubscribingLocked removes the reservation of an expired load and remembers
// the channel (sweptMapContinuation). The caller then signals and, without c.mu,
// ends the attempt. Must be called with c.mu held.
func (c *Client) sweepMapSubscribingLocked(channel string, state *mapSubscribeState, now int64) {
	// A client loads at most ClientChannelLimit channels at once, which bounds the
	// swept channels a well-behaved client needs remembered.
	sweptLimit := c.node.config.ClientChannelLimit
	if sweptLimit <= 0 {
		sweptLimit = defaultMapSubscribeSweptLimit
	}
	t := c.trackingLocked()
	for ch, sweptAt := range t.mapSubscribeSwept {
		if time.Duration(now-sweptAt) > mapSubscribeSweptTTL {
			delete(t.mapSubscribeSwept, ch)
		}
	}
	if state.subscribingCh != nil {
		close(state.subscribingCh)
	}
	delete(c.mapSubscribing, channel)
	c.addAttemptEndLocked(channel)
	if len(t.mapSubscribeSwept) < sweptLimit {
		if t.mapSubscribeSwept == nil {
			t.mapSubscribeSwept = make(map[string]int64)
		}
		t.mapSubscribeSwept[channel] = now
	}
}

// sweepExpiredMapSubscribing removes expired mapSubscribing entries for channels
// other than skipChannel. The skipped channel is handled by the caller with a
// proper DisconnectSlow. Cleans up abandoned catch-ups where the client stopped
// sending requests but stayed connected. Called at the start of every map subscribe
// command — O(n) where n is in-progress catch-ups (typically 0–2), no-op when map
// is empty.
func (c *Client) sweepExpiredMapSubscribing(skipChannel string) {
	// Snapshot under read lock so we can resolve channel options without holding
	// c.mu — resolveMapChannelOptions invokes a user-supplied callback and must
	// not run under c.mu (deadlock / priority-inversion risk if the callback
	// touches per-client state or external services).
	c.mu.RLock()
	n := len(c.mapSubscribing)
	if n == 0 {
		c.mu.RUnlock()
		return
	}
	type sweepExpired struct {
		ch    string
		state *mapSubscribeState
	}
	candidates := make([]sweepExpired, 0, n)
	for ch, state := range c.mapSubscribing {
		if ch == skipChannel {
			continue
		}
		candidates = append(candidates, sweepExpired{ch: ch, state: state})
	}
	c.mu.RUnlock()

	// Resolve options + check expiry outside any lock.
	var expired []sweepExpired
	for _, cand := range candidates {
		sweepChOpts, _ := c.node.resolveMapChannelOptions(cand.ch)
		if c.isMapCatchUpExpired(cand.state, sweepChOpts) {
			expired = append(expired, cand)
		}
	}
	if len(expired) == 0 {
		return
	}

	// Delete only entries whose *mapSubscribeState pointer still matches the
	// snapshot — guards against a resubscribe that replaced the entry between
	// the RUnlock and the Lock.
	removed := expired[:0]
	now := time.Now().UnixNano()
	c.mu.Lock()
	for _, e := range expired {
		if state, ok := c.mapSubscribing[e.ch]; ok && state == e.state {
			c.sweepMapSubscribingLocked(e.ch, state, now)
			removed = append(removed, e)
		}
	}
	if len(removed) > 0 {
		c.signalLocked()
	}
	c.mu.Unlock()
	for _, e := range removed {
		c.leaveStreamlessMap(e.ch, e.state.join)
		c.endSubscribeAttempt(e.ch, nil, nil)
	}
}

// errMapSubscribeClosed is returned by a map subscribe request which would
// install a reservation on a closed client: SubscribeHandler called back after
// close() already removed the client's reservations, so nothing would ever remove
// this one or end its attempt (a paginated load waits for requests which never
// come). Not reserving lets the subscribe callback end the attempt.
var errMapSubscribeClosed = DisconnectConnectionClosed

// channelReservedLocked reports whether the channel is in c.channels already, which
// an initial map subscribe must check again when it reserves:
// validateSubscribeRequest checked before SubscribeHandler was called, and a map
// subscribe holds no reservation while the handler decides, so another one may
// have gone live meanwhile. Its commit would overwrite that subscription (which
// then never gets its UnsubscribeHandler call). Must be called with c.mu held.
func (c *Client) channelReservedLocked(channel string) bool {
	_, ok := c.channels[channel]
	return ok
}

// mapContinuationError returns the error of a continuation request which finds no
// reservation. The request was validated without c.mu held since, so meanwhile:
//   - a concurrent request may have taken the load live: the client is subscribed,
//     and ErrorPermissionDenied would tell it that it is not;
//   - a server unsubscribe may have removed the load or the subscription, but not
//     written its push yet: ErrorPermissionDenied must come after the push, so wait
//     for it, as a new subscribe does (see addPendingLeaveLocked);
//   - the load may have expired (expireStreamlessMap, or a sweep by another
//     channel's request): DisconnectSlow, as sweptMapContinuation gives when the
//     request comes after that.
func (c *Client) mapContinuationError(channel string) error {
	c.mu.RLock()
	leaving := c.tracking != nil && c.tracking.channelLeaves.has(channel)
	c.mu.RUnlock()
	if leaving {
		c.waitUntil(func() bool { return !c.tracking.channelLeaves.has(channel) }, pendingUnsubscribesSubscribeTimeout.get())
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.channelReservedLocked(channel) {
		return ErrorAlreadySubscribed
	}
	if c.tracking != nil {
		// sweptMapContinuation forgot an earlier sweep: this one came during the request.
		if _, swept := c.tracking.mapSubscribeSwept[channel]; swept {
			return DisconnectSlow
		}
	}
	return ErrorPermissionDenied
}

// cleanupContinuationMapSubscribing removes the channel's map subscribing state
// on an early exit of a map subscribe request, before the request reserved
// anything itself. Only a continuation request (nil attempt) owns that state; a
// request which SubscribeHandler allowed has no reservation yet, so the state
// present belongs to a concurrent attempt and is left alone.
func (c *Client) cleanupContinuationMapSubscribing(channel string, attempt *mapSubscribeAttempt) {
	if attempt == nil {
		c.cleanupMapSubscribing(channel)
	}
}

// mapSubscribeSweptTTL is how long a channel stays in mapSubscribeSwept when
// the client sends nothing for it.
const mapSubscribeSweptTTL = time.Minute

// defaultMapSubscribeSweptLimit bounds mapSubscribeSwept without ClientChannelLimit.
const defaultMapSubscribeSweptLimit = 128

// sweptMapContinuation reports whether req continues a map catch-up which
// sweepExpiredMapSubscribing dropped. Such a request finds no reservation, and
// without this it would get ErrorPermissionDenied, which clients treat as
// permanent, instead of DisconnectSlow, which a catch-up timeout gets when the
// channel's own request notices it. Any request for the channel forgets it.
func (c *Client) sweptMapContinuation(req *protocol.SubscribeRequest) bool {
	c.mu.RLock()
	swept := false
	if c.tracking != nil {
		_, swept = c.tracking.mapSubscribeSwept[req.Channel]
	}
	c.mu.RUnlock()
	if !swept {
		return false
	}
	c.mu.Lock()
	delete(c.tracking.mapSubscribeSwept, req.Channel)
	if len(c.tracking.mapSubscribeSwept) == 0 {
		c.tracking.mapSubscribeSwept = nil
	}
	_, hasState := c.mapSubscribing[req.Channel]
	c.mu.Unlock()
	// The requests which need the dropped reservation: a state page with a
	// cursor, or the stream phase without recovery.
	return !hasState && (req.Cursor != "" || (req.Phase == MapPhaseStream && !req.Recover))
}

// cleanupMapSubscribing removes map subscribing state for a channel.
// cleanupMapSubscribing drops the channel's map subscribe reservation without
// identity-matching it. Safe for the request-handling paths that use it: they
// run before or under the per-channel pagination lock, which admits only one
// transition per channel at a time, so the entry they find is the one they are
// responsible for. Rollbacks inside a transition must use
// cleanupMapSubscribingState instead — a transition can outlive its own
// reservation (the unsubscribe wait-gate timeout drops it) and must not tear
// down a fresh subscribe's.
func (c *Client) cleanupMapSubscribing(channel string) {
	c.cleanupMapSubscribingState(channel, nil)
}

// cleanupMapSubscribingState drops the channel's map subscribe reservation and
// releases anyone waiting on its subscribingCh. When expected is non-nil the
// removal is identity-matched: a caller that owns a specific reservation must
// not tear down one a concurrent resubscribe installed after its own was
// consumed (e.g. by the unsubscribe wait-gate timeout). Passing nil keeps the
// unconditional behavior for callers that are the sole owner by construction.
func (c *Client) cleanupMapSubscribingState(channel string, expected *mapSubscribeState) {
	c.mu.Lock()
	state, ok := c.mapSubscribing[channel]
	if !ok || (expected != nil && state != expected) {
		c.mu.Unlock()
		return
	}
	delete(c.mapSubscribing, channel)
	c.addAttemptEndLocked(channel)
	c.signalLocked()
	join := state.join
	c.mu.Unlock()
	c.leaveStreamlessMap(channel, join)
	c.endSubscribeAttempt(channel, nil, nil)
	if state.subscribingCh != nil {
		close(state.subscribingCh)
	}
}

// cleanupMapSubscribingAll removes all in-progress map subscriptions on
// disconnect, ending their attempts with the disconnect.
func (c *Client) cleanupMapSubscribingAll(disconnect *Disconnect) {
	c.mu.Lock()
	states := c.mapSubscribing
	c.mapSubscribing = nil
	for channel := range states {
		c.addAttemptEndLocked(channel)
	}
	c.signalLocked()
	c.mu.Unlock()
	for channel, state := range states {
		// The states are not reachable any more: join is not set after this.
		c.leaveStreamlessMap(channel, state.join)
		c.endSubscribeAttempt(channel, &unsubscribeDisconnect, disconnect)
		if state.subscribingCh != nil {
			close(state.subscribingCh)
		}
	}
}

// mapPresenceTTL returns TTL for map presence entries.
// Uses 3x the presence update interval to allow for some delay while still expiring if updates stop.
func (c *Client) mapPresenceTTL() time.Duration {
	ttl := 3 * c.node.config.ClientPresenceUpdateInterval
	if ttl < 30*time.Second {
		ttl = 30 * time.Second // Minimum 30 seconds.
	}
	return ttl
}

// presenceContext is the context of map presence writes: not canceled when the
// client closes. A canceled call can still be applied by the broker after it
// returned, so after the presence removal which follows it (see joinGate,
// handOverLeaveToTickLocked), and the entry would stay until its TTL.
func presenceContext(ctx context.Context) context.Context {
	return context.WithoutCancel(ctx)
}

// addMapClientPresence adds client presence to the given channel.
// Key is clientId, stores full ClientInfo.
func (c *Client) addMapClientPresence(presenceChannel string, info *ClientInfo) error {
	// Use KeyModeIfNew with RefreshTTLOnSuppress to:
	// - Publish JOIN event only if this is a new presence entry
	// - Refresh TTL without publishing if entry already exists (quick reconnect)
	// KeyTTL is configured in GetMapChannelOptions for presence channels.
	_, err := c.node.MapPublish(presenceContext(c.ctx), presenceChannel, c.uid, MapPublishOptions{
		ClientInfo:           info,
		KeyMode:              KeyModeIfNew,
		RefreshTTLOnSuppress: true,
	})
	return err
}

// addMapUserPresence adds user presence to the given channel.
// Key is userId, no ClientInfo stored (just the key for uniqueness).
// No-op for anonymous connections (empty user ID) — user-presence has no
// meaningful key without a user ID, and MapPublish would reject the empty key.
func (c *Client) addMapUserPresence(presenceChannel string) error {
	if c.user == "" {
		return nil
	}
	// Use KeyModeIfNew with RefreshTTLOnSuppress to:
	// - Publish JOIN event only if this is a new user
	// - Refresh TTL without publishing if user already exists
	// KeyTTL is configured in GetMapChannelOptions for presence channels.
	_, err := c.node.MapPublish(presenceContext(c.ctx), presenceChannel, c.user, MapPublishOptions{
		KeyMode:              KeyModeIfNew,
		RefreshTTLOnSuppress: true,
	})
	return err
}

// updateMapPresence updates presence for a map channel using MapBroker.
// This is called periodically by updateChannelPresence to refresh the TTL.
// Handles presence channels based on configured prefixes.
func (c *Client) updateMapPresence(info *ClientInfo, ctx ChannelContext) error {
	// Use KeyModeIfNew with RefreshTTLOnSuppress for TTL refresh:
	// - Since key already exists, publish is suppressed (no offset increment)
	// - TTL is refreshed without generating stream entries
	// Stream options (StreamSize/TTL/MetaTTL) use defaults from GetMapChannelOptions.

	// Update client presence if channel is configured.
	if ctx.mapClientPresenceChannel != "" {
		_, err := c.node.MapPublish(presenceContext(c.ctx), ctx.mapClientPresenceChannel, c.uid, MapPublishOptions{
			ClientInfo:           info,
			KeyMode:              KeyModeIfNew,
			RefreshTTLOnSuppress: true,
		})
		if err != nil {
			return err
		}
	}

	// Update user presence if channel is configured. Skip for anonymous
	// connections (empty user ID) — user-presence is keyless without a user.
	if ctx.mapUserPresenceChannel != "" && c.user != "" {
		_, err := c.node.MapPublish(presenceContext(c.ctx), ctx.mapUserPresenceChannel, c.user, MapPublishOptions{
			KeyMode:              KeyModeIfNew,
			RefreshTTLOnSuppress: true,
		})
		if err != nil {
			return err
		}
	}

	return nil
}

// removeMapPresence removes presence for a map channel using MapBroker.
// Called on explicit unsubscribe or disconnect. Only removes client presence,
// user presence entries expire via TTL (acts as debounce for quick reconnects).
func (c *Client) removeMapPresence(channel string, ctx ChannelContext) error {
	// Node presence (EmitPresence) and the leave are removed by the caller,
	// see removePresenceAndLeave.

	// Remove client presence if channel is configured.
	// Stream options (StreamSize/TTL/MetaTTL) use defaults from GetMapChannelOptions.
	if ctx.mapClientPresenceChannel != "" {
		_, err := c.node.MapRemove(context.Background(), ctx.mapClientPresenceChannel, c.uid, MapRemoveOptions{})
		if err != nil {
			c.node.logger.log(newErrorLogEntry(err, "error removing map clients presence", map[string]any{"channel": channel, "user": c.user, "client": c.uid, "error": err.Error()}))
		}
	}

	// User presence entries are NOT removed on disconnect - they only expire via TTL.
	// This provides debounce/grace period for quick reconnects.

	// Remove key=clientId from channel if MapRemoveClientOnUnsubscribe is enabled.
	// This is for ephemeral state like cursors where each client publishes
	// to a key that equals their client ID.
	// Stream options (StreamSize/TTL/MetaTTL) use defaults from GetMapChannelOptions.
	if channelHasFlag(ctx.flags, flagCleanupOnUnsubscribe) {
		_, err := c.node.MapRemove(context.Background(), channel, c.uid, MapRemoveOptions{})
		if err != nil {
			c.node.logger.log(newErrorLogEntry(err, "error cleaning up map state on unsubscribe", map[string]any{"channel": channel, "user": c.user, "client": c.uid, "error": err.Error()}))
		}
	}

	return nil
}
