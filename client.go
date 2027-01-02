package centrifuge

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/centrifugal/centrifuge/internal/bpool"
	"github.com/centrifugal/centrifuge/internal/convert"
	"github.com/centrifugal/centrifuge/internal/filter"
	"github.com/centrifugal/centrifuge/internal/lazyutf8"
	"github.com/centrifugal/centrifuge/internal/queue"
	"github.com/centrifugal/centrifuge/internal/recovery"
	"github.com/centrifugal/centrifuge/internal/saferand"
	"github.com/centrifugal/centrifuge/internal/timers"

	"github.com/centrifugal/protocol"
	"github.com/centrifugal/protocol/cfjson"
	"github.com/google/uuid"
)

// Empty Replies/Pushes for pings.
var jsonPingReply = []byte(`{}`)
var protobufPingReply []byte
var jsonPingPush = []byte(`{}`)
var protobufPingPush []byte

var randSource *saferand.Rand

func init() {
	protobufPingReply, _ = protocol.DefaultProtobufReplyEncoder.Encode(&protocol.Reply{})
	protobufPingPush, _ = protocol.DefaultProtobufPushEncoder.Encode(&protocol.Push{})
	randSource = saferand.New(time.Now().UnixNano())
}

// clientEventHub allows dealing with client event handlers.
// All its methods are not goroutine-safe and supposed to be called
// once inside Node ConnectHandler.
type clientEventHub struct {
	aliveHandler         AliveHandler
	disconnectHandler    DisconnectHandler
	subscribeHandler     SubscribeHandler
	unsubscribeHandler   UnsubscribeHandler
	publishHandler       PublishHandler
	mapPublishHandler    MapPublishHandler
	mapRemoveHandler     MapRemoveHandler
	refreshHandler       RefreshHandler
	subRefreshHandler    SubRefreshHandler
	rpcHandler           RPCHandler
	messageHandler       MessageHandler
	presenceHandler      PresenceHandler
	presenceStatsHandler PresenceStatsHandler
	historyHandler       HistoryHandler
	stateSnapshotHandler StateSnapshotHandler
	trackHandler         TrackHandler
	untrackHandler       UntrackHandler
}

// OnAlive allows setting AliveHandler.
// AliveHandler called periodically for active client connection.
func (c *Client) OnAlive(h AliveHandler) {
	c.eventHub.aliveHandler = h
}

// OnRefresh allows setting RefreshHandler.
// RefreshHandler called when it's time to refresh expiring client connection.
func (c *Client) OnRefresh(h RefreshHandler) {
	c.eventHub.refreshHandler = h
}

// OnDisconnect allows setting DisconnectHandler.
// DisconnectHandler called when client disconnected.
func (c *Client) OnDisconnect(h DisconnectHandler) {
	c.eventHub.disconnectHandler = h
}

// OnMessage allows setting MessageHandler.
// MessageHandler called when client sent asynchronous message.
func (c *Client) OnMessage(h MessageHandler) {
	c.eventHub.messageHandler = h
}

// OnRPC allows setting RPCHandler.
// RPCHandler will be executed on every incoming RPC call.
func (c *Client) OnRPC(h RPCHandler) {
	c.eventHub.rpcHandler = h
}

// OnSubRefresh allows setting SubRefreshHandler.
// SubRefreshHandler called when it's time to refresh client subscription.
func (c *Client) OnSubRefresh(h SubRefreshHandler) {
	c.eventHub.subRefreshHandler = h
}

// OnSubscribe allows setting SubscribeHandler.
// SubscribeHandler called when client subscribes on a channel.
func (c *Client) OnSubscribe(h SubscribeHandler) {
	c.eventHub.subscribeHandler = h
}

// OnUnsubscribe allows setting UnsubscribeHandler.
// UnsubscribeHandler called when client unsubscribes from channel, and once for
// every subscribe attempt allowed by SubscribeHandler which ended without
// becoming a subscription (UnsubscribeEvent.Subscribed is false then).
func (c *Client) OnUnsubscribe(h UnsubscribeHandler) {
	c.eventHub.unsubscribeHandler = h
}

// OnPublish allows setting PublishHandler.
// PublishHandler called when client publishes message into channel.
func (c *Client) OnPublish(h PublishHandler) {
	c.eventHub.publishHandler = h
}

// OnMapPublish allows setting MapPublishHandler.
// MapPublishHandler called when client publishes into map channel.
func (c *Client) OnMapPublish(h MapPublishHandler) {
	c.eventHub.mapPublishHandler = h
}

// OnMapRemove allows setting MapRemoveHandler.
// MapRemoveHandler called when client wants to remove a key from map channel.
func (c *Client) OnMapRemove(h MapRemoveHandler) {
	c.eventHub.mapRemoveHandler = h
}

// OnPresence allows setting PresenceHandler.
// PresenceHandler called when Presence request from client received.
// At this moment you can only return a custom error or disconnect client.
func (c *Client) OnPresence(h PresenceHandler) {
	c.eventHub.presenceHandler = h
}

// OnPresenceStats allows settings PresenceStatsHandler.
// PresenceStatsHandler called when Presence Stats request from client received.
// At this moment you can only return a custom error or disconnect client.
func (c *Client) OnPresenceStats(h PresenceStatsHandler) {
	c.eventHub.presenceStatsHandler = h
}

// OnHistory allows settings HistoryHandler.
// HistoryHandler called when History request from client received.
// At this moment you can only return a custom error or disconnect client.
func (c *Client) OnHistory(h HistoryHandler) {
	c.eventHub.historyHandler = h
}

// OnTrack allows setting TrackHandler.
// TrackHandler called when client sends a track request on a keyed channel.
func (c *Client) OnTrack(h TrackHandler) {
	c.eventHub.trackHandler = h
}

// OnUntrack allows setting UntrackHandler.
// UntrackHandler called when client untracks keys on a keyed channel.
func (c *Client) OnUntrack(h UntrackHandler) {
	c.eventHub.untrackHandler = h
}

const (
	// flagSubscribed will be set upon successful Subscription to a channel.
	// Until that moment channel exists in client Channels map only to track
	// duplicate subscription requests.
	flagSubscribed uint16 = 1 << iota
	flagEmitPresence
	flagEmitJoinLeave
	flagPushJoinLeave
	flagPositioning
	flagServerSide
	flagClientSideRefresh
	flagDeltaAllowed
	flagMap                  // Channel uses map subscription (presence via MapBroker)
	flagMapPresence          // Presence subscription (:clients or :users suffix)
	flagMapClientPresence    // Emit to {channel}:clients, key=clientId, full ClientInfo
	flagMapUserPresence      // Emit to {channel}:users, key=userId, no info
	flagCleanupOnUnsubscribe // Clean up keys by client_id when subscription ends
	flagKeyed                // Channel uses keyed subscription (shared poll track/untrack)
	// flagServerTagsFilter marks a subscription narrowed by a server-controlled
	// tags filter. Such a subscriber is refused history: history is not filtered,
	// so it would hand out the publications the filter withholds (see handleHistory).
	flagServerTagsFilter
	// flagInsufficientState marks a subscription which lost publications and
	// waits to be ended, see insufficient_state_spread.go. It gets no
	// publications.
	flagInsufficientState
)

// ChannelContext contains extra context for channel connection subscribed to.
// Note: this struct is aligned to consume less memory.
type ChannelContext struct {
	subscribingCh     chan struct{}
	joinGate          *joinGate
	info              []byte
	streamPosition    StreamPosition
	expireAt          int64
	positionCheckTime int64
	metaTTLSeconds    int64
	flags             uint16
	subscribeAllowed  bool // Reservation of an attempt SubscribeHandler allowed, see answerSubscribeCallback.
	// metaTTLInitialSeconds is SubscribeOptions.HistoryMetaTTLInitial rounded up
	// (not to 0), -1 when it is negative (off), in the padding after flags and
	// subscribeAllowed.
	metaTTLInitialSeconds    int32
	mapClientPresenceChannel string
	mapUserPresenceChannel   string
	// subGen identifies this subscription generation; it matches the subGen the
	// subscription carries in the hub. Unsubscribe reads it here and passes it to
	// hub removal so a stale unsubscribe cannot remove a newer resubscribe's hub
	// entry. See subInfo.subGen.
	subGen uint64
	// Source is a source of subscription application can set in SubscribeHandler.
	Source uint8
}

func channelHasFlag(flags, flag uint16) bool {
	return flags&flag != 0
}

type timerOp uint8

const (
	timerOpStale    timerOp = 1
	timerOpPresence timerOp = 2
	timerOpExpire   timerOp = 3
	timerOpPing     timerOp = 4
	timerOpPong     timerOp = 5
)

type status uint8

const (
	statusConnecting status = 1
	statusConnected  status = 2
	statusClosed     status = 3
)

// ConnectRequest can be used in a unidirectional connection case to
// pass initial connection information from a client-side.
type ConnectRequest struct {
	// Token is an optional token from a client.
	Token string
	// Data is an optional custom data from a client.
	Data []byte
	// Name of a client.
	Name string
	// Version of a client.
	Version string
	// Subs is a map with channel subscription state (for recovery on connect).
	Subs map[string]SubscribeRequest
	// Headers represent headers which may be used for headers emulation feature.
	Headers map[string]string
}

// SubscribeRequest contains state of subscription to a channel.
type SubscribeRequest struct {
	// Recover enables publication recovery for a channel.
	Recover bool
	// Epoch last seen by a client.
	Epoch string
	// Offset last seen by a client.
	Offset uint64
}

func (r *ConnectRequest) toProto() *protocol.ConnectRequest {
	if r == nil {
		return nil
	}
	req := &protocol.ConnectRequest{
		Token:   r.Token,
		Data:    r.Data,
		Name:    r.Name,
		Version: r.Version,
		Headers: r.Headers,
	}
	if len(r.Subs) > 0 {
		subs := make(map[string]*protocol.SubscribeRequest, len(r.Subs))
		for k, v := range r.Subs {
			subs[k] = &protocol.SubscribeRequest{
				Recover: v.Recover,
				Epoch:   v.Epoch,
				Offset:  v.Offset,
			}
		}
		req.Subs = subs
	}
	return req
}

// Client represents client connection to server.
type Client struct {
	mu               sync.RWMutex
	connectMu        sync.Mutex    // allows syncing connect with disconnect.
	presenceMu       sync.Mutex    // allows syncing presence routine with client closing.
	presenceInFlight atomic.Bool   // guards against overlapping presence ticks.
	closing          atomic.Bool   // set before close blocks on presenceMu.
	closeDone        chan struct{} // closed when the first close() ends.
	subGenCounter    atomic.Uint64 // monotonic per-subscription generation, see subInfo.subGen.
	ctx              context.Context
	transport        Transport
	node             *Node
	exp              int64
	channels         map[string]ChannelContext
	messageWriter    *writer
	perChannelWriter *perChannelWriter
	pubSubSync       recovery.PubSubSync[pendingPublication]
	uid              string
	session          string
	user             string
	info             []byte
	storage          map[string]any
	// profile is the application context this connection belongs to, resolved at
	// connect: what an OnConnecting handler set, or failing that what the client
	// declared. Empty means unclassified.
	profile                string
	storageMu              sync.Mutex
	metricName             string // Make a unique.Handle.
	metricVersion          string // Make a unique.Handle.
	labels                 map[string]string
	labelCombinationCached atomic.Pointer[clientLabelCombination] // Cached pointer to shared label combination
	authenticated          bool
	clientSideRefresh      bool
	status                 status
	timerOp                timerOp
	connectDone            atomic.Bool // See waitConnectReply. Fills padding after timerOp.
	nextPresence           int64
	nextExpire             int64
	nextPing               int64
	nextPong               int64
	lastSeen               int64
	lastPing               int64
	pingInterval           time.Duration
	pongTimeout            time.Duration
	eventHub               *clientEventHub
	timer                  *time.Timer
	timerCanceler          TimerCanceler // TimerCanceler if TimerScheduler is used.
	insufficientStateAt    time.Time     // When disconnectInsufficientState runs, zero: not planned.
	startWriterOnce        sync.Once
	pingPongLatency        atomic.Int64
	connectedAtMS          int64
	replyWithoutQueue      bool
	unusable               bool
	pendingUnsubscribes    int32 // See addPendingUnsubscribeLocked. Guarded by c.mu.
	// presenceTickAdding is set while the presence tick's presence adds are in
	// flight, see handOverLeaveToTickLocked. Guarded by c.mu.
	presenceTickAdding bool
	// closeDisconnect is the Disconnect the client was closed with, set together
	// with statusClosed.
	closeDisconnect *Disconnect
	// tracking holds state for subscribe attempts and unsubscribes which most
	// connections never need, allocated on first use.
	tracking *subscribeTracking

	// mapSubscribing tracks map subscriptions that are still loading (not yet live).
	mapSubscribing map[string]*mapSubscribeState
	// mapPaginationLocks tracks channels currently being paginated to prevent concurrent pagination.
	mapPaginationLocks map[string]struct{}
	// keyedTracks counts shared poll track requests of a channel between their
	// commit and their join to the keyed hub, see startKeyedTrackLocked.
	keyedTracks map[string]int
	// trackRequests counts shared poll track requests of a channel from their
	// OnTrack call to the end of its callback, see handleUntrack.
	trackRequests map[string]int

	// keyed holds per-connection keyed subscription state (shared poll).
	// nil until first keyed subscribe.
	keyed *keyedState
}

// ClientCloseFunc must be called on Transport handler close to clean up Client.
type ClientCloseFunc func() error

// NewClient initializes new Client.
func NewClient(ctx context.Context, n *Node, t Transport) (*Client, ClientCloseFunc, error) {
	uidObject, err := uuid.NewRandom()
	if err != nil {
		return nil, nil, err
	}
	uid := uidObject.String()

	var session string
	if t.Unidirectional() || t.Emulation() {
		sessionObject, err := uuid.NewRandom()
		if err != nil {
			return nil, nil, err
		}
		session = sessionObject.String()
	}

	client := &Client{
		ctx:           ctx,
		uid:           uid,
		session:       session,
		node:          n,
		transport:     t,
		channels:      make(map[string]ChannelContext),
		status:        statusConnecting,
		closeDone:     make(chan struct{}),
		eventHub:      &clientEventHub{},
		connectedAtMS: time.Now().UnixMilli(),
	}
	client.pingPongLatency.Store(-1)

	staleCloseDelay := n.config.ClientStaleCloseDelay
	if staleCloseDelay > 0 {
		client.mu.Lock()
		client.timerOp = timerOpStale
		if client.node.timerScheduler != nil {
			client.timerCanceler = client.node.timerScheduler.ScheduleTimer(staleCloseDelay, client.onTimerOp)
		} else {
			client.timer = time.AfterFunc(staleCloseDelay, client.onTimerOp)
		}
		client.mu.Unlock()
	}
	return client, func() error { return client.close(DisconnectConnectionClosed) }, nil
}

var defaultUniErrorCodeToDisconnect = map[uint32]Disconnect{
	ErrorExpired.Code:          DisconnectExpired,
	ErrorTokenExpired.Code:     DisconnectExpired,
	ErrorTooManyRequests.Code:  DisconnectTooManyRequests,
	ErrorPermissionDenied.Code: DisconnectPermissionDenied,
}

func (c *Client) extractUnidirectionalDisconnect(err error) Disconnect {
	disconnect, ok := disconnectFromError(err)
	if ok {
		return *disconnect
	}
	var clientErr *Error
	if errors.As(err, &clientErr) {
		if c.node.config.UnidirectionalCodeToDisconnect != nil {
			if d, found := c.node.config.UnidirectionalCodeToDisconnect[clientErr.Code]; found {
				return d
			}
		}
		if d, found := defaultUniErrorCodeToDisconnect[clientErr.Code]; found {
			return d
		}
		return DisconnectServerError
	}
	return DisconnectServerError
}

// Connect supposed to be called only from a unidirectional transport layer
// to pass initial information about connection and thus initiate Node.OnConnecting
// event. Bidirectional transport initiate connecting workflow automatically
// since client passes Connect command upon successful connection establishment
// with a server. If there is an error during connect method processing Centrifuge
// extracts Disconnect from it and closes the connection with that Disconnect message.
func (c *Client) Connect(req ConnectRequest) {
	c.ProtocolConnect(req.toProto())
}

// ConnectNoErrorToDisconnect is the same as Client.Connect but does not try to extract
// Disconnect code from the error returned by the connect logic, instead it just returns
// the error to the caller. This error must be handled by the caller on the Transport level,
// and the connection must be closed on Transport level upon receiving an error.
func (c *Client) ConnectNoErrorToDisconnect(req ConnectRequest) error {
	return c.ProtocolConnectNoErrorToDisconnect(req.toProto())
}

// ProtocolConnect accepts protocol.ConnectRequest directly. It adds dependency to protocol package,
// so prefer using Connect or ConnectNoErrorToDisconnect methods until necessary.
func (c *Client) ProtocolConnect(req *protocol.ConnectRequest) {
	// unidirectionalConnect never returns errors when errorToDisconnect is true.
	_ = c.unidirectionalConnect(req, req.SizeCF(), true)
}

// ProtocolConnectNoErrorToDisconnect accepts protocol.ConnectRequest directly. It adds dependency to
// protocol package, so prefer ConnectNoErrorToDisconnect methods until necessary.
func (c *Client) ProtocolConnectNoErrorToDisconnect(req *protocol.ConnectRequest) error {
	return c.unidirectionalConnect(req, req.SizeCF(), false)
}

func (c *Client) getDisconnectPushReply(d Disconnect) ([]byte, error) {
	disconnect := &protocol.Disconnect{
		Code:   d.Code,
		Reason: d.Reason,
	}
	push := &protocol.Push{
		Disconnect: disconnect,
	}
	if c.node.logEnabled(LogLevelTrace) {
		c.traceOutPush(push)
	}
	return c.encodeReply(&protocol.Reply{
		Push: push,
	})
}

func hasFlag(flags, flag uint64) bool {
	return flags&flag != 0
}

func (c *Client) issueCommandReadEvent(cmd *protocol.Command, size int) error {
	if c.node.clientEvents.commandReadHandler != nil {
		return c.node.clientEvents.commandReadHandler(c, CommandReadEvent{
			Command:     cmd,
			CommandSize: size,
		})
	}
	return nil
}

func (c *Client) issueCommandProcessedEvent(event CommandProcessedEvent) {
	if c.node.clientEvents.commandProcessedHandler != nil {
		c.node.clientEvents.commandProcessedHandler(c, event)
	}
}

func (c *Client) unidirectionalConnect(connectRequest *protocol.ConnectRequest, connectCmdSize int, errorToDisconnect bool) error {
	started := time.Now()

	var cmd *protocol.Command

	if c.node.logEnabled(LogLevelTrace) {
		cmd = &protocol.Command{Id: 1, Connect: connectRequest}
		c.traceInCmd(cmd)
	}

	if c.node.clientEvents.commandReadHandler != nil {
		cmd = &protocol.Command{Id: 1, Connect: connectRequest}
		err := c.issueCommandReadEvent(cmd, connectCmdSize)
		if err != nil {
			if c.node.clientEvents.commandProcessedHandler != nil {
				c.handleCommandFinished(cmd, protocol.FrameTypeConnect, err, nil, started, "")
			}
			if errorToDisconnect {
				d := c.extractUnidirectionalDisconnect(err)
				go func() { _ = c.close(d) }()
				return nil
			}
			return err
		}
	}
	err := c.connectCmd(connectRequest, nil, time.Time{}, nil)
	if err != nil {
		if c.node.clientEvents.commandProcessedHandler != nil {
			c.handleCommandFinished(cmd, protocol.FrameTypeConnect, err, nil, started, "")
		}
		if errorToDisconnect {
			d := c.extractUnidirectionalDisconnect(err)
			go func() { _ = c.close(d) }()
			return nil
		}
		return err
	}
	if c.node.clientEvents.commandProcessedHandler != nil {
		c.handleCommandFinished(cmd, protocol.FrameTypeConnect, nil, nil, started, "")
	}
	c.triggerConnect()
	c.scheduleOnConnectTimers()
	return nil
}

func (c *Client) onTimerOp() {
	c.mu.Lock()
	if c.status == statusClosed {
		c.mu.Unlock()
		return
	}
	op := c.timerOp
	c.mu.Unlock()

	// A TimerScheduler may run callbacks on a goroutine shared with other
	// connections (Centrifugo PRO's timer wheel runs a batch of a bucket's
	// callbacks per goroutine). Timer ops that can block on the network must not
	// run there, or one connection delays unrelated connections' pings:
	//
	//   - presence: one PresenceManager/MapBroker round trip per channel.
	//   - expire:   RefreshHandler, which applications commonly back with an HTTP
	//               call (Centrifugo's refresh proxy runs it inline unless
	//               client concurrency is configured).
	//   - stale:    close() -> unsubscribe -> presence removal round trips.
	//
	// Ping and pong stay inline: they only touch local state and the write queue,
	// and they are the frequent ops a batching scheduler exists to amortize.
	//
	// On the default path time.AfterFunc already invokes this callback on its own
	// goroutine, so nothing is spawned.
	offload := c.node.timerScheduler != nil

	switch op {
	case timerOpStale:
		if offload {
			go c.closeStale()
		} else {
			c.closeStale()
		}
	case timerOpPresence:
		if c.presenceTickIdle() {
			// Nothing to do on this tick: re-armed inline, no goroutine.
			return
		}
		// presenceInFlight is only a hint here — updatePresence re-checks it with a
		// CAS. It avoids spawning a goroutine just to discover a tick is already
		// running, which is the common case when PresenceManager is slow.
		if offload && !c.presenceInFlight.Load() {
			go c.updatePresence()
		} else {
			c.updatePresence()
		}
	case timerOpExpire:
		if offload {
			go c.expire()
		} else {
			c.expire()
		}
	case timerOpPing:
		c.sendPing()
	case timerOpPong:
		c.checkPong()
	}
}

// Lock must be held outside.
func (c *Client) scheduleNextTimer() {
	if c.status == statusClosed {
		return
	}
	c.stopTimer() // Cancel any existing timer.
	var minEventTime int64
	var nextTimerOp timerOp
	var needTimer bool
	if c.nextExpire > 0 {
		nextTimerOp = timerOpExpire
		minEventTime = c.nextExpire
		needTimer = true
	}
	if c.nextPresence > 0 && (minEventTime == 0 || c.nextPresence < minEventTime) {
		nextTimerOp = timerOpPresence
		minEventTime = c.nextPresence
		needTimer = true
	}
	if c.nextPing > 0 && (minEventTime == 0 || c.nextPing < minEventTime) {
		nextTimerOp = timerOpPing
		minEventTime = c.nextPing
		needTimer = true
	}
	if c.nextPong > 0 && (minEventTime == 0 || c.nextPong < minEventTime) {
		nextTimerOp = timerOpPong
		minEventTime = c.nextPong
		needTimer = true
	}
	if needTimer {
		c.timerOp = nextTimerOp
		afterDuration := time.Duration(minEventTime-time.Now().UnixNano()) * time.Nanosecond
		if c.node.timerScheduler != nil {
			c.timerCanceler = c.node.timerScheduler.ScheduleTimer(afterDuration, c.onTimerOp)
		} else {
			if c.timer != nil {
				c.timer.Reset(afterDuration)
			} else {
				c.timer = time.AfterFunc(afterDuration, c.onTimerOp)
			}
		}
	}
}

// Lock must be held outside.
func (c *Client) stopTimer() {
	if c.node.timerScheduler != nil {
		if c.timerCanceler != nil {
			c.timerCanceler.Cancel()
			c.timerCanceler = nil
		}
	} else if c.timer != nil {
		c.timer.Stop()
	}
}

func getPingData(uni bool, protoType ProtocolType) []byte {
	if uni {
		if protoType == ProtocolTypeJSON {
			return jsonPingPush
		}
		return protobufPingPush
	}
	if protoType == ProtocolTypeJSON {
		return jsonPingReply
	}
	return protobufPingReply
}

func (c *Client) sendPing() {
	c.mu.Lock()
	c.lastPing = time.Now().UnixNano()
	c.mu.Unlock()
	unidirectional := c.transport.Unidirectional()
	// TODO: can/should we write pings directly without going through messageWriter?
	//err := c.messageWriter.config.WriteFn(queue.Item{
	//	Data:      getPingData(unidirectional, c.transport.Protocol()),
	//	FrameType: protocol.FrameTypeServerPing,
	//})
	//if err != nil {
	//	go func() { _ = c.close(DisconnectWriteError) }()
	//	return
	//}
	_ = c.writeEncodedPushData(getPingData(unidirectional, c.transport.Protocol()), "", "", protocol.FrameTypeServerPing, ChannelBatchConfig{})
	if c.node.logEnabled(LogLevelTrace) {
		c.traceOutReply(emptyReply)
	}
	c.mu.Lock()
	if c.pongTimeout > 0 && !unidirectional {
		c.nextPong = time.Now().Add(c.pongTimeout).UnixNano()
	}
	c.addPingUpdate(false, true)
	c.mu.Unlock()
}

func (c *Client) checkPong() {
	c.mu.RLock()
	lastPing := c.lastPing
	if lastPing < 0 {
		lastPing = -lastPing
	}
	lastSeen := c.lastSeen
	c.mu.RUnlock()
	if lastSeen < lastPing {
		go func() { c.Disconnect(DisconnectNoPong) }()
		return
	}
	diff := lastSeen - lastPing
	c.node.metrics.observePingPongDuration(time.Duration(diff)*time.Nanosecond, c.transport.Name(), c)
	c.pingPongLatency.Store(diff)
	c.mu.Lock()
	c.nextPong = 0
	c.scheduleNextTimer()
	c.mu.Unlock()
}

// Lock must be held outside.
func (c *Client) addPingUpdate(isFirst bool, scheduleNext bool) {
	delay := c.pingInterval
	if isFirst {
		// Send first ping in random interval between PingInterval/2 and PingInterval to
		// spread ping-pongs in time (useful when many connections reconnect
		// almost immediately).
		pingNanoseconds := c.pingInterval.Nanoseconds()
		delay = time.Duration(pingNanoseconds/2) + time.Duration(randSource.Int63n(pingNanoseconds/2))*time.Nanosecond
	}
	c.nextPing = time.Now().Add(delay).UnixNano()
	if scheduleNext {
		c.scheduleNextTimer()
	}
}

// Lock must be held outside.
func (c *Client) addPresenceUpdate(isFirst bool, scheduleNext bool) {
	delay := c.node.config.ClientPresenceUpdateInterval
	if isFirst {
		// Spread in time first presence update.
		intervalNanoseconds := c.node.config.ClientPresenceUpdateInterval.Nanoseconds()
		delay = time.Duration(intervalNanoseconds/2) + time.Duration(randSource.Int63n(intervalNanoseconds/2))*time.Nanosecond
	}
	c.nextPresence = time.Now().Add(delay).UnixNano()
	if scheduleNext {
		c.scheduleNextTimer()
	}
}

// Lock must be held outside.
func (c *Client) addExpireUpdate(after time.Duration, scheduleNext bool) {
	c.nextExpire = time.Now().Add(after).UnixNano()
	if scheduleNext {
		c.scheduleNextTimer()
	}
}

// closeStale closes connection if it's not authenticated yet, or it's
// unusable but still not closed. At moment used to close client connections
// which have not sent valid connect command in a reasonable time interval after
// establishing connection with a server.
func (c *Client) closeStale() {
	c.mu.RLock()
	authenticated := c.authenticated
	unusable := c.unusable
	closed := c.status == statusClosed
	c.mu.RUnlock()
	if (!authenticated || unusable) && !closed {
		_ = c.close(DisconnectStale)
	}
}

func (c *Client) writeEncodedPushData(data []byte, ch string, key string, frameType protocol.FrameType, batchConfig ChannelBatchConfig) error {
	return c.writeQueueItem(queue.Item{
		Data:      data,
		Key:       key,
		FrameType: frameType,
	}, ch, batchConfig)
}

// writeEncodedPublicationData writes a live publication push. pubTime is the
// publication time (Publication.Time), used to observe the publication write lag
// once the push is written to the transport.
func (c *Client) writeEncodedPublicationData(data []byte, ch string, key string, pubTime int64, batchConfig ChannelBatchConfig) error {
	item := queue.Item{
		Data:      data,
		Key:       key,
		FrameType: protocol.FrameTypePushPublication,
	}
	if pubTime > 0 && c.node.metrics.publicationWriteLagEnabled() {
		item.PubTime = uint32(pubTime)
	}
	return c.writeQueueItem(item, ch, batchConfig)
}

func (c *Client) writeQueueItem(item queue.Item, ch string, batchConfig ChannelBatchConfig) error {
	if c.node.config.Metrics.GetChannelNamespaceLabel != nil {
		item.Channel = ch
	}
	if ch != "" && (batchConfig.MaxSize > 0 || batchConfig.MaxDelay > 0) &&
		(item.FrameType == protocol.FrameTypePushPublication ||
			item.FrameType == protocol.FrameTypePushJoin ||
			item.FrameType == protocol.FrameTypePushLeave) {
		// Per channel writer helps to batch messages on the channel level working as
		// an intermediary buffer before client's connection writer.
		c.perChannelWriter.Add(item, ch, batchConfig)
		return nil
	}
	disconnect := c.messageWriter.enqueue(item)
	if disconnect != nil {
		// close in goroutine to not block message broadcast.
		c.spawnCloseUnlessClosing(*disconnect)
		return io.EOF
	}
	return nil
}

// spawnCloseUnlessClosing starts close() in a goroutine for a broadcast-path
// write failure, unless a close is already running. The guard matters because a
// closing connection stays in the hub's subscription shards until close() gets
// to the per-channel cleanup - and that cleanup makes PresenceManager/Broker
// round trips, so under slow Redis the window is long. Every publication landing
// in it fails to enqueue (the writer is already closed) and would otherwise
// spawn a goroutine that just blocks on presenceMu until the in-flight close
// finishes: one goroutine per message per closing connection, worst exactly when
// Redis is slowest. The in-flight close already performs the teardown, so there
// is nothing for these to do.
func (c *Client) spawnCloseUnlessClosing(disconnect Disconnect) {
	if c.closing.Load() {
		return
	}
	go func() { _ = c.close(disconnect) }()
}

// joinGate orders the unsubscribe's presence removal and leave after the
// presence add and join which the subscribe does once it is live. Between the
// commit and those, an unsubscribe can already remove the subscription: the one
// of them which comes second does the removal and leave, nobody waits. Set for a
// subscription which adds presence or publishes join after the commit.
type joinGate struct {
	mu     sync.Mutex
	joined bool
	left   bool
	added  bool
}

// setAdded notes that the client was added to presence, see presenceAdded.
func (g *joinGate) setAdded() {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.added = true
}

// presenceAdded reports whether the client was added to presence already. Until
// then an add of the presence tick is not a refresh (AddPresenceOptions.Refresh):
// it comes before the add of the subscribe, or that one failed, and must publish
// the join.
func (g *joinGate) presenceAdded() bool {
	if g == nil {
		return true
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.added
}

// join is called by the subscribe after its presence add and join (or where it
// skips them). Reports whether the subscription was unsubscribed meanwhile, so
// the caller must do the removal and leave.
func (g *joinGate) join() bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.joined = true
	return g.left
}

// leave is called by the unsubscribe. Reports whether it does the removal and
// leave itself, otherwise join does them.
func (g *joinGate) leave() bool {
	if g == nil {
		return true
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.left = true
	return g.joined
}

// finishJoin is called by every subscribe path after the subscription went live
// and its presence and join were done, see joinGate.
func (c *Client) finishJoin(channel string, chCtx ChannelContext) {
	if !chCtx.joinGate.join() {
		return
	}
	c.mu.Lock()
	handedOver := c.handOverLeaveToTickLocked(channel, chCtx)
	c.mu.Unlock()
	if !handedOver {
		c.removePresenceAndLeave(channel, chCtx)
		c.finishPendingLeave(channel)
	}
}

// tickLeave is a presence removal and leave handed over to the presence tick,
// see handOverLeaveToTickLocked.
type tickLeave struct {
	channel string
	chCtx   ChannelContext
}

// handOverLeaveToTickLocked hands the presence removal and leave of a removed
// subscription to the presence tick while the tick's presence adds are in
// flight, and reports whether it did.
//
// The tick checks that a channel is subscribed before its add, which is a
// network call: an add of a subscription removed meanwhile can land after the
// removal, put the entry back and, with join/leave, publish a join for a
// subscription which ended. Done by the tick after its adds returned, the
// removal comes after them: the add only touches the entry, the removal
// publishes the leave. The caller registered the pending leave
// (addPendingLeaveLocked), so a resubscribe to the channel waits for it and its
// join comes after the leave.
//
// A subscription subscribed after the tick's snapshot has no add in flight and
// is handed over too: its removal only waits for the tick's adds then.
func (c *Client) handOverLeaveToTickLocked(channel string, chCtx ChannelContext) bool {
	if !c.presenceTickAdding || !hasTickPresence(chCtx.flags) {
		return false
	}
	t := c.trackingLocked()
	t.tickLeaves = append(t.tickLeaves, tickLeave{channel: channel, chCtx: chCtx})
	return true
}

// finishTickPresenceAdds is called by the presence tick once all its presence
// adds returned: it does the presence removals and leaves handed over meanwhile,
// see handOverLeaveToTickLocked.
func (c *Client) finishTickPresenceAdds() {
	c.mu.Lock()
	c.presenceTickAdding = false
	var leaves []tickLeave
	if c.tracking != nil {
		leaves = c.tracking.tickLeaves
		c.tracking.tickLeaves = nil
	}
	c.mu.Unlock()
	for _, l := range leaves {
		c.removePresenceAndLeave(l.channel, l.chCtx)
		c.finishPendingLeave(l.channel)
	}
}

// addPendingLeaveLocked registers the presence removal and leave of a removed
// subscription, done by the unsubscribe or left to the subscribe still
// publishing the join (see joinGate). Until it is done, a new subscribe to the
// channel waits (or it would remove the new subscription's presence and publish
// a leave after its join), and close() waits before DisconnectHandler.
func (c *Client) addPendingLeaveLocked(channel string) {
	c.addPendingUnsubscribeLocked()
	c.trackingLocked().channelLeaves.add(channel)
}

func (c *Client) finishPendingLeave(channel string) {
	c.mu.Lock()
	c.tracking.channelLeaves.remove(channel)
	c.signalLocked()
	c.finishPendingUnsubscribeLocked()
	c.mu.Unlock()
}

// mustWaitPendingLeaveLocked reports whether a server-side subscribe to the
// channel must wait for a pending leave, see addPendingLeaveLocked. The
// deadline is set on first use.
func (c *Client) mustWaitPendingLeaveLocked(channel string, deadline *time.Time) bool {
	if c.tracking == nil || !c.tracking.channelLeaves.has(channel) {
		return false
	}
	now := time.Now()
	if deadline.IsZero() {
		*deadline = now.Add(pendingUnsubscribesSubscribeTimeout.get())
	}
	return now.Before(*deadline)
}

// hasPresenceOrLeave reports whether removePresenceAndLeave has something to do
// for a subscription with these flags.
func hasPresenceOrLeave(flags uint16) bool {
	return channelHasFlag(flags, flagEmitPresence|flagEmitJoinLeave|flagMapClientPresence|flagMapUserPresence|flagCleanupOnUnsubscribe)
}

// removePresenceAndLeave removes the presence of a subscription which ended and
// publishes its leave.
func (c *Client) removePresenceAndLeave(channel string, chCtx ChannelContext) {
	c.removeChannelMapPresence(channel, chCtx)
	c.removeNodePresence(channel, chCtx.flags, chCtx.info, channelHasFlag(chCtx.flags, flagEmitJoinLeave))
}

// removeChannelMapPresence removes the map presence of a subscription which
// ended and runs its cleanup on unsubscribe.
func (c *Client) removeChannelMapPresence(channel string, chCtx ChannelContext) {
	hasMapPresenceOrCleanup := channelHasFlag(chCtx.flags, flagMapClientPresence) ||
		channelHasFlag(chCtx.flags, flagMapUserPresence) ||
		channelHasFlag(chCtx.flags, flagCleanupOnUnsubscribe)
	if hasMapPresenceOrCleanup {
		err := c.removeMapPresence(channel, chCtx)
		if err != nil {
			c.node.logger.log(newErrorLogEntry(err, "error removing channel presence", map[string]any{"channel": channel, "user": c.user, "client": c.uid, "error": err.Error()}))
		}
	}
}

// removeNodePresence removes the node presence of a subscription with these
// flags and, with emitLeave, publishes its leave: decided by the
// PresenceManager together with the removal (only if the client was present),
// or unconditionally for join/leave without presence.
func (c *Client) removeNodePresence(channel string, flags uint16, chanInfo []byte, emitLeave bool) {
	hasPresence := channelHasFlag(flags, flagEmitPresence)
	emitLeave = emitLeave && channelHasFlag(flags, flagEmitJoinLeave)
	if !hasPresence && !emitLeave {
		return
	}
	err := c.node.removePresence(channel, &ClientInfo{
		ClientID: c.uid,
		UserID:   c.user,
		ConnInfo: c.connInfo(),
		ChanInfo: chanInfo,
	}, RemovePresenceOptions{EmitLeave: emitLeave, SkipStore: !hasPresence})
	if err != nil {
		c.node.logger.log(newErrorLogEntry(err, "error removing channel presence", map[string]any{"channel": channel, "user": c.user, "client": c.uid, "error": err.Error()}))
	}
}

// publishJoinAndPresence publishes join notification and sets up map presence
// for a channel after subscribe. Must be called with non-nil clientInfo.
//
// With presence, the join was published by the presence add before the
// commit (subscribeCmd): only a join without presence is published here.
func (c *Client) publishJoinAndPresence(channel string, chCtx ChannelContext, clientInfo *ClientInfo) {
	if channelHasFlag(chCtx.flags, flagEmitJoinLeave) && !channelHasFlag(chCtx.flags, flagEmitPresence) {
		_ = c.node.addPresence(channel, clientInfo, AddPresenceOptions{EmitJoin: true, SkipStore: true})
	}
	if chCtx.mapClientPresenceChannel != "" {
		if err := c.addMapClientPresence(chCtx.mapClientPresenceChannel, clientInfo); err != nil {
			c.node.logger.log(newErrorLogEntry(err, "error adding map client presence", map[string]any{
				"channel": channel, "user": c.user, "client": c.uid,
			}))
		}
	}
	if chCtx.mapUserPresenceChannel != "" {
		if err := c.addMapUserPresence(chCtx.mapUserPresenceChannel); err != nil {
			c.node.logger.log(newErrorLogEntry(err, "error adding map user presence", map[string]any{
				"channel": channel, "user": c.user, "client": c.uid,
			}))
		}
	}
}

// updateChannelPresence updates client presence info for channel so it
// won't expire until client disconnect.
//
// An unsubscribe of the channel while the add is in flight hands its presence
// removal to the tick, so the removal comes after the add, see
// handOverLeaveToTickLocked.
func (c *Client) updateChannelPresence(ch string, chCtx ChannelContext) error {
	if !hasTickPresence(chCtx.flags) {
		return nil
	}

	c.mu.RLock()
	if _, ok := c.channels[ch]; !ok {
		c.mu.RUnlock()
		return nil
	}
	connInfo := c.info
	c.mu.RUnlock()

	info := &ClientInfo{
		ClientID: c.uid,
		UserID:   c.user,
		ConnInfo: connInfo,
		ChanInfo: chCtx.info,
	}

	if channelHasFlag(chCtx.flags, flagEmitPresence) {
		// A present client is touched silently. One whose entry vanished is
		// added back, with a join if a leave may have been published for it
		// (see AddPresenceOptions.Refresh).
		err := c.node.addPresence(ch, info, AddPresenceOptions{EmitJoin: channelHasFlag(chCtx.flags, flagEmitJoinLeave), Refresh: chCtx.joinGate.presenceAdded()})
		if err != nil {
			return err
		}
		chCtx.joinGate.setAdded()
	}

	if channelHasFlag(chCtx.flags, flagMapClientPresence) || channelHasFlag(chCtx.flags, flagMapUserPresence) {
		err := c.updateMapPresence(info, chCtx)
		if err != nil {
			return err
		}
	}

	return nil
}

// tickDutyParams carries the values a duty needs from Config. It exists so the
// duty runner takes no callback: a closure would capture Config, and copying
// that struct to the heap on every tick of every connection costs more than the
// work it dispatches.
type tickDutyParams struct {
	positionCheckDelay time.Duration
}

// runTickDutyOn performs a single duty for one channel. Duties are dispatched by
// constant rather than by function value so the sequential path stays
// allocation-free.
func (c *Client) runTickDutyOn(duty tickDuty, item *channelTickItem, params tickDutyParams) {
	switch duty {
	case dutyPresence:
		c.updateChannelPresenceItem(item)
	case dutyPosition:
		item.positionInvalid = !c.checkPosition(params.positionCheckDelay, item.channel, item.ctx)
	}
}

// runTickDuty performs duty for every snapshot entry carrying it, with at most
// concurrency of them in flight.
//
// With concurrency <= 1 — the default — this is a plain sequential loop: no
// counting pass, no goroutines, no allocations. Connections with a single
// channel carrying the duty also stay sequential, since there is nothing to
// overlap. Each entry is only ever touched by one worker, so a duty may write to
// its item without synchronization.
func (c *Client) runTickDuty(snapshot []channelTickItem, duty tickDuty, concurrency int, params tickDutyParams) {
	if concurrency <= 1 {
		c.runTickDutySequential(snapshot, duty, params)
		return
	}

	var count int
	for i := range snapshot {
		if snapshot[i].duties&duty != 0 {
			count++
		}
	}
	if count == 0 {
		return
	}
	if count == 1 || concurrency > count {
		if count == 1 {
			c.runTickDutySequential(snapshot, duty, params)
			return
		}
		concurrency = count
	}

	var next atomic.Int64
	var wg sync.WaitGroup
	wg.Add(concurrency)
	for w := 0; w < concurrency; w++ {
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= len(snapshot) {
					return
				}
				if c.closing.Load() {
					return
				}
				if snapshot[i].duties&duty != 0 {
					c.runTickDutyOn(duty, &snapshot[i], params)
				}
			}
		}()
	}
	wg.Wait()
}

func (c *Client) runTickDutySequential(snapshot []channelTickItem, duty tickDuty, params tickDutyParams) {
	for i := range snapshot {
		if c.closing.Load() {
			return
		}
		if snapshot[i].duties&duty != 0 {
			c.runTickDutyOn(duty, &snapshot[i], params)
		}
	}
}

func (c *Client) updateChannelPresenceItem(item *channelTickItem) {
	if err := c.updateChannelPresence(item.channel, item.ctx); err != nil {
		c.node.logger.log(newErrorLogEntry(err, "error updating presence for channel", map[string]any{
			"channel": item.channel, "user": c.user, "client": c.uid, "error": err.Error()}))
	}
}

// Context returns client Context. This context will be canceled
// as soon as client connection closes.
func (c *Client) Context() context.Context {
	return c.ctx
}

func (c *Client) checkSubscriptionExpiration(channel string, channelContext ChannelContext, delay time.Duration, resultCB func(bool)) {
	nowUnix := c.node.nowTimeGetter().Unix()
	expireAt := channelContext.expireAt
	clientSideRefresh := channelHasFlag(channelContext.flags, flagClientSideRefresh)
	if expireAt > 0 && nowUnix > expireAt+int64(delay.Seconds()) {
		// Subscription expired.
		if clientSideRefresh || c.eventHub.subRefreshHandler == nil {
			// The only way subscription could be refreshed in this case is via
			// SUB_REFRESH command sent from client but looks like that command
			// with new refreshed token have not been received in configured window.
			resultCB(false)
			return
		}
		cb := func(reply SubRefreshReply, err error) {
			if err != nil {
				resultCB(false)
				return
			}
			stf, err := newServerTagsFilter(reply.ServerTagsFilter)
			if err != nil {
				c.logInvalidServerTagsFilter(channel, err)
				resultCB(false)
				return
			}
			newExpireAt := min(reply.ExpireAt, nowUnix+maxTTLSeconds)
			if reply.Expired || (newExpireAt > 0 && newExpireAt < nowUnix) {
				resultCB(false)
				return
			}
			c.mu.Lock()
			// Gen-match the write-back: subRefreshHandler is async, so an
			// unsubscribe+resubscribe in the window installs a fresh subGen. This
			// refresh was validated against channelContext.subGen — applying its
			// expireAt/info to a newer subscription would corrupt one its token never
			// validated (mirrors handleSubRefresh and checkPosition).
			ctx, ok := c.channels[channel]
			sameSub := ok && ctx.subGen == channelContext.subGen
			if sameSub {
				if len(reply.Info) > 0 {
					ctx.info = reply.Info
				}
				ctx.expireAt = newExpireAt
				if stf != nil {
					ctx.flags |= flagServerTagsFilter
				}
				c.channels[channel] = ctx
			}
			isMapSub := sameSub && channelHasFlag(ctx.flags, flagMap)
			c.mu.Unlock()
			if sameSub && stf != nil {
				if unsub, ok := c.updateServerTagsFilter(channel, channelContext.subGen, stf, isMapSub); !ok {
					// The subscription must start over with the new filter. A
					// server-side one can't be resubscribed by the client, so the
					// connection reconnects, as on insufficient state.
					if c.isAsyncUnsubscribe(channelHasFlag(channelContext.flags, flagServerSide)) {
						go c.handleAsyncUnsubscribe(channel, channelContext.subGen, unsub)
					} else {
						go func() { _ = c.close(DisconnectInsufficientState) }()
					}
				}
			}
			resultCB(true)
		}
		// Give subscription a chance to be refreshed via SubRefreshHandler.
		event := SubRefreshEvent{Channel: channel}
		c.eventHub.subRefreshHandler(event, cb)
		return
	}
	resultCB(true)
}

// tickDuty is a bitmask of the periodic work a channel needs on a presence tick.
type tickDuty uint8

const (
	dutyPresence tickDuty = 1 << iota
	dutySubExpire
	dutyTrackExpire
	dutyPosition
)

// channelTickItem is a channel snapshot entry used by the periodic presence tick.
type channelTickItem struct {
	channel string
	ctx     ChannelContext
	duties  tickDuty
	// positionInvalid records the outcome of the stream position check. The check
	// itself may run concurrently; acting on the result (unsubscribe or
	// disconnect) is left to the sequential pass.
	positionInvalid bool
}

var presenceSnapshotPool = sync.Pool{
	New: func() any {
		s := make([]channelTickItem, 0, 16)
		return &s
	},
}

// hasTickPresence reports whether the presence tick updates presence of a
// subscription with these flags.
func hasTickPresence(flags uint16) bool {
	return channelHasFlag(flags, flagEmitPresence|flagMapClientPresence|flagMapUserPresence)
}

// channelTickDuties is the single source of truth for what the periodic tick
// does to a channel: it decides both whether a channel is worth snapshotting
// (duties != 0) and which steps the tick loop then runs for it. The loop must
// key off the returned mask rather than re-deriving these conditions — deriving
// them twice lets the two drift, and a channel silently dropped from the
// snapshot fails no test.
//
// The config-dependent conditions are passed in as booleans: they are the same
// for every channel, and Config is a large struct that must not be copied per
// channel.
func channelTickDuties(chCtx ChannelContext, positionCheckEnabled, sharedPollEnabled bool) tickDuty {
	var duties tickDuty
	if hasTickPresence(chCtx.flags) {
		duties |= dutyPresence
	}
	if chCtx.expireAt > 0 {
		duties |= dutySubExpire
	}
	if channelHasFlag(chCtx.flags, flagKeyed) && sharedPollEnabled {
		duties |= dutyTrackExpire
	}
	if channelHasFlag(chCtx.flags, flagPositioning) && positionCheckEnabled && !channelHasFlag(chCtx.flags, flagInsufficientState) {
		duties |= dutyPosition
	}
	return duties
}

// presenceTickIdle re-arms the presence tick of a client for which the tick
// has nothing to do - no subscribed channel with periodic work, no alive
// handler, not unusable - and reports whether it did. Such a client (a pool of
// mostly idle connections without presence) would otherwise get a goroutine per
// tick to find that out.
func (c *Client) presenceTickIdle() bool {
	if c.eventHub.aliveHandler != nil {
		return false
	}
	config := c.node.config
	positionCheckEnabled := config.ClientChannelPositionCheckDelay > 0
	sharedPollEnabled := config.SharedPoll.GetSharedPollChannelOptions != nil
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.status == statusClosed {
		return true
	}
	if c.unusable {
		return false
	}
	for _, channelContext := range c.channels {
		if channelHasFlag(channelContext.flags, flagSubscribed) &&
			channelTickDuties(channelContext, positionCheckEnabled, sharedPollEnabled) != 0 {
			return false
		}
	}
	c.addPresenceUpdate(false, true)
	return true
}

// updatePresence used for various periodic actions we need to do with client connections.
func (c *Client) updatePresence() {
	// A previous tick may still be draining PresenceManager calls. Skip this one
	// rather than queueing on presenceMu: the timer callback may run on a shared
	// goroutine (see TimerScheduler), and blocking it would stall unrelated
	// connections. Re-arm so ticks keep going.
	if !c.presenceInFlight.CompareAndSwap(false, true) {
		c.mu.Lock()
		if c.status != statusClosed {
			c.addPresenceUpdate(false, true)
		}
		c.mu.Unlock()
		return
	}
	defer c.presenceInFlight.Store(false)

	c.presenceMu.Lock()
	defer c.presenceMu.Unlock()
	config := c.node.config
	c.mu.Lock()
	unusable := c.unusable
	if c.status == statusClosed {
		c.mu.Unlock()
		return
	}
	// Re-arm before doing any work. Presence updates below call into
	// PresenceManager/MapBroker, which may perform network round trips, and the
	// client's single timer is shared with ping. Arming after the loop would
	// delay the ping by the whole loop duration. Arming here also gives a fixed
	// cadence rather than one that drifts by the loop duration each tick.
	c.addPresenceUpdate(false, true)
	// Snapshot channels that actually need periodic work. A snapshot is required
	// because the loop below calls into PresenceManager/MapBroker and we must not
	// hold c.mu across those. A pooled slice is used instead of a map: it needs
	// no hashing and no bucket allocation, and ticks are serialized per client
	// (presenceInFlight + presenceMu) and spread across connections, so the pool
	// holds roughly one entry per concurrently running tick rather than one per
	// connection.
	positionCheckEnabled := config.ClientChannelPositionCheckDelay > 0
	sharedPollEnabled := config.SharedPoll.GetSharedPollChannelOptions != nil
	snapshotPtr := presenceSnapshotPool.Get().(*[]channelTickItem)
	snapshot := (*snapshotPtr)[:0]
	addsPresence := false
	for channel, channelContext := range c.channels {
		if !channelHasFlag(channelContext.flags, flagSubscribed) {
			continue
		}
		duties := channelTickDuties(channelContext, positionCheckEnabled, sharedPollEnabled)
		if duties == 0 {
			continue
		}
		addsPresence = addsPresence || duties&dutyPresence != 0
		snapshot = append(snapshot, channelTickItem{channel: channel, ctx: channelContext, duties: duties})
	}
	// From the snapshot until finishTickPresenceAdds, an unsubscribe of a
	// channel with presence hands its removal to the tick, see
	// handOverLeaveToTickLocked. Set in the snapshot's critical section: a
	// subscription removed before it is not in the snapshot.
	addsPresence = addsPresence && !unusable
	c.presenceTickAdding = addsPresence
	c.mu.Unlock()
	defer func() {
		// Clear before pooling so the retained backing array does not keep
		// ChannelContext strings/byte slices alive.
		clear(snapshot)
		*snapshotPtr = snapshot[:0]
		presenceSnapshotPool.Put(snapshotPtr)
	}()

	if unusable {
		go c.closeStale()
		return
	}

	// Presence updates and stream position checks are independent per channel and
	// are pure network calls — one round trip each — so they may run with a
	// bounded number in flight, which is what lets the Redis client pipeline them
	// instead of paying channels * RTT. Their consequences are not run here:
	// deciding what an invalid position means (unsubscribe or disconnect) happens
	// sequentially in the loop below, together with the duties that invoke
	// application callbacks.
	dutyParams := tickDutyParams{positionCheckDelay: config.ClientChannelPositionCheckDelay}
	c.runTickDuty(snapshot, dutyPresence, config.clientPresenceUpdateConcurrency, dutyParams)
	if addsPresence {
		// Also when the duty bailed early (client closing): close() only removes
		// presence of channels still in c.channels.
		c.finishTickPresenceAdds()
	}
	// Called after the presence adds: an unsubscribe in AliveHandler is not
	// handed over to this goroutine, so a subscribe to the channel after it in
	// AliveHandler does not wait for this goroutine either.
	if c.eventHub.aliveHandler != nil {
		c.eventHub.aliveHandler()
	}
	c.runTickDuty(snapshot, dutyPosition, config.clientPositionCheckConcurrency, dutyParams)

	for i := range snapshot {
		item := &snapshot[i]
		channel, channelContext := item.channel, item.ctx
		// Client is closing — stop issuing work so close() does not wait for the
		// rest of the loop to drain.
		if c.closing.Load() {
			return
		}

		if item.duties&dutySubExpire != 0 {
			c.checkSubscriptionExpiration(channel, channelContext, config.ClientExpiredSubCloseDelay, func(result bool) {
				if !result {
					serverSide := channelHasFlag(channelContext.flags, flagServerSide)
					if c.isAsyncUnsubscribe(serverSide) {
						go func(ch string, subGen uint64) { c.handleAsyncUnsubscribe(ch, subGen, unsubscribeExpired) }(channel, channelContext.subGen)
					} else {
						go func() { _ = c.close(DisconnectSubExpired) }()
					}
				}
			})
		}

		if item.duties&dutyTrackExpire != 0 {
			if spOpts, ok := config.SharedPoll.GetSharedPollChannelOptions(channel); ok {
				trackExpiredDelay := spOpts.TrackExpiredExtraDelay
				if trackExpiredDelay <= 0 {
					trackExpiredDelay = 25 * time.Second
				}
				c.checkTrackExpiration(channel, trackExpiredDelay)
			}
		}

		if item.positionInvalid {
			serverSide := channelHasFlag(channelContext.flags, flagServerSide)
			if c.node.logger.enabled(LogLevelDebug) {
				c.node.logger.log(newLogEntry(LogLevelDebug, "client insufficient state from periodic check", map[string]any{"channel": channel, "user": c.user, "client": c.uid}))
			}
			if c.isAsyncUnsubscribe(serverSide) {
				go func(ch string, subGen uint64) { c.handleAsyncUnsubscribe(ch, subGen, unsubscribeInsufficientState) }(channel, channelContext.subGen)
				continue
			} else {
				go func() { c.handleInsufficientStateDisconnect() }()
				// No need to proceed after close.
				return
			}
		}
	}
}

// checkPosition returns false if the caller must end the subscription with
// insufficient state. A position behind the stream top is compared again after a
// pause, see position_recheck.go.
func (c *Client) checkPosition(checkDelay time.Duration, ch string, chCtx ChannelContext) bool {
	if !channelHasFlag(chCtx.flags, flagPositioning) {
		return true
	}
	nowUnix := c.node.nowTimeGetter().Unix()

	needCheckPosition := nowUnix-chCtx.positionCheckTime > int64(checkDelay.Seconds())
	if !needCheckPosition {
		return true
	}

	var historyMetaTTL time.Duration
	if chCtx.metaTTLSeconds > 0 {
		historyMetaTTL = time.Duration(chCtx.metaTTLSeconds) * time.Second
	}
	historyMetaTTLInitial := time.Duration(chCtx.metaTTLInitialSeconds) * time.Second

	c.mu.Lock()
	if c.status == statusClosed {
		c.mu.Unlock()
		return true
	}
	chCtx, ok := c.channels[ch]
	if !ok || !channelHasFlag(chCtx.flags, flagSubscribed) {
		c.mu.Unlock()
		return true
	}
	position := chCtx.streamPosition
	checkedSubGen := chCtx.subGen
	c.mu.Unlock()

	isMap := channelHasFlag(chCtx.flags, flagMap)
	validPosition, err := c.node.checkPosition(ch, position, historyMetaTTL, historyMetaTTLInitial, isMap)
	wentBack := errors.Is(err, errStreamWentBack)
	if behind, ok := errors.AsType[errPositionBehind](err); ok {
		// Not a loss yet: the publications may be on their way.
		c.startPositionRecheck(ch, checkedSubGen, position, behind.top, nowUnix)
		return true
	}
	if err != nil && !wentBack {
		// Check later.
		return true
	}
	if validPosition {
		c.mu.Lock()
		// Only stamp the generation we actually validated: a resubscribe in the
		// window installs a new subGen with its own unvalidated position, and
		// marking that as freshly checked would defer its first real check.
		if chContext, ok := c.channels[ch]; ok && chContext.subGen == checkedSubGen {
			chContext.positionCheckTime = nowUnix
			c.channels[ch] = chContext
		}
		c.mu.Unlock()
		return true
	}
	c.mu.Lock()
	chContext, ok := c.channels[ch]
	ended := !ok || chContext.subGen != checkedSubGen
	moved := !ended && chContext.streamPosition != position
	handled := !ended && !moved && !wentBack && c.node.config.GetInsufficientStateMaxDelay != nil
	if handled {
		c.insufficientStateLocked(ch, checkedSubGen, channelHasFlag(chContext.flags, flagServerSide))
	}
	c.mu.Unlock()
	if ended {
		// The subscription ended during the check, the client may have
		// subscribed again: the result says nothing about it.
		return true
	}
	if moved {
		// Publications came during the check (new ones, or repaired by the
		// channel medium): it compared a position the client has left. Check
		// again later, the position check time is not moved.
		return true
	}
	return handled
}

// Profile returns the application context this connection belongs to, as
// resolved at connect time - the value an OnConnecting handler set, or failing
// that the one the client declared in its connect command. Empty means the
// connection is unclassified.
//
// Nothing in this package interprets it. It exists so features layered on top
// can group connections whose traffic looks alike, and so operators can filter
// and measure by it.
func (c *Client) Profile() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.profile
}

// ID returns unique client connection id.
func (c *Client) ID() string {
	return c.uid
}

// sessionID returns unique client session id. Session ID is not shared to other
// connections in any way.
func (c *Client) sessionID() string {
	return c.session
}

// UserID returns user id associated with client connection.
func (c *Client) UserID() string {
	return c.user
}

// connInfo returns connection info without a copy, for a ClientInfo: a
// refresh replaces the slice and never changes its bytes. c.mu must not be held.
func (c *Client) connInfo() []byte {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.info
}

// Info returns connection info.
func (c *Client) Info() []byte {
	c.mu.Lock()
	info := make([]byte, len(c.info))
	copy(info, c.info)
	c.mu.Unlock()
	return info
}

// ConnectedAtMS returns timestamp in milliseconds when client connected.
func (c *Client) ConnectedAtMS() int64 {
	return c.connectedAtMS
}

// LatestPingPongLatency returns latest ping-pong latency duration. It may be not
// available if no ping-pong messages were exchanged yet, or in case of unidirectional
// transport. In that case second return value will be false.
func (c *Client) LatestPingPongLatency() (time.Duration, bool) {
	val := c.pingPongLatency.Load()
	if val < 0 {
		// If ping-pong latency is negative then it means that we have not sent
		// any ping yet, and thus we do not have any latency info. Or in case of
		// unidirectional connection we do not have this info also.
		return 0, false
	}
	return time.Duration(c.pingPongLatency.Load()) * time.Nanosecond, true
}

// Transport returns client connection transport information.
func (c *Client) Transport() TransportInfo {
	return c.transport
}

// Channels returns a slice of channels client connection currently subscribed to.
func (c *Client) Channels() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	channels := make([]string, 0, len(c.channels))
	for ch, ctx := range c.channels {
		if !channelHasFlag(ctx.flags, flagSubscribed) {
			continue
		}
		channels = append(channels, ch)
	}
	return channels
}

// ChannelsWithContext returns a map of channels client connection currently subscribed to
// with a ChannelContext.
func (c *Client) ChannelsWithContext() map[string]ChannelContext {
	c.mu.RLock()
	defer c.mu.RUnlock()
	channels := make(map[string]ChannelContext, len(c.channels))
	for ch, ctx := range c.channels {
		if !channelHasFlag(ctx.flags, flagSubscribed) {
			continue
		}
		channels[ch] = ctx
	}
	return channels
}

// IsSubscribed returns true if client subscribed to a channel.
func (c *Client) IsSubscribed(ch string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	ctx, ok := c.channels[ch]
	return ok && channelHasFlag(ctx.flags, flagSubscribed)
}

// Labels returns custom labels attached to the client connection.
// These labels are set via ConnectReply.Labels. The returned map must not be modified
// by the caller - use it for reading only. Labels are set once during connect and never
// change.
func (c *Client) Labels() map[string]string {
	return c.labels
}

// Send data to client. This sends an asynchronous message – data will be
// just written to connection. on client side this message can be handled
// with Message handler.
func (c *Client) Send(data []byte) error {
	if hasFlag(c.transport.DisabledPushFlags(), PushFlagMessage) {
		return nil
	}
	c.waitConnectReply()
	replyData, err := c.getSendPushReply(data)
	if err != nil {
		return err
	}
	return c.writeEncodedPushData(replyData, "", "", protocol.FrameTypePushMessage, ChannelBatchConfig{})
}

func (c *Client) encodeReply(reply *protocol.Reply) ([]byte, error) {
	protoType := c.transport.Protocol().toProto()
	if c.transport.Unidirectional() {
		encoder := protocol.GetPushEncoder(protoType)
		return encoder.Encode(reply.Push)
	}
	encoder := protocol.GetReplyEncoder(protoType)
	return encoder.Encode(reply)
}

func (c *Client) getSendPushReply(data []byte) ([]byte, error) {
	p := &protocol.Message{
		Data: data,
	}
	return c.encodeReply(&protocol.Reply{
		Push: &protocol.Push{
			Message: p,
		},
	})
}

// Unsubscribe allows unsubscribing client from channel. Called before
// ConnectHandler returned (e.g. Node.Unsubscribe of a subscription made on
// connect, or from inside ConnectHandler), it takes effect right after
// ConnectHandler returns: so UnsubscribeHandler set in ConnectHandler gets the
// call, and not while ConnectHandler runs.
func (c *Client) Unsubscribe(ch string, unsubscribe ...Unsubscribe) {
	if len(unsubscribe) > 1 {
		panic("Client.Unsubscribe called with more than 1 unsubscribe argument")
	}
	unsub := unsubscribeServer
	if len(unsubscribe) > 0 {
		unsub = unsubscribe[0]
	}

	c.mu.Lock()
	switch c.status {
	case statusClosed:
		c.mu.Unlock()
		return
	case statusConnecting:
		t := c.trackingLocked()
		t.unsubscribesAfterConnect = append(t.unsubscribesAfterConnect, pendingUnsubscribe{channel: ch, unsubscribe: unsub})
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()

	err := c.unsubscribeWaiting(ch, unsub, nil, subscribeInProgressTimeout.get(), true, 0)
	if err != nil {
		c.node.logger.log(newErrorLogEntry(err, "error unsubscribe", map[string]any{"channel": ch, "user": c.user, "client": c.uid, "error": err.Error()}))
		go c.Disconnect(DisconnectServerError)
		return
	}
}

func (c *Client) sendUnsubscribe(ch string, unsub Unsubscribe) error {
	if hasFlag(c.transport.DisabledPushFlags(), PushFlagUnsubscribe) {
		return nil
	}
	replyData, err := c.getUnsubscribePushReply(ch, unsub)
	if err != nil {
		return err
	}
	_ = c.writeEncodedPushData(replyData, ch, "", protocol.FrameTypePushUnsubscribe, ChannelBatchConfig{})
	c.node.metrics.incServerUnsubscribe(unsub.Code, ch, c)
	return nil
}

func (c *Client) getUnsubscribePushReply(ch string, unsub Unsubscribe) ([]byte, error) {
	p := &protocol.Unsubscribe{
		Code:   unsub.Code,
		Reason: unsub.Reason,
	}
	return c.encodeReply(&protocol.Reply{
		Push: &protocol.Push{
			Channel:     ch,
			Unsubscribe: p,
		},
	})
}

// Disconnect client connection with specific disconnect code and reason.
// If zero args or nil passed then DisconnectForceNoReconnect is used.
//
// This method internally creates a new goroutine at the moment to do
// closing stuff. An extra goroutine is required to solve disconnect
// and alive callback ordering/sync problems. Will be a noop if client
// already closed. As this method runs a separate goroutine client
// connection will be closed eventually (i.e. not immediately).
func (c *Client) Disconnect(disconnect ...Disconnect) {
	if len(disconnect) > 1 {
		panic("Client.Disconnect called with more than 1 argument")
	}
	go func() {
		if len(disconnect) == 0 {
			_ = c.close(DisconnectForceNoReconnect)
		} else {
			_ = c.close(disconnect[0])
		}
	}()
}

func (c *Client) close(disconnect Disconnect) error {
	c.startWriter(0, 0, 0, 0, false)
	// Signal an in-flight presence tick to stop: that tick may be draining many
	// PresenceManager round trips, and the cleanup below waits for all of them
	// on presenceMu.
	c.closing.Store(true)
	// presenceMu is deliberately NOT taken here - it is taken further down, once
	// the transport is closed. Taking it up front would put an in-flight presence
	// tick's Redis round trip (or, worse, its timeout) in front of the socket
	// teardown, which is what we are trying to keep the teardown clear of.
	//
	// connectMu is held for the status change only: connect() checks the
	// status under it, so no ConnectHandler runs once this close began, and
	// this close waits for one already running. Held on through the writer's
	// flush and the transport's Close, it deadlocked a unidirectional transport
	// that writes only once its connect returned (a handler calling
	// ProtocolConnect and then starting its write loop): a close during the
	// connect waited in the flush for the write loop, while the connect waited
	// in connect() for connectMu.
	//
	// A close that finds the client closed waits for the first close to end
	// (closeDone), outside the mutexes: its caller relies on the teardown being
	// done when it returns - Node.Shutdown closes the brokers after it, and a
	// transport handler ends the connection's context after it.
	c.connectMu.Lock()
	c.mu.Lock()
	if c.status == statusClosed {
		c.mu.Unlock()
		c.connectMu.Unlock()
		if c.closeDone != nil {
			<-c.closeDone
		}
		return nil
	}
	if c.closeDone != nil {
		defer close(c.closeDone)
	}
	prevStatus := c.status
	// Capture c.user under c.mu: connectCmd writes it under c.mu, and close can
	// race connectCmd (e.g. the stale-connection timer firing during a slow
	// connect), so the disconnect logs below must not read it lock-free.
	user := c.user
	authenticated := c.authenticated
	c.status = statusClosed
	c.closeDisconnect = &disconnect
	// Wakes waitConnectReply.
	c.signalLocked()

	c.stopTimer()

	channels := make(map[string]ChannelContext, len(c.channels))
	for channel, channelContext := range c.channels {
		channels[channel] = channelContext
	}
	c.mu.Unlock()
	c.connectMu.Unlock()

	// Tear the transport down FIRST, before the per-channel cleanup below.
	// Presence removal and leave publishing (in the unsubscribe loop) are
	// synchronous PresenceManager/Broker round trips; under load they can be
	// slow, and if the socket were closed only after them the connection would
	// linger on the server while a reconnecting client that already gave up
	// opens a new one - producing several concurrent connections per client
	// (centrifuge-js #371). None of the cleanup below writes to the transport,
	// so closing it here is safe and keeps teardown off the Redis-bound path.
	if authenticated {
		c.node.removeClient(c)
	}

	// close writer and send messages remaining in writer queue if any, the
	// disconnect push last: the client is still in the hub, publications may
	// still come.
	flushRemaining := disconnect.Code != DisconnectConnectionClosed.Code && disconnect.Code != DisconnectSlow.Code
	if c.perChannelWriter != nil {
		c.perChannelWriter.Close(flushRemaining)
	}
	var disconnectPush *queue.Item
	if disconnect.Code != DisconnectConnectionClosed.Code && !hasFlag(c.transport.DisabledPushFlags(), PushFlagDisconnect) {
		if replyData, err := c.getDisconnectPushReply(disconnect); err == nil {
			disconnectPush = &queue.Item{Data: replyData, FrameType: protocol.FrameTypePushDisconnect}
		}
	}
	_ = c.messageWriter.closeWithLast(disconnectPush, flushRemaining)

	// After the writer has closed and flushed, so this cannot overlap an Encode,
	// and before the transport goes away, so an implementation still has
	// everything it needs to account for what this connection did.
	if ca, ok := c.transport.(DictionaryAwareTransport); ok {
		ca.CloseDictionaryCompression()
	}

	_ = c.transport.Close(disconnect)

	// Transport is closed; do the (potentially slow) channel cleanup now, off the
	// connection's critical path. Only now do we block on presenceMu: the cleanup
	// removes presence entries, so it must not overlap an in-flight tick that is
	// still adding them. c.closing is already set, so that tick stops at its next
	// per-channel check instead of draining every round trip.
	c.presenceMu.Lock()
	defer c.presenceMu.Unlock()

	// Subscribes in progress (regular, shared poll and map) are waited for, so
	// that their attempts end before DisconnectHandler: each one for up to
	// subscribeInProgressTimeout, all of them within closeSubscribesTimeout.
	subscribesDeadline := time.Now().Add(closeSubscribesTimeout.get())
	subscribeWait := func() time.Duration {
		return min(subscribeInProgressTimeout.get(), time.Until(subscribesDeadline))
	}

	// Unsubscribe from all channels (handles both normal and map subscriptions).
	for channel := range channels {
		err := c.unsubscribeWaiting(channel, unsubscribeDisconnect, &disconnect, subscribeWait(), false, 0)
		if err != nil {
			c.node.logger.log(newErrorLogEntry(err, "error unsubscribing client from channel", map[string]any{"channel": channel, "user": user, "client": c.uid, "error": err.Error()}))
		}
	}

	// Wait for map subscribes in SubscribeHandler, like the unsubscribes above
	// wait for regular subscribes in progress: the callback then ends the
	// attempt on the closed client before DisconnectHandler.
	c.waitAllMapSubscribesPending(subscribeWait())

	// Clean up any in-progress map subscriptions that aren't in channels yet.
	c.cleanupMapSubscribingAll(&disconnect)

	// UnsubscribeHandler calls for the attempts ended above (made asynchronously)
	// and for channels a concurrent unsubscribe removed before the loop above come
	// before DisconnectHandler. Only for those: a SubscribeCallback invoked after
	// this point still ends its attempt, after DisconnectHandler.
	c.waitPendingUnsubscribes(pendingUnsubscribesDisconnectTimeout.get())

	if disconnect.Code != DisconnectConnectionClosed.Code {
		c.node.logger.log(newLogEntry(LogLevelDebug, "closing client connection", map[string]any{"client": c.uid, "user": user, "reason": disconnect.Reason}))
	}
	if disconnect.Code != DisconnectConnectionClosed.Code {
		c.node.metrics.incServerDisconnect(disconnect.Code, c)
	}
	if c.eventHub.disconnectHandler != nil && prevStatus == statusConnected {
		c.eventHub.disconnectHandler(DisconnectEvent{
			Disconnect: disconnect,
		})
	}
	return nil
}

func (c *Client) traceInCmd(cmd *protocol.Command) {
	c.mu.RLock()
	user := c.user
	c.mu.RUnlock()
	jsonBytes := cmd.AppendJSON(nil)
	c.node.logger.log(newLogEntry(LogLevelTrace, "<-in--", map[string]any{"client": c.ID(), "user": user, "command": string(jsonBytes)}))
}

func (c *Client) traceOutReply(rep *protocol.Reply) {
	c.mu.RLock()
	user := c.user
	c.mu.RUnlock()
	jsonBytes := rep.AppendJSON(nil)
	c.node.logger.log(newLogEntry(LogLevelTrace, "-out->", map[string]any{"client": c.ID(), "user": user, "reply": string(jsonBytes)}))
}

func (c *Client) traceOutPush(push *protocol.Push) {
	c.mu.RLock()
	user := c.user
	c.mu.RUnlock()
	jsonBytes := push.AppendJSON(nil)
	c.node.logger.log(newLogEntry(LogLevelTrace, "-out->", map[string]any{"client": c.ID(), "user": user, "push": string(jsonBytes)}))
}

// Lock must be held outside.
func (c *Client) clientInfo(ch string) *ClientInfo {
	var channelInfo protocol.Raw
	channelContext, ok := c.channels[ch]
	if ok && channelHasFlag(channelContext.flags, flagSubscribed) {
		channelInfo = channelContext.info
	}
	return &ClientInfo{
		ClientID: c.uid,
		UserID:   c.user,
		ConnInfo: c.info,
		ChanInfo: channelInfo,
	}
}

const redacted = "<REDACTED>"

func redactCommand(cmd *protocol.Command) *protocol.Command {
	if cmd.Connect != nil && cmd.Connect.Token != "" {
		cmd.Connect.Token = redacted
	}
	if cmd.Connect != nil && len(cmd.Connect.Headers) > 0 {
		for k := range cmd.Connect.Headers {
			cmd.Connect.Headers[k] = redacted
		}
	}
	if cmd.Subscribe != nil && cmd.Subscribe.Token != "" {
		cmd.Subscribe.Token = redacted
	}
	if cmd.Refresh != nil && cmd.Refresh.Token != "" {
		cmd.Refresh.Token = redacted
	}
	if cmd.SubRefresh != nil && cmd.SubRefresh.Token != "" {
		cmd.SubRefresh.Token = redacted
	}

	return cmd
}

// HandleCommand processes a single protocol.Command. Supposed to be called only
// from a transport connection reader.
func (c *Client) HandleCommand(cmd *protocol.Command, cmdProtocolSize int) bool {
	c.mu.Lock()
	if c.status == statusClosed {
		c.mu.Unlock()
		return false
	}
	unusable := c.unusable
	c.mu.Unlock()

	if unusable {
		go func() { _ = c.close(DisconnectBadRequest) }()
		return false
	}

	if c.node.logEnabled(LogLevelTrace) {
		c.traceInCmd(cmd)
	}

	select {
	case <-c.ctx.Done():
		return false
	default:
	}

	disconnect, proceed := c.dispatchCommand(cmd, cmdProtocolSize)

	select {
	case <-c.ctx.Done():
		return false
	default:
	}
	if disconnect != nil {
		if disconnect.Code != DisconnectConnectionClosed.Code {
			c.node.logger.log(newLogEntry(LogLevelInfo, "disconnect after handling command", map[string]any{"command": fmt.Sprintf("%v", redactCommand(cmd)), "client": c.ID(), "user": c.UserID(), "reason": disconnect.Reason}))
		}
		go func() { _ = c.close(*disconnect) }()
		return false
	}
	return proceed
}

// isPong is a helper method to check whether the command from the client
// is a pong to server ping. It's actually an empty command.
func isPong(cmd *protocol.Command) bool {
	return cmd.Id == 0 && cmd.Send == nil
}

func (c *Client) handleCommandFinished(cmd *protocol.Command, frameType protocol.FrameType, err error, reply *protocol.Reply, started time.Time, ch string) {
	defer func() {
		c.node.metrics.observeCommandDuration(frameType, time.Since(started), ch, c)
	}()
	if c.node.clientEvents.commandProcessedHandler != nil {
		event := newCommandProcessedEvent(cmd, err, reply, started)
		c.issueCommandProcessedEvent(event)
	}
}

func (c *Client) handleCommandDispatchError(ch string, cmd *protocol.Command, frameType protocol.FrameType, err error, started time.Time) (*Disconnect, bool) {
	defer func() {
		c.node.metrics.observeCommandDuration(frameType, time.Since(started), ch, c)
	}()
	disconnect, ok := disconnectFromError(err)
	if ok {
		if c.node.clientEvents.commandProcessedHandler != nil {
			event := newCommandProcessedEvent(cmd, err, nil, started)
			c.issueCommandProcessedEvent(event)
		}
		return disconnect, false
	}
	if cmd.Connect != nil {
		c.mu.Lock()
		c.unusable = true
		c.mu.Unlock()
	}
	errorReply := &protocol.Reply{Error: toClientErr(err).toProto()}
	c.writeError(ch, frameType, cmd, errorReply, nil)
	if c.node.clientEvents.commandProcessedHandler != nil {
		event := newCommandProcessedEvent(cmd, err, errorReply, started)
		c.issueCommandProcessedEvent(event)
	}
	return nil, cmd.Connect == nil
}

func (c *Client) dispatchCommand(cmd *protocol.Command, cmdSize int) (*Disconnect, bool) {
	c.mu.Lock()
	if c.status == statusClosed {
		c.mu.Unlock()
		return nil, false
	}
	c.mu.Unlock()
	isConnect := cmd.Connect != nil
	if !c.authenticated && !isConnect {
		if c.node.logEnabled(LogLevelDebug) {
			c.node.logger.log(newLogEntry(LogLevelDebug, "unexpected frame before connect", map[string]any{"client": c.ID()}))
		}
		return &DisconnectBadRequest, false
	}

	var metricChannel string
	var frameType protocol.FrameType
	defer func() {
		c.node.metrics.incTransportMessagesReceived(c.transport.Name(), frameType, metricChannel, cmdSize, c)
	}()

	if isPong(cmd) {
		frameType = protocol.FrameTypeClientPong
		c.mu.Lock()
		if c.status == statusClosed {
			c.mu.Unlock()
			return nil, false
		}
		if c.lastPing <= 0 {
			// No ping was issued, unnecessary pong.
			c.mu.Unlock()
			if c.node.logEnabled(LogLevelDebug) {
				c.node.logger.log(newLogEntry(LogLevelDebug, "disconnect client due to unnecessary pong", map[string]any{"client": c.ID(), "user": c.UserID()}))
			}
			return &DisconnectBadRequest, false
		}
		// upon receiving pong we change a sign of lastPing value. This way we can handle
		// unnecessary pongs sent by the client and still use lastPing value in Client.checkPong.
		c.lastPing = -c.lastPing
		c.lastSeen = time.Now().UnixNano()
		c.mu.Unlock()
		return nil, true
	}

	if cmd.Id == 0 && cmd.Send == nil {
		// Now as pong processed make sure that command has id > 0 (except Send).
		return &DisconnectBadRequest, false
	}

	started := time.Now()

	if cmd.Connect != nil {
		frameType = protocol.FrameTypeConnect
	} else if cmd.Subscribe != nil {
		metricChannel = cmd.Subscribe.Channel
		frameType = protocol.FrameTypeSubscribe
	} else if cmd.Unsubscribe != nil {
		metricChannel = cmd.Unsubscribe.Channel
		frameType = protocol.FrameTypeUnsubscribe
	} else if cmd.Publish != nil {
		metricChannel = cmd.Publish.Channel
		frameType = protocol.FrameTypePublish
	} else if cmd.Presence != nil {
		metricChannel = cmd.Presence.Channel
		frameType = protocol.FrameTypePresence
	} else if cmd.PresenceStats != nil {
		metricChannel = cmd.PresenceStats.Channel
		frameType = protocol.FrameTypePresenceStats
	} else if cmd.History != nil {
		metricChannel = cmd.History.Channel
		frameType = protocol.FrameTypeHistory
	} else if cmd.Rpc != nil {
		frameType = protocol.FrameTypeRPC
	} else if cmd.Send != nil {
		frameType = protocol.FrameTypeSend
	} else if cmd.Refresh != nil {
		frameType = protocol.FrameTypeRefresh
	} else if cmd.SubRefresh != nil {
		metricChannel = cmd.SubRefresh.Channel
		frameType = protocol.FrameTypeSubRefresh
	} else {
		return &DisconnectBadRequest, false
	}

	var handleErr error

	handleErr = c.issueCommandReadEvent(cmd, cmdSize)
	if handleErr != nil {
		return c.handleCommandDispatchError(metricChannel, cmd, frameType, handleErr, started)
	}

	if cmd.Connect != nil {
		handleErr = c.handleConnect(cmd.Connect, cmd, started, nil)
	} else if cmd.Ping != nil {
		handleErr = c.handlePing(cmd, started, nil)
	} else if cmd.Subscribe != nil {
		handleErr = c.handleSubscribe(cmd.Subscribe, cmd, started, nil)
	} else if cmd.Unsubscribe != nil {
		handleErr = c.handleUnsubscribe(cmd.Unsubscribe, cmd, started, nil)
	} else if cmd.Publish != nil {
		if cmd.Publish.Type == 1 {
			if cmd.Publish.Removed {
				handleErr = c.handleMapRemove(cmd.Publish, cmd, started, nil)
			} else {
				handleErr = c.handleMapPublish(cmd.Publish, cmd, started, nil)
			}
		} else {
			handleErr = c.handlePublish(cmd.Publish, cmd, started, nil)
		}
	} else if cmd.Presence != nil {
		handleErr = c.handlePresence(cmd.Presence, cmd, started, nil)
	} else if cmd.PresenceStats != nil {
		handleErr = c.handlePresenceStats(cmd.PresenceStats, cmd, started, nil)
	} else if cmd.History != nil {
		handleErr = c.handleHistory(cmd.History, cmd, started, nil)
	} else if cmd.Rpc != nil {
		handleErr = c.handleRPC(cmd.Rpc, cmd, started, nil)
	} else if cmd.Send != nil {
		handleErr = c.handleSend(cmd.Send, cmd, started)
	} else if cmd.Refresh != nil {
		handleErr = c.handleRefresh(cmd.Refresh, cmd, started, nil)
	} else if cmd.SubRefresh != nil {
		handleErr = c.handleSubRefresh(cmd.SubRefresh, cmd, started, nil)
	} else {
		return &DisconnectBadRequest, false
	}
	if handleErr != nil {
		return c.handleCommandDispatchError(metricChannel, cmd, frameType, handleErr, started)
	}
	return nil, true
}

func (c *Client) writeEncodedCommandReply(ch string, frameType protocol.FrameType, cmd *protocol.Command, rep *protocol.Reply, rw *replyWriter) {
	rep.Id = cmd.Id
	if rep.Error != nil {
		if c.node.logEnabled(LogLevelInfo) {
			c.node.logger.log(newLogEntry(LogLevelInfo, "client command error", map[string]any{"reply": fmt.Sprintf("%v", rep), "command": fmt.Sprintf("%v", redactCommand(cmd)), "client": c.ID(), "user": c.UserID(), "error": rep.Error.Message, "code": rep.Error.Code}))
		}
		c.node.metrics.incReplyError(frameType, rep.Error.Code, ch, c)
	}

	protoType := c.transport.Protocol().toProto()
	replyEncoder := protocol.GetReplyEncoder(protoType)

	replyData, err := replyEncoder.Encode(rep)
	if err != nil {
		c.node.logger.log(newErrorLogEntry(err, "error encoding reply", map[string]any{"reply": fmt.Sprintf("%v", rep), "client": c.ID(), "user": c.UserID(), "error": err.Error()}))
		go func() { _ = c.close(DisconnectInappropriateProtocol) }()
		return
	}

	// Note: avoid adding *Reply to item since it's pooled.
	item := queue.Item{
		Data:      replyData,
		FrameType: frameType,
	}
	if ch != "" && c.node.config.Metrics.GetChannelNamespaceLabel != nil {
		item.Channel = ch
	}

	if c.replyWithoutQueue {
		err = c.messageWriter.config.WriteFn(item)
		if err != nil {
			go func() { _ = c.close(DisconnectWriteError) }()
		}
	} else {
		disconnect := c.messageWriter.enqueue(item)
		if disconnect != nil {
			go func() { _ = c.close(*disconnect) }()
		}
	}
	if rw != nil {
		rw.write(rep)
	}
	if c.node.logEnabled(LogLevelTrace) {
		c.traceOutReply(rep)
	}
}

func (c *Client) checkExpired() {
	c.mu.RLock()
	closed := c.status == statusClosed
	clientSideRefresh := c.clientSideRefresh
	exp := c.exp
	c.mu.RUnlock()
	if closed || exp == 0 {
		return
	}
	now := time.Now().Unix()
	ttl := exp - now

	if !clientSideRefresh && c.eventHub.refreshHandler != nil {
		if ttl > 0 {
			c.mu.Lock()
			if c.status != statusClosed {
				c.addExpireUpdate(time.Duration(ttl)*time.Second, true)
			}
			c.mu.Unlock()
		}
	}

	if ttl > 0 {
		// Connection was successfully refreshed.
		return
	}

	_ = c.close(DisconnectExpired)
}

// A protection against too long connection and subscription TTL which is likely
// a bug and may result into overflow of time.Duration type usage (~292 years max in Go).
// It's possible to go without expiration at all rather than having longer TTL.
const maxTTLSeconds = 365 * 24 * 3600

func (c *Client) expire() {
	c.mu.RLock()
	closed := c.status == statusClosed
	clientSideRefresh := c.clientSideRefresh
	exp := c.exp
	c.mu.RUnlock()
	if closed || exp == 0 {
		return
	}
	if !clientSideRefresh && c.eventHub.refreshHandler != nil {
		cb := func(reply RefreshReply, err error) {
			if err != nil {
				disconnect, ok := disconnectFromError(err)
				if ok {
					_ = c.close(*disconnect)
					return
				}
				c.node.logger.log(newErrorLogEntry(err, "unexpected error from refresh handler", map[string]any{"user": c.user, "client": c.uid, "error": err.Error()}))
				_ = c.close(DisconnectServerError)
				return
			}
			if reply.Expired {
				_ = c.close(DisconnectExpired)
				return
			}
			nowUnix := time.Now().Unix()
			expireAt := min(reply.ExpireAt, nowUnix+maxTTLSeconds)
			if expireAt > 0 {
				c.mu.Lock()
				c.exp = expireAt
				if reply.Info != nil {
					c.info = reply.Info
				}
				c.mu.Unlock()
			}
			c.checkExpired()
		}
		c.eventHub.refreshHandler(RefreshEvent{}, cb)
	} else {
		c.checkExpired()
	}
}

func (c *Client) handleConnect(req *protocol.ConnectRequest, cmd *protocol.Command, started time.Time, rw *replyWriter) error {
	err := c.connectCmd(req, cmd, started, rw)
	if err != nil {
		return err
	}
	c.triggerConnect()
	c.scheduleOnConnectTimers()
	return nil
}

// waitConnectReply waits until the connect reply is written, or connectCmd
// failed. The client is in the hub from before its connect reply is written, so
// Send, Refresh and Subscribe of another goroutine (Node.Refresh,
// Node.Subscribe) can come before it, but nothing may go to the client before
// its connect reply. It also returns once the client is closed.
func (c *Client) waitConnectReply() {
	if c.connectDone.Load() {
		return
	}
	c.mu.RLock()
	done := !c.authenticated || c.connectDone.Load() || c.status == statusClosed
	c.mu.RUnlock()
	if done {
		return
	}
	c.waitUntil(func() bool {
		return c.connectDone.Load() || c.status == statusClosed
	}, math.MaxInt64)
}

// finishConnectLocked releases waitConnectReply. Must be called with c.mu held.
func (c *Client) finishConnectLocked() {
	c.connectDone.Store(true)
	c.signalLocked()
}

func (c *Client) finishConnect() {
	c.mu.Lock()
	c.finishConnectLocked()
	c.mu.Unlock()
}

func (c *Client) triggerConnect() {
	pending := c.connect()
	// After ConnectHandler, outside connectMu: see Unsubscribe.
	for _, p := range pending {
		c.Unsubscribe(p.channel, p.unsubscribe)
	}
}

// connect calls ConnectHandler and marks the client connected. It returns the
// unsubscribes called meanwhile.
func (c *Client) connect() []pendingUnsubscribe {
	c.connectMu.Lock()
	defer c.connectMu.Unlock()
	// c.status is guarded by c.mu, not connectMu — other code (e.g. Unsubscribe
	// reached from a server-side Node.Unsubscribe/Disconnect) reads it under c.mu
	// while the connecting client is already registered in the hub. Take c.mu for
	// the status access; connectMu (held here and by close) serializes
	// triggerConnect with close, and the connectMu -> c.mu order matches close().
	c.mu.RLock()
	connecting := c.status == statusConnecting
	c.mu.RUnlock()
	if !connecting {
		return nil
	}
	if c.node.clientEvents.connectHandler != nil {
		c.node.clientEvents.connectHandler(c)
	}
	c.mu.Lock()
	c.status = statusConnected
	var pending []pendingUnsubscribe
	if c.tracking != nil {
		pending = c.tracking.unsubscribesAfterConnect
		c.tracking.unsubscribesAfterConnect = nil
	}
	c.mu.Unlock()
	return pending
}

func (c *Client) scheduleOnConnectTimers() {
	// Make presence and refresh handlers always run after client connect event.
	c.mu.Lock()
	c.addPresenceUpdate(true, false)
	if c.exp > 0 {
		expireAfter := time.Duration(c.exp-time.Now().Unix()) * time.Second
		if c.clientSideRefresh {
			conf := c.node.config
			expireAfter += conf.ClientExpiredCloseDelay
		}
		c.addExpireUpdate(expireAfter, false)
	}
	if c.pingInterval > 0 {
		c.addPingUpdate(true, false)
	}
	// Only schedule next timer once here after setting required points in time for ops.
	c.scheduleNextTimer()
	c.mu.Unlock()
}

func (c *Client) Refresh(opts ...RefreshOption) error {
	refreshOptions := &RefreshOptions{}
	for _, opt := range opts {
		opt(refreshOptions)
	}
	if refreshOptions.Expired {
		go func() { _ = c.close(DisconnectExpired) }()
		return nil
	}
	// After connectCmd, which also sets the expiration.
	c.waitConnectReply()

	nowUnix := time.Now().Unix()
	expireAt := min(refreshOptions.ExpireAt, nowUnix+maxTTLSeconds)
	info := refreshOptions.Info

	res := &protocol.Refresh{
		Expires: expireAt > 0,
	}

	ttl := expireAt - nowUnix

	if ttl > 0 {
		res.Ttl = uint32(ttl)
	}

	if expireAt > 0 {
		// connection check enabled
		if ttl > 0 {
			// connection refreshed, update client timestamp and set new expiration timeout
			c.mu.Lock()
			c.exp = expireAt
			if len(info) > 0 {
				c.info = info
			}
			duration := time.Duration(ttl)*time.Second + c.node.config.ClientExpiredCloseDelay
			c.addExpireUpdate(duration, true)
			c.mu.Unlock()
		} else {
			go func() { _ = c.close(DisconnectExpired) }()
			return nil
		}
	} else {
		c.mu.Lock()
		c.exp = 0
		c.mu.Unlock()
	}

	replyData, err := c.getRefreshPushReply(res)
	if err != nil {
		return err
	}
	return c.writeEncodedPushData(replyData, "", "", protocol.FrameTypePushRefresh, ChannelBatchConfig{})
}

func (c *Client) getRefreshPushReply(res *protocol.Refresh) ([]byte, error) {
	return c.encodeReply(&protocol.Reply{
		Push: &protocol.Push{
			Refresh: res,
		},
	})
}

func (c *Client) releaseRefreshCommandReply(reply *protocol.Reply) {
	protocol.ReplyPool.ReleaseRefreshReply(reply)
}

func (c *Client) getRefreshCommandReply(res *protocol.RefreshResult) (*protocol.Reply, error) {
	return protocol.ReplyPool.AcquireRefreshReply(res), nil
}

func (c *Client) handleRefresh(req *protocol.RefreshRequest, cmd *protocol.Command, started time.Time, rw *replyWriter) error {
	if c.eventHub.refreshHandler == nil {
		return ErrorNotAvailable
	}

	if req.Token == "" {
		return c.logDisconnectBadRequest("client token required to refresh")
	}

	c.mu.RLock()
	clientSideRefresh := c.clientSideRefresh
	c.mu.RUnlock()

	if !clientSideRefresh {
		// Client not supposed to send refresh command in case of server-side refresh mechanism.
		return c.logDisconnectBadRequest("server-side refresh expected")
	}

	event := RefreshEvent{
		ClientSideRefresh: true,
		Token:             req.Token,
	}

	cb := func(reply RefreshReply, err error) {
		if err != nil {
			c.writeDisconnectOrErrorFlush("", protocol.FrameTypeRefresh, cmd, err, started, rw)
			return
		}

		if reply.Expired {
			c.writeDisconnectOrErrorFlush("", protocol.FrameTypeRefresh, cmd, DisconnectExpired, started, rw)
			return
		}

		nowUnix := time.Now().Unix()
		expireAt := min(reply.ExpireAt, nowUnix+maxTTLSeconds)
		info := reply.Info

		res := &protocol.RefreshResult{
			Expires: expireAt > 0,
		}

		ttl := expireAt - nowUnix

		if ttl > 0 {
			res.Ttl = uint32(ttl)
		}

		if expireAt > 0 {
			// connection check enabled
			if ttl > 0 {
				// connection refreshed, update client timestamp and set new expiration timeout
				c.mu.Lock()
				c.exp = expireAt
				if len(info) > 0 {
					c.info = info
				}
				duration := time.Duration(ttl)*time.Second + c.node.config.ClientExpiredCloseDelay
				c.addExpireUpdate(duration, true)
				c.mu.Unlock()
			} else {
				c.writeDisconnectOrErrorFlush("", protocol.FrameTypeRefresh, cmd, ErrorExpired, started, rw)
				return
			}
		}

		protoReply, err := c.getRefreshCommandReply(res)
		if err != nil {
			c.logWriteInternalErrorFlush("", protocol.FrameTypeRefresh, cmd, err, "error encoding refresh", started, rw)
			return
		}
		c.writeEncodedCommandReply("", protocol.FrameTypeRefresh, cmd, protoReply, rw)
		c.handleCommandFinished(cmd, protocol.FrameTypeRefresh, nil, protoReply, started, "")
		c.releaseRefreshCommandReply(protoReply)
	}

	c.eventHub.refreshHandler(event, cb)
	return nil
}

// onSubscribeErrorGen undoes a failed subscribe attempt's channel reservation
// and hub entry, restricted to the generation that attempt reserved.
//
// The generation is required rather than optional: a subscribe whose callback is
// asynchronous (proxy auth) can outlive its own reservation — the unsubscribe
// wait-gate timeout drops it and a fresh subscribe may re-reserve the channel —
// so undoing by channel name alone would delete that fresh reservation and close
// a subscribingCh its waiters still need. Encoding "match any" as generation 0
// was tried and removed: it silently turned a caller's zero-valued generation
// into an unconditional delete.
//
// The hub entry is removed generation-matched either way, so it is cleaned up
// even when the reservation is already gone (the subscribe may have registered
// in the hub before stalling).
//
// If the removed reservation belongs to an attempt SubscribeHandler allowed, the
// attempt is ended (endSubscribeAttempt) before its waiters are released.
func (c *Client) onSubscribeErrorGen(channel string, expectGen uint64) {
	if expectGen == anySubGen {
		// Programming error: 0 means "any generation" to the hub, so passing it
		// here would unconditionally remove whatever subscription is registered —
		// the exact clobber this function exists to prevent. Every subscribe path
		// mints a non-zero generation before it can fail, so this is unreachable;
		// refuse rather than corrupt state if a future caller gets it wrong.
		c.node.logger.log(newLogEntry(LogLevelError, "subscribe rollback with zero generation", map[string]any{
			"channel": channel, "user": c.user, "client": c.uid}))
		return
	}
	c.mu.Lock()
	chCtx, ok := c.channels[channel]
	owns := ok && chCtx.subGen == expectGen
	var subscribingCh chan struct{}
	if owns {
		subscribingCh = chCtx.subscribingCh
		delete(c.channels, channel)
		if chCtx.subscribeAllowed {
			c.addAttemptEndLocked(channel)
		}
	}
	c.mu.Unlock()
	_ = c.node.removeSubscription(channel, c, expectGen)
	if owns && chCtx.subscribeAllowed {
		c.endSubscribeAttempt(channel, nil, nil)
	}
	if subscribingCh != nil {
		close(subscribingCh)
	}
}

// channelCounts is a multiset of channel names. A slice rather than a map: it
// holds a few entries for a short time, and keeping its small backing array
// when it empties saves allocating on every use.
type channelCounts []string

// maxRetainedChannelCounts is the capacity an emptied channelCounts keeps.
const maxRetainedChannelCounts = 4

func (m *channelCounts) add(channel string) {
	*m = append(*m, channel)
}

// remove removes one occurrence of the channel.
func (m *channelCounts) remove(channel string) {
	s := *m
	for i := range s {
		if s[i] != channel {
			continue
		}
		last := len(s) - 1
		s[i] = s[last]
		s[last] = ""
		s = s[:last]
		if len(s) == 0 && cap(s) > maxRetainedChannelCounts {
			s = nil
		}
		*m = s
		return
	}
}

func (m channelCounts) has(channel string) bool {
	return slices.Contains(m, channel)
}

// subscribeTracking holds subscribe state which most connections never need
// (see Client.tracking). Guarded by c.mu.
type subscribeTracking struct {
	// mapSubscribePending holds channels whose map subscribe is in
	// SubscribeHandler (until the allowed attempt reserved the channel in
	// mapSubscribing or ended). Such a subscribe holds no other reservation, so
	// this keeps one subscribe attempt per channel: a second one would call
	// SubscribeHandler again for the same channel, and the application could not
	// tell their UnsubscribeHandler calls apart.
	mapSubscribePending channelCounts
	// mapSubscribeSwept holds channels whose catch-up sweepExpiredMapSubscribing
	// dropped (UnixNano of the sweep), see sweptMapContinuation.
	mapSubscribeSwept map[string]int64
	// attemptEnds counts UnsubscribeHandler calls still to come for ended
	// attempts (see addAttemptEndLocked), in total and per channel.
	attemptEnds        int
	channelAttemptEnds channelCounts
	// attemptEndsTimedOut is set when a subscribe gave up waiting for them, until
	// they are all made: stuck UnsubscribeHandler calls hold up one subscribe,
	// not each of the client's subscribes in turn.
	attemptEndsTimedOut bool
	// channelLeaves counts per channel the presence removals and leaves of
	// removed subscriptions still to be done, see addPendingLeaveLocked.
	channelLeaves channelCounts
	// tickLeaves holds the presence removals and leaves handed over to the
	// presence tick, see handOverLeaveToTickLocked. Each is in channelLeaves too.
	tickLeaves []tickLeave
	// unsubscribesAfterConnect holds Client.Unsubscribe calls made before
	// ConnectHandler returned, see Unsubscribe.
	unsubscribesAfterConnect []pendingUnsubscribe
	// changed is closed (and reset) by signalLocked, for waitUntil.
	changed chan struct{}
}

type pendingUnsubscribe struct {
	channel     string
	unsubscribe Unsubscribe
}

// trackingLocked returns c.tracking, allocating it. Must be called with c.mu held.
func (c *Client) trackingLocked() *subscribeTracking {
	if c.tracking == nil {
		c.tracking = &subscribeTracking{}
	}
	return c.tracking
}

// signalLocked wakes waitUntil callers. Must be called with c.mu held.
func (c *Client) signalLocked() {
	if c.tracking != nil && c.tracking.changed != nil {
		close(c.tracking.changed)
		c.tracking.changed = nil
	}
}

// waitUntil waits until done() (evaluated with c.mu held) returns true,
// evaluating it again after each signalLocked. Returns false after timeout.
func (c *Client) waitUntil(done func() bool, timeout time.Duration) bool {
	var tm *time.Timer
	defer func() {
		if tm != nil {
			timers.ReleaseTimer(tm)
		}
	}()
	for {
		c.mu.Lock()
		if done() {
			c.mu.Unlock()
			return true
		}
		t := c.trackingLocked()
		if t.changed == nil {
			t.changed = make(chan struct{})
		}
		changed := t.changed
		c.mu.Unlock()
		if tm == nil {
			tm = timers.AcquireTimer(timeout)
		}
		select {
		case <-changed:
		case <-tm.C:
			return false
		}
	}
}

// addPendingUnsubscribeLocked registers an UnsubscribeHandler call to come, in
// the c.mu critical section which removed the channel subscription or subscribe
// attempt it is for (identity-matched, so once per subscription or attempt).
// finishPendingUnsubscribe unregisters it once the call is done. close() waits
// for them before DisconnectHandler. Must be called with c.mu held.
func (c *Client) addPendingUnsubscribeLocked() {
	c.pendingUnsubscribes++
}

func (c *Client) finishPendingUnsubscribeLocked() {
	c.pendingUnsubscribes--
	if c.pendingUnsubscribes == 0 {
		c.signalLocked()
	}
}

func (c *Client) finishPendingUnsubscribe() {
	c.mu.Lock()
	c.finishPendingUnsubscribeLocked()
	c.mu.Unlock()
}

// addAttemptEndLocked is addPendingUnsubscribeLocked for an attempt which ended
// without becoming a subscription (endSubscribeAttempt must follow). Such calls
// are also tracked per channel: a subscribe request to the channel waits for
// them before calling SubscribeHandler (mustWaitAttemptEndsLocked).
func (c *Client) addAttemptEndLocked(channel string) {
	c.addPendingUnsubscribeLocked()
	t := c.trackingLocked()
	t.attemptEnds++
	t.channelAttemptEnds.add(channel)
}

func (c *Client) finishAttemptEnd(channel string) {
	c.mu.Lock()
	t := c.tracking
	t.attemptEnds--
	t.channelAttemptEnds.remove(channel)
	if t.attemptEnds == 0 {
		t.attemptEndsTimedOut = false
	}
	c.signalLocked()
	c.finishPendingUnsubscribeLocked()
	c.mu.Unlock()
}

// Bounds of the waits for UnsubscribeHandler calls in progress. Before
// SubscribeHandler (waitAttemptEnds) it blocks the processing of the client's
// commands. Before DisconnectHandler (waitPendingUnsubscribes) it waits for
// calls already running, as close() does for its own: it can be generous.
var (
	pendingUnsubscribesSubscribeTimeout  = newWaitTimeout(5 * time.Second)
	untrackTrackTimeout                  = newWaitTimeout(5 * time.Second)
	pendingUnsubscribesDisconnectTimeout = newWaitTimeout(30 * time.Second)
)

// waitTimeout is a bound of a wait which tests shorten while clients of other
// tests may still be running, hence atomic.
type waitTimeout struct{ d atomic.Int64 }

func newWaitTimeout(d time.Duration) *waitTimeout {
	t := &waitTimeout{}
	t.set(d)
	return t
}

func (t *waitTimeout) get() time.Duration  { return time.Duration(t.d.Load()) }
func (t *waitTimeout) set(d time.Duration) { t.d.Store(int64(d)) }

// maxPendingAttemptEnds is the number of UnsubscribeHandler calls for ended
// attempts a client may have in progress before its next subscribe request waits
// for them: a client can't pile them up, while a normal client only waits for
// the calls of the channel it subscribes to.
const maxPendingAttemptEnds = 16

// waitPendingUnsubscribes waits until the UnsubscribeHandler calls registered
// with addPendingUnsubscribeLocked were made. Called by close() before
// DisconnectHandler. Not for use where an UnsubscribeHandler may call it.
func (c *Client) waitPendingUnsubscribes(timeout time.Duration) {
	if c.waitUntil(func() bool { return c.pendingUnsubscribes == 0 }, timeout) {
		return
	}
	c.node.logger.log(newLogEntry(LogLevelWarn, "unsubscribe handler not finished within timeout, calling disconnect handler", map[string]any{"client": c.uid, "user": c.user, "timeout": timeout.String()}))
}

// mustWaitAttemptEndsLocked tells a subscribe request, in the c.mu critical
// section where it would reserve its channel, to wait (waitAttemptEnds) and try
// again, until the deadline (set on the first wait), when UnsubscribeHandler
// calls for ended attempts on the channel are still to come (an application may
// keep its per-subscription state by channel name, so they must come before
// SubscribeHandler of the new attempt), or too many of them on the client. It
// must not reserve before waiting: an UnsubscribeHandler may unsubscribe the
// client from the channel, waiting for a subscribe in progress there. A nil
// deadline means don't wait. Must be called with c.mu held.
func (c *Client) mustWaitAttemptEndsLocked(channel string, deadline *time.Time) bool {
	t := c.tracking
	if t == nil || deadline == nil {
		return false
	}
	if !t.channelLeaves.has(channel) && (t.attemptEnds == 0 || t.attemptEndsTimedOut ||
		(!t.channelAttemptEnds.has(channel) && t.attemptEnds < maxPendingAttemptEnds)) {
		return false
	}
	now := time.Now()
	if deadline.IsZero() {
		*deadline = now.Add(pendingUnsubscribesSubscribeTimeout.get())
	}
	return now.Before(*deadline)
}

// waitAttemptEnds waits until mustWaitAttemptEndsLocked no longer holds for the
// channel, or the deadline.
func (c *Client) waitAttemptEnds(channel string, deadline time.Time) {
	if c.waitUntil(func() bool {
		t := c.tracking
		return !t.channelLeaves.has(channel) && (t.attemptEndsTimedOut ||
			(!t.channelAttemptEnds.has(channel) && t.attemptEnds < maxPendingAttemptEnds))
	}, time.Until(deadline)) {
		return
	}
	c.mu.Lock()
	if c.tracking.attemptEnds > 0 {
		c.tracking.attemptEndsTimedOut = true
	}
	leavePending := c.tracking.channelLeaves.has(channel)
	c.mu.Unlock()
	if leavePending {
		c.logLeaveNotFinished(channel)
		return
	}
	c.node.logger.log(newLogEntry(LogLevelWarn, "unsubscribe handler not finished within timeout, calling subscribe handler", map[string]any{"channel": channel, "client": c.uid, "user": c.user, "timeout": pendingUnsubscribesSubscribeTimeout.get().String()}))
}

// logLeaveNotFinished logs a subscribe which stopped waiting for the leave of
// the channel's previous subscription, see addPendingLeaveLocked.
func (c *Client) logLeaveNotFinished(channel string) {
	c.node.logger.log(newLogEntry(LogLevelWarn, "leave of previous subscription not finished within timeout, subscribing", map[string]any{"channel": channel, "client": c.uid, "user": c.user, "timeout": pendingUnsubscribesSubscribeTimeout.get().String()}))
}

// endSubscribeAttempt calls UnsubscribeHandler for a subscribe attempt allowed
// by SubscribeHandler which did not become a subscription, registered with
// addAttemptEndLocked where the attempt was removed. A nil unsub means
// Centrifuge itself ended the attempt: reported as a server unsubscribe, or as a
// disconnect once the client is closed.
//
// The handler is called asynchronously: the attempt may end inside the
// SubscribeCallback call, where the application may hold a lock its
// UnsubscribeHandler takes.
func (c *Client) endSubscribeAttempt(channel string, unsub *Unsubscribe, disconnect *Disconnect) {
	handler := c.eventHub.unsubscribeHandler
	if handler == nil {
		c.finishAttemptEnd(channel)
		return
	}
	if unsub == nil {
		c.mu.RLock()
		closed, closeDisconnect := c.status == statusClosed, c.closeDisconnect
		c.mu.RUnlock()
		unsub = &unsubscribeServer
		if closed {
			unsub, disconnect = &unsubscribeDisconnect, closeDisconnect
		}
	}
	event := UnsubscribeEvent{Channel: channel, Unsubscribe: *unsub, Disconnect: disconnect}
	go func() {
		defer c.finishAttemptEnd(channel)
		handler(event)
	}()
}

// mapSubscribePendingLocked reports whether a map subscribe to the channel is in
// SubscribeHandler. Must be called with c.mu held.
func (c *Client) mapSubscribePendingLocked(channel string) bool {
	if c.tracking == nil {
		return false
	}
	return c.tracking.mapSubscribePending.has(channel)
}

// numChannelsLocked returns the number of channels counted against
// ClientChannelLimit: subscribed (or reserved), loading map subscriptions and
// map subscriptions whose SubscribeHandler decides. Must be called with c.mu held.
func (c *Client) numChannelsLocked() int {
	n := len(c.channels) + len(c.mapSubscribing)
	if c.tracking != nil {
		n += len(c.tracking.mapSubscribePending)
	}
	return n
}

// answerSubscribeCallback handles the SubscribeCallback invocation of an
// attempt holding the c.channels reservation of generation subGen (regular and
// shared poll subscriptions). If the handler allowed, it marks the reservation:
// from then on whoever removes it without committing it ends the attempt. If
// the reservation is already gone (removed while the handler decided), nobody
// else can end the attempt, so it is ended here. It reports whether the client
// is closed, in which case the caller rolls the reservation back, and returns ok
// false for a repeated invocation, which the caller ignores.
func (c *Client) answerSubscribeCallback(channel string, subGen uint64, allowed bool, answered *bool) (closed bool, ok bool) {
	c.mu.Lock()
	if *answered {
		c.mu.Unlock()
		c.node.logger.log(newLogEntry(LogLevelError, "subscribe callback invoked more than once", map[string]any{"channel": channel, "user": c.user, "client": c.uid}))
		return false, false
	}
	*answered = true
	closed = c.status == statusClosed
	reservationGone := false
	if allowed {
		resv, has := c.channels[channel]
		if has && resv.subGen == subGen {
			resv.subscribeAllowed = true
			c.channels[channel] = resv
		} else {
			reservationGone = true
			c.addAttemptEndLocked(channel)
		}
	}
	c.mu.Unlock()
	if reservationGone {
		c.endSubscribeAttempt(channel, nil, nil)
	}
	return closed, true
}

// rollbackConnectServerSideSubs undoes connect-time server-side subscriptions
// when connectCmd aborts between subscribeCmd and the finalize loop. At that
// point each channel still holds its reservation in c.channels (finalize has
// not replaced it) plus a hub entry, and — for channels whose own subscribe
// succeeded — a node-level presence entry. Reservation and hub entry are
// dropped generation-matched, exactly as the finalize loop does, so an abort
// cannot tear down a fresh subscribe that took over the channel. Presence must
// be removed explicitly because close() snapshots c.channels only after the
// reservations are gone; for a channel whose own subscribe failed, subscribeCmd
// already removed its own presence on the way out.
func (c *Client) rollbackConnectServerSideSubs(subCtxMap map[string]subscribeContext, reservedGens map[string]uint64) {
	for channel, subCtx := range subCtxMap {
		c.onSubscribeErrorGen(channel, reservedGens[channel])
		c.removeSubscribePresence(channel, subCtx.channelContext.flags, subCtx.channelContext.info)
	}
}

func (c *Client) handleSubscribe(req *protocol.SubscribeRequest, cmd *protocol.Command, started time.Time, rw *replyWriter) error {
	if req.Channel == "" {
		return c.logDisconnectBadRequest("channel required for subscribe")
	}

	// Shared poll check — must be before map routing.
	var isSharedPoll bool
	if c.node.config.SharedPoll.GetSharedPollChannelOptions != nil {
		_, isSharedPoll = c.node.config.SharedPoll.GetSharedPollChannelOptions(req.Channel)
	}
	if req.Type == int32(SubscriptionTypeSharedPoll) && !isSharedPoll {
		return ErrorNotAvailable
	}
	if isSharedPoll && req.Type != int32(SubscriptionTypeSharedPoll) {
		return ErrorBadRequest
	}
	if req.Type == int32(SubscriptionTypeSharedPoll) {
		return c.handleSharedPollSubscribe(req, cmd, started, rw)
	}
	if req.Type < 0 || req.Type > int32(SubscriptionTypeSharedPoll) {
		return ErrorBadRequest
	}

	// Route map subscription types (map, client presence, user presence) to map handler.
	if req.Type == int32(SubscriptionTypeMap) || req.Type == int32(SubscriptionTypeMapClients) || req.Type == int32(SubscriptionTypeMapUsers) {
		return c.handleMapSubscribeCommand(req, cmd, started, rw)
	}

	if c.eventHub.subscribeHandler == nil {
		return ErrorNotAvailable
	}

	if req.Delta != "" {
		_, ok := stringToDeltaType[req.Delta]
		if !ok {
			return c.logDisconnectBadRequest("unknown delta type in subscribe request: " + req.Delta)
		}
	}

	var subGen uint64
	var waitDeadline time.Time
	for {
		gen, mustWait, replyError, disconnect := c.validateSubscribeRequest(req, &waitDeadline)
		if disconnect != nil || replyError != nil {
			if disconnect != nil {
				return *disconnect
			}
			return replyError
		}
		if !mustWait {
			subGen = gen
			break
		}
		c.waitAttemptEnds(req.Channel, waitDeadline)
	}

	event := SubscribeEvent{
		Channel:     req.Channel,
		Token:       req.Token,
		Data:        req.Data,
		Positioned:  req.Positioned,
		Recoverable: req.Recoverable,
		JoinLeave:   req.JoinLeave,
	}

	answered := false // Guarded by c.mu.
	cb := func(reply SubscribeReply, err error) {
		if reply.SubscriptionReady != nil {
			defer close(reply.SubscriptionReady)
		}

		closed, ok := c.answerSubscribeCallback(req.Channel, subGen, err == nil, &answered)
		if !ok {
			return
		}
		if closed {
			// The client is closed: roll back (ending the attempt if it was
			// allowed). The disconnect reply only completes the command (event,
			// metrics): the transport is closed.
			c.onSubscribeErrorGen(req.Channel, subGen)
			c.writeDisconnectOrErrorFlush(req.Channel, protocol.FrameTypeSubscribe, cmd, DisconnectConnectionClosed, started, rw)
			return
		}

		// Gen-matched cleanup: this callback may be asynchronous (proxy auth), so
		// it can outlive its own reservation — the unsubscribe wait-gate timeout
		// path drops it and a fresh subscribe may re-reserve the channel. Undoing
		// by channel name alone would delete that fresh reservation and close a
		// subscribingCh its waiters still need.
		if err != nil {
			c.onSubscribeErrorGen(req.Channel, subGen)
			c.writeDisconnectOrErrorFlush(req.Channel, protocol.FrameTypeSubscribe, cmd, err, started, rw)
			return
		}

		// Regular subscription flow. Every failure below happens before the commit,
		// so the rollback ends the allowed attempt (before the reply is written).
		ctx := c.subscribeCmd(req, reply, cmd, false, started, rw)
		if ctx.disconnect != nil {
			c.onSubscribeErrorGen(req.Channel, subGen)
			c.writeDisconnectOrErrorFlush(req.Channel, protocol.FrameTypeSubscribe, cmd, ctx.disconnect, started, rw)
			return
		}
		if ctx.err != nil {
			c.onSubscribeErrorGen(req.Channel, subGen)
			c.writeDisconnectOrErrorFlush(req.Channel, protocol.FrameTypeSubscribe, cmd, ctx.err, started, rw)
			return
		}

		if ctx.clientInfo != nil {
			if channelHasFlag(ctx.channelContext.flags, flagEmitJoinLeave) || ctx.channelContext.mapClientPresenceChannel != "" || ctx.channelContext.mapUserPresenceChannel != "" {
				// Synchronous (NOT `go`) so publishJoin reaches the broker before
				// this subscribe callback returns. If we spawned a goroutine, a
				// quick client disconnect could fire the synchronous publishLeave
				// (from close → unsubscribe loop) ahead of our Join, leaving
				// observers with [leave, join] on the wire.
				c.publishJoinAndPresence(req.Channel, ctx.channelContext, ctx.clientInfo)
			}
		}
		c.finishJoin(req.Channel, ctx.channelContext)
	}
	c.eventHub.subscribeHandler(event, cb)
	return nil
}

func (c *Client) getSubscribedChannelContext(channel string) (ChannelContext, bool) {
	c.mu.RLock()
	ctx, okChannel := c.channels[channel]
	c.mu.RUnlock()
	if !okChannel || !channelHasFlag(ctx.flags, flagSubscribed) {
		return ChannelContext{}, false
	}
	return ctx, true
}

func (c *Client) handleSubRefresh(req *protocol.SubRefreshRequest, cmd *protocol.Command, started time.Time, rw *replyWriter) error {
	channel := req.Channel
	if channel == "" {
		return c.logDisconnectBadRequest("channel required for sub refresh")
	}

	ctx, okChannel := c.getSubscribedChannelContext(channel)
	if !okChannel {
		// Must be subscribed to refresh subscription.
		return ErrorPermissionDenied
	}

	// Route by type for keyed channels (shared poll track/untrack).
	if channelHasFlag(ctx.flags, flagKeyed) {
		switch req.Type {
		case typeTrack:
			return c.handleTrack(req, cmd, started, rw)
		case typeUntrack:
			return c.handleUntrack(req, cmd, started, rw)
		}
	}

	if c.eventHub.subRefreshHandler == nil {
		return ErrorNotAvailable
	}

	clientSideRefresh := channelHasFlag(ctx.flags, flagClientSideRefresh)
	if !clientSideRefresh {
		// Client not supposed to send sub refresh command in case of server-side
		// subscription refresh mechanism.
		return c.logDisconnectBadRequest("server-side sub refresh expected")
	}

	if req.Token == "" {
		c.node.logger.log(newLogEntry(LogLevelInfo, "subscription refresh token required", map[string]any{"channel": req.Channel, "client": c.uid, "user": c.UserID()}))
		return ErrorBadRequest
	}

	event := SubRefreshEvent{
		ClientSideRefresh: true,
		Channel:           req.Channel,
		Token:             req.Token,
	}

	c.eventHub.subRefreshHandler(event, func(reply SubRefreshReply, err error) {
		if err != nil {
			c.writeDisconnectOrErrorFlush(req.Channel, protocol.FrameTypeSubRefresh, cmd, err, started, rw)
			return
		}
		stf, err := newServerTagsFilter(reply.ServerTagsFilter)
		if err != nil {
			c.logInvalidServerTagsFilter(req.Channel, err)
			c.writeDisconnectOrErrorFlush(req.Channel, protocol.FrameTypeSubRefresh, cmd, ErrorInternal, started, rw)
			return
		}

		res := &protocol.SubRefreshResult{}

		nowUnix := time.Now().Unix()
		expireAt := min(reply.ExpireAt, nowUnix+maxTTLSeconds)
		// Expired must be checked explicitly: a reply with Expired set carries no
		// ExpireAt, and applying it would store zero expireAt and disable expiration.
		// Disconnect with a reconnect code, as an expired connection refresh does: the
		// client resubscribes, gets ErrorTokenExpired for the old token and requests a
		// new one. An error reply here is treated as final by some SDKs.
		if reply.Expired || (expireAt > 0 && expireAt < nowUnix) {
			c.writeDisconnectOrErrorFlush(req.Channel, protocol.FrameTypeSubRefresh, cmd, DisconnectSubExpired, started, rw)
			return
		}
		if expireAt > 0 {
			res.Expires = true
			res.Ttl = uint32(expireAt - nowUnix)
		}

		c.mu.Lock()
		channelContext, okChan := c.channels[channel]
		// Gen-match the write-back (mirrors checkPosition): the SubRefreshHandler is
		// async, so an unsubscribe+resubscribe in the window installs a fresh subGen.
		// This refresh was validated against ctx.subGen — applying its expireAt/info
		// (or the tags filter below) to a different (newer) subscription would corrupt
		// a subscription its token never validated.
		sameSub := okChan && channelHasFlag(channelContext.flags, flagSubscribed) && channelContext.subGen == ctx.subGen
		if sameSub {
			channelContext.info = reply.Info
			channelContext.expireAt = expireAt
			if stf != nil {
				// A refresh may narrow a subscription which had no server tags
				// filter: whatever depends on the flag must see it from now on.
				channelContext.flags |= flagServerTagsFilter
			}
			c.channels[channel] = channelContext
		}
		isMapSub := sameSub && channelHasFlag(channelContext.flags, flagMap)
		c.mu.Unlock()

		var unsub Unsubscribe
		needUnsubscribe := false
		if sameSub && stf != nil {
			var ok bool
			unsub, ok = c.updateServerTagsFilter(channel, ctx.subGen, stf, isMapSub)
			needUnsubscribe = !ok
		}

		protoReply, err := c.getSubRefreshCommandReply(res)
		if err != nil {
			c.logWriteInternalErrorFlush(channel, protocol.FrameTypeSubRefresh, cmd, err, "error encoding sub refresh", started, rw)
			return
		}

		c.writeEncodedCommandReply(channel, protocol.FrameTypeSubRefresh, cmd, protoReply, rw)
		c.handleCommandFinished(cmd, protocol.FrameTypeSubRefresh, nil, protoReply, started, channel)
		c.releaseSubRefreshCommandReply(protoReply)

		if needUnsubscribe {
			// After the reply: the refresh itself succeeded, and SDKs wait for
			// the reply to the command. The unsubscribe push which follows
			// makes them resubscribe with the new filter.
			// Only this subscription: a resubscribe may have come meanwhile.
			if err := c.unsubscribeWaiting(channel, unsub, nil, subscribeInProgressTimeout.get(), true, ctx.subGen); err != nil {
				c.node.logger.log(newErrorLogEntry(err, "error unsubscribe", map[string]any{"channel": channel, "user": c.user, "client": c.uid, "error": err.Error()}))
				go c.Disconnect(DisconnectServerError)
			}
		}
	})
	return nil
}

// updateServerTagsFilter installs a server tags filter returned on sub refresh,
// validated and prepared by newServerTagsFilter.
// It returns false when the subscription can't continue with the new filter
// and must be unsubscribed with the returned Unsubscribe: a map subscription
// must load its state again, and delta compression isn't used together with
// tags filters (see subscribeCmd), so a delta subscription resubscribes
// without it. Only the subscription of generation subGen is updated: c.mu is
// released before the hub is, so a resubscribe in between must neither get
// the filter nor be unsubscribed for it.
func (c *Client) updateServerTagsFilter(channel string, subGen uint64, tf *tagsFilter, isMapSub bool) (Unsubscribe, bool) {
	_, changed, usesDelta := c.node.hub.updateServerTagsFilter(channel, c.ID(), subGen, tf)
	if changed && isMapSub {
		return Unsubscribe{Code: UnsubscribeCodeStateInvalidated, Reason: "server tags filter changed"}, false
	}
	if changed && usesDelta {
		return Unsubscribe{Code: UnsubscribeCodeInsufficient, Reason: "server tags filter changed"}, false
	}
	return Unsubscribe{}, true
}

func (c *Client) releaseSubRefreshCommandReply(reply *protocol.Reply) {
	protocol.ReplyPool.ReleaseSubRefreshReply(reply)
}

func (c *Client) getSubRefreshCommandReply(res *protocol.SubRefreshResult) (*protocol.Reply, error) {
	return protocol.ReplyPool.AcquireSubRefreshReply(res), nil
}

func (c *Client) handleUnsubscribe(req *protocol.UnsubscribeRequest, cmd *protocol.Command, started time.Time, rw *replyWriter) error {
	channel := req.Channel
	if channel == "" {
		return c.logDisconnectBadRequest("channel required for unsubscribe")
	}

	if err := c.unsubscribe(channel, unsubscribeClient, nil); err != nil {
		return err
	}

	protoReply, err := c.getUnsubscribeCommandReply(&protocol.UnsubscribeResult{})
	if err != nil {
		c.node.logger.log(newErrorLogEntry(err, "error encoding unsubscribe", map[string]any{"error": err.Error()}))
		return DisconnectServerError
	}
	c.writeEncodedCommandReply(channel, protocol.FrameTypeUnsubscribe, cmd, protoReply, rw)
	c.handleCommandFinished(cmd, protocol.FrameTypeUnsubscribe, nil, protoReply, started, channel)
	c.releaseUnsubscribeCommandReply(protoReply)
	return nil
}

func (c *Client) releaseUnsubscribeCommandReply(reply *protocol.Reply) {
	protocol.ReplyPool.ReleaseUnsubscribeReply(reply)
}

func (c *Client) getUnsubscribeCommandReply(res *protocol.UnsubscribeResult) (*protocol.Reply, error) {
	return protocol.ReplyPool.AcquireUnsubscribeReply(res), nil
}

func (c *Client) handlePublish(req *protocol.PublishRequest, cmd *protocol.Command, started time.Time, rw *replyWriter) error {
	if c.eventHub.publishHandler == nil {
		return ErrorNotAvailable
	}

	channel := req.Channel
	data := req.Data

	if channel == "" {
		return c.logDisconnectBadRequest("channel is required for publish")
	}

	c.mu.RLock()
	info := c.clientInfo(channel)
	c.mu.RUnlock()

	event := PublishEvent{
		Channel:    channel,
		Data:       data,
		ClientInfo: info,
	}

	cb := func(reply PublishReply, err error) {
		if err != nil {
			c.writeDisconnectOrErrorFlush(channel, protocol.FrameTypePublish, cmd, err, started, rw)
			return
		}

		if reply.Result == nil {
			publishOpts := []PublishOption{
				WithHistory(reply.Options.HistorySize, reply.Options.HistoryTTL, reply.Options.HistoryMetaTTL),
				WithClientInfo(reply.Options.ClientInfo),
			}
			if reply.Options.Key != "" {
				publishOpts = append(publishOpts, WithKey(reply.Options.Key))
			}
			_, err := c.node.Publish(
				event.Channel, event.Data,
				publishOpts...,
			)
			if err != nil {
				c.logWriteInternalErrorFlush(channel, protocol.FrameTypePublish, cmd, err, "error publish", started, rw)
				return
			}
		}

		res := &protocol.PublishResult{}
		protoReply, err := c.getPublishCommandReply(res)
		if err != nil {
			c.logWriteInternalErrorFlush(channel, protocol.FrameTypePublish, cmd, err, "error encoding publish", started, rw)
			return
		}
		c.writeEncodedCommandReply(channel, protocol.FrameTypePublish, cmd, protoReply, rw)
		c.handleCommandFinished(cmd, protocol.FrameTypePublish, nil, protoReply, started, channel)
		c.releasePublishCommandReply(protoReply)
	}

	c.eventHub.publishHandler(event, cb)
	return nil
}

func (c *Client) handleMapPublish(req *protocol.PublishRequest, cmd *protocol.Command, started time.Time, rw *replyWriter) error {
	if c.eventHub.mapPublishHandler == nil {
		return ErrorNotAvailable
	}

	channel := req.Channel
	if channel == "" {
		return c.logDisconnectBadRequest("channel required for map publish")
	}

	c.mu.RLock()
	info := c.clientInfo(channel)
	chCtx, subscribed := c.channels[channel]
	cleanupOnUnsubscribe := subscribed && channelHasFlag(chCtx.flags, flagSubscribed) && channelHasFlag(chCtx.flags, flagCleanupOnUnsubscribe)
	c.mu.RUnlock()

	event := MapPublishEvent{
		Channel:    channel,
		Key:        req.Key,
		Data:       req.Data,
		ClientInfo: info,
	}

	cb := func(reply MapPublishReply, err error) {
		if err != nil {
			c.writeDisconnectOrErrorFlush(channel, protocol.FrameTypePublish, cmd, err, started, rw)
			return
		}

		// Handler must return the key explicitly. There is no fallback to the
		// client-supplied event.Key — for namespaces where the client supplies
		// the key, the handler should pass it through (reply.Key = event.Key).
		// For namespaces with server-driven keying (e.g. client_id / user_id),
		// the handler resolves the key and returns it; if the resolution yields
		// an empty key (e.g. user_id for an anonymous user), the handler should
		// reject the publish itself with an explicit error.
		key := reply.Key
		if key == "" {
			c.writeDisconnectOrErrorFlush(channel, protocol.FrameTypePublish, cmd, ErrorBadRequest, started, rw)
			return
		}

		if reply.Result == nil {
			opts := reply.Options
			if opts.Data == nil {
				opts.Data = event.Data
			}
			if opts.ClientInfo == nil {
				opts.ClientInfo = event.ClientInfo
			}
			_, err = c.node.MapPublish(context.Background(), event.Channel, key, opts)
			if err != nil {
				c.logWriteInternalErrorFlush(channel, protocol.FrameTypePublish, cmd, err, "error map publish", started, rw)
				return
			}
			if cleanupOnUnsubscribe && key == c.uid {
				c.cleanupMapKeyIfUnsubscribed(channel)
			}
		}

		res := &protocol.PublishResult{}
		protoReply, err := c.getPublishCommandReply(res)
		if err != nil {
			c.logWriteInternalErrorFlush(channel, protocol.FrameTypePublish, cmd, err, "error encoding map publish", started, rw)
			return
		}
		c.writeEncodedCommandReply(channel, protocol.FrameTypePublish, cmd, protoReply, rw)
		c.handleCommandFinished(cmd, protocol.FrameTypePublish, nil, protoReply, started, channel)
		c.releasePublishCommandReply(protoReply)
	}

	c.eventHub.mapPublishHandler(event, cb)
	return nil
}

// cleanupMapKeyIfUnsubscribed removes the client's key from the channel when a
// client map publish of it completes after the subscription which cleans it up
// on unsubscribe (MapRemoveClientOnUnsubscribe) ended: that cleanup may have run
// before the publish, and the key would stay until its TTL.
func (c *Client) cleanupMapKeyIfUnsubscribed(channel string) {
	c.mu.Lock()
	chCtx, ok := c.channels[channel]
	keep := c.status != statusClosed && ok && channelHasFlag(chCtx.flags, flagSubscribed) && channelHasFlag(chCtx.flags, flagCleanupOnUnsubscribe)
	if !keep {
		// A subscribe to the channel waits for the removal: it must not remove
		// the key of a subscription which went live meanwhile.
		c.addPendingLeaveLocked(channel)
	}
	c.mu.Unlock()
	if keep {
		return
	}
	defer c.finishPendingLeave(channel)
	if _, err := c.node.MapRemove(context.Background(), channel, c.uid, MapRemoveOptions{}); err != nil {
		c.node.logger.log(newErrorLogEntry(err, "error cleaning up map state after unsubscribe", map[string]any{"channel": channel, "user": c.user, "client": c.uid, "error": err.Error()}))
	}
}

func (c *Client) handleMapRemove(req *protocol.PublishRequest, cmd *protocol.Command, started time.Time, rw *replyWriter) error {
	if c.eventHub.mapRemoveHandler == nil {
		return ErrorNotAvailable
	}

	channel := req.Channel
	if channel == "" {
		return c.logDisconnectBadRequest("channel required for map remove")
	}

	c.mu.RLock()
	info := c.clientInfo(channel)
	c.mu.RUnlock()

	event := MapRemoveEvent{
		Channel:    channel,
		Key:        req.Key,
		ClientInfo: info,
	}

	cb := func(reply MapRemoveReply, err error) {
		if err != nil {
			c.writeDisconnectOrErrorFlush(channel, protocol.FrameTypePublish, cmd, err, started, rw)
			return
		}

		// Handler must return the key explicitly. There is no fallback to the
		// client-supplied event.Key — see handleMapPublish for the reasoning.
		key := reply.Key
		if key == "" {
			c.writeDisconnectOrErrorFlush(channel, protocol.FrameTypePublish, cmd, ErrorBadRequest, started, rw)
			return
		}

		if reply.Result == nil {
			_, err = c.node.MapRemove(context.Background(), event.Channel, key, reply.Options)
			if err != nil {
				c.logWriteInternalErrorFlush(channel, protocol.FrameTypePublish, cmd, err, "error map remove", started, rw)
				return
			}
		}

		res := &protocol.PublishResult{}
		protoReply, err := c.getPublishCommandReply(res)
		if err != nil {
			c.logWriteInternalErrorFlush(channel, protocol.FrameTypePublish, cmd, err, "error encoding map remove", started, rw)
			return
		}
		c.writeEncodedCommandReply(channel, protocol.FrameTypePublish, cmd, protoReply, rw)
		c.handleCommandFinished(cmd, protocol.FrameTypePublish, nil, protoReply, started, channel)
		c.releasePublishCommandReply(protoReply)
	}

	c.eventHub.mapRemoveHandler(event, cb)
	return nil
}

func (c *Client) releasePublishCommandReply(reply *protocol.Reply) {
	protocol.ReplyPool.ReleasePublishReply(reply)
}

func (c *Client) getPublishCommandReply(res *protocol.PublishResult) (*protocol.Reply, error) {
	return protocol.ReplyPool.AcquirePublishReply(res), nil
}

func (c *Client) handlePresence(req *protocol.PresenceRequest, cmd *protocol.Command, started time.Time, rw *replyWriter) error {
	if c.eventHub.presenceHandler == nil {
		return ErrorNotAvailable
	}

	channel := req.Channel
	if channel == "" {
		return c.logDisconnectBadRequest("channel required for presence")
	}

	event := PresenceEvent{
		Channel: channel,
	}

	cb := func(reply PresenceReply, err error) {
		if err != nil {
			c.writeDisconnectOrErrorFlush(channel, protocol.FrameTypePresence, cmd, err, started, rw)
			return
		}

		var entries []PresenceItem
		if reply.Result == nil {
			result, err := c.node.Presence(event.Channel, PresenceOptions{})
			if err != nil {
				c.logWriteInternalErrorFlush(channel, protocol.FrameTypePresence, cmd, err, "error getting presence", started, rw)
				return
			}
			entries = result.Items
		} else {
			entries = reply.Result.Items
		}

		protoPresence := make(map[string]*protocol.ClientInfo, len(entries))
		for _, e := range entries {
			protoPresence[e.Info.ClientID] = infoToProto(e.Info)
		}

		protoReply, err := c.getPresenceCommandReply(&protocol.PresenceResult{
			Presence: protoPresence,
		})
		if err != nil {
			c.logWriteInternalErrorFlush(channel, protocol.FrameTypePresence, cmd, err, "error encoding presence", started, rw)
			return
		}
		c.writeEncodedCommandReply(channel, protocol.FrameTypePresence, cmd, protoReply, rw)
		c.handleCommandFinished(cmd, protocol.FrameTypePresence, nil, protoReply, started, channel)
		c.releasePresenceCommandReply(protoReply)
	}

	c.eventHub.presenceHandler(event, cb)
	return nil
}

func (c *Client) releasePresenceCommandReply(reply *protocol.Reply) {
	protocol.ReplyPool.ReleasePresenceReply(reply)
}

func (c *Client) getPresenceCommandReply(res *protocol.PresenceResult) (*protocol.Reply, error) {
	return protocol.ReplyPool.AcquirePresenceReply(res), nil
}

func (c *Client) handlePresenceStats(req *protocol.PresenceStatsRequest, cmd *protocol.Command, started time.Time, rw *replyWriter) error {
	if c.eventHub.presenceStatsHandler == nil {
		return ErrorNotAvailable
	}

	channel := req.Channel
	if channel == "" {
		return c.logDisconnectBadRequest("channel required for presence stats")
	}

	event := PresenceStatsEvent{
		Channel: channel,
	}

	cb := func(reply PresenceStatsReply, err error) {
		if err != nil {
			c.writeDisconnectOrErrorFlush(channel, protocol.FrameTypePresenceStats, cmd, err, started, rw)
			return
		}

		var presenceStats PresenceStats
		if reply.Result == nil {
			result, err := c.node.PresenceStats(event.Channel)
			if err != nil {
				c.logWriteInternalErrorFlush(channel, protocol.FrameTypePresenceStats, cmd, err, "error getting presence stats", started, rw)
				return
			}
			presenceStats = result.PresenceStats
		} else {
			presenceStats = reply.Result.PresenceStats
		}

		protoReply, err := c.getPresenceStatsCommandReply(&protocol.PresenceStatsResult{
			NumClients: uint32(presenceStats.NumClients),
			NumUsers:   uint32(presenceStats.NumUsers),
		})
		if err != nil {
			c.logWriteInternalErrorFlush(channel, protocol.FrameTypePresence, cmd, err, "error encoding presence stats", started, rw)
			return
		}
		c.writeEncodedCommandReply(channel, protocol.FrameTypePresenceStats, cmd, protoReply, rw)
		c.handleCommandFinished(cmd, protocol.FrameTypePresenceStats, nil, protoReply, started, channel)
		c.releasePresenceStatsCommandReply(protoReply)
	}

	c.eventHub.presenceStatsHandler(event, cb)
	return nil
}

func (c *Client) releasePresenceStatsCommandReply(reply *protocol.Reply) {
	protocol.ReplyPool.ReleasePresenceStatsReply(reply)
}

func (c *Client) getPresenceStatsCommandReply(res *protocol.PresenceStatsResult) (*protocol.Reply, error) {
	return protocol.ReplyPool.AcquirePresenceStatsReply(res), nil
}

func (c *Client) handleHistory(req *protocol.HistoryRequest, cmd *protocol.Command, started time.Time, rw *replyWriter) error {
	if c.eventHub.historyHandler == nil {
		return ErrorNotAvailable
	}

	channel := req.Channel
	if channel == "" {
		return c.logDisconnectBadRequest("channel required for history")
	}

	// A server tags filter withholds publications from the subscriber, and
	// history is not filtered by it: answering would hand out exactly what the
	// filter hides. Recovery on subscribe applies the filter, so it stays the
	// way for such a subscriber to get missed publications.
	c.mu.RLock()
	channelContext, subscribed := c.channels[channel]
	c.mu.RUnlock()
	if subscribed && channelHasFlag(channelContext.flags, flagServerTagsFilter) {
		return ErrorPermissionDenied
	}

	var historyFilter HistoryFilter
	if req.Since != nil {
		historyFilter.Since = &StreamPosition{
			Offset: req.Since.Offset,
			Epoch:  req.Since.Epoch,
		}
	}
	historyFilter.Limit = capHistoryLimit(int(req.Limit), c.node.config.HistoryMaxPublicationLimit)

	historyFilter.Reverse = req.Reverse

	event := HistoryEvent{
		Channel: channel,
		Filter:  historyFilter,
	}

	cb := func(reply HistoryReply, err error) {
		if err != nil {
			c.writeDisconnectOrErrorFlush(channel, protocol.FrameTypeHistory, cmd, err, started, rw)
			return
		}

		var pubs []*Publication
		var offset uint64
		var epoch string
		if reply.Result == nil {
			filter := event.Filter
			if reply.MaxPublicationLimit > 0 {
				filter.Limit = capHistoryLimit(int(req.Limit), reply.MaxPublicationLimit)
			}
			if err := checkMetaTTLInitial("HistoryReply.MetaTTLInitial", reply.MetaTTLInitial, c.node.config); err != nil {
				c.logWriteInternalErrorFlush(channel, protocol.FrameTypeHistory, cmd, err, "invalid history reply", started, rw)
				return
			}
			result, err := c.node.History(event.Channel,
				WithHistoryFilter(filter),
				WithHistoryMetaTTL(reply.MetaTTL),
				WithHistoryMetaTTLInitial(reply.MetaTTLInitial),
			)
			if err != nil {
				c.logWriteInternalErrorFlush(channel, protocol.FrameTypeHistory, cmd, err, "error getting history", started, rw)
				return
			}
			pubs = result.Publications
			offset = result.Offset
			epoch = result.Epoch
		} else {
			pubs = reply.Result.Publications
			offset = reply.Result.Offset
			epoch = reply.Result.Epoch
		}

		protoPubs := make([]*protocol.Publication, 0, len(pubs))
		for _, pub := range pubs {
			protoPub := pubToProto(pub)
			protoPubs = append(protoPubs, protoPub)
		}

		protoReply, err := c.getHistoryCommandReply(&protocol.HistoryResult{
			Publications: protoPubs,
			Offset:       offset,
			Epoch:        epoch,
		})
		if err != nil {
			c.logWriteInternalErrorFlush(channel, protocol.FrameTypeHistory, cmd, err, "error encoding history", started, rw)
			return
		}
		c.writeEncodedCommandReply(channel, protocol.FrameTypeHistory, cmd, protoReply, rw)
		c.handleCommandFinished(cmd, protocol.FrameTypeHistory, nil, protoReply, started, channel)
		c.releaseHistoryCommandReply(protoReply)
	}

	c.eventHub.historyHandler(event, cb)
	return nil
}

// capHistoryLimit returns the limit a client asked history for, capped by
// maxPublications when that is set: a client asking for all publications (a
// negative limit) gets maxPublications of them.
func capHistoryLimit(limit, maxPublications int) int {
	if maxPublications > 0 && (limit < 0 || limit > maxPublications) {
		return maxPublications
	}
	return limit
}

func (c *Client) releaseHistoryCommandReply(reply *protocol.Reply) {
	protocol.ReplyPool.ReleaseHistoryReply(reply)
}

func (c *Client) getHistoryCommandReply(res *protocol.HistoryResult) (*protocol.Reply, error) {
	return protocol.ReplyPool.AcquireHistoryReply(res), nil
}

var emptyReply = &protocol.Reply{}

func (c *Client) handlePing(_ *protocol.Command, _ time.Time, _ *replyWriter) error {
	// Ping not supported by protocol v2 at the moment. Supporting it requires adding
	// ping method to SDKs first. But nobody asked yet.
	return ErrorNotAvailable
}

func (c *Client) writeError(ch string, frameType protocol.FrameType, cmd *protocol.Command, errorReply *protocol.Reply, rw *replyWriter) {
	c.writeEncodedCommandReply(ch, frameType, cmd, errorReply, rw)
}

func (c *Client) writeDisconnectOrErrorFlush(ch string, frameType protocol.FrameType, cmd *protocol.Command, err error, started time.Time, rw *replyWriter) {
	defer func() {
		c.node.metrics.observeCommandDuration(frameType, time.Since(started), ch, c)
	}()
	disconnect, ok := disconnectFromError(err)
	if ok {
		go func() { _ = c.close(*disconnect) }()
		if c.node.clientEvents.commandProcessedHandler != nil {
			event := newCommandProcessedEvent(cmd, err, nil, started)
			c.issueCommandProcessedEvent(event)
		}
		return
	}
	errorReply := &protocol.Reply{Error: toClientErr(err).toProto()}
	c.writeError(ch, frameType, cmd, errorReply, rw)
	if c.node.clientEvents.commandProcessedHandler != nil {
		event := newCommandProcessedEvent(cmd, err, errorReply, started)
		c.issueCommandProcessedEvent(event)
	}
}

type replyWriter struct {
	write func(*protocol.Reply)
}

func (c *Client) handleRPC(req *protocol.RPCRequest, cmd *protocol.Command, started time.Time, rw *replyWriter) error {
	if c.eventHub.rpcHandler == nil {
		return ErrorNotAvailable
	}

	event := RPCEvent{
		Method: req.Method,
		Data:   req.Data,
	}

	cb := func(reply RPCReply, err error) {
		if err != nil {
			c.writeDisconnectOrErrorFlush("", protocol.FrameTypeRPC, cmd, err, started, rw)
			return
		}
		result := &protocol.RPCResult{
			Data: reply.Data,
		}
		protoReply, err := c.getRPCCommandReply(result)
		if err != nil {
			c.logWriteInternalErrorFlush("", protocol.FrameTypeRPC, cmd, err, "error encoding rpc", started, rw)
			return
		}
		c.writeEncodedCommandReply("", protocol.FrameTypeRPC, cmd, protoReply, rw)
		c.handleCommandFinished(cmd, protocol.FrameTypeRPC, nil, protoReply, started, "")
		c.releaseRPCCommandReply(protoReply)
	}

	c.eventHub.rpcHandler(event, cb)
	return nil
}

func (c *Client) releaseRPCCommandReply(r *protocol.Reply) {
	protocol.ReplyPool.ReleaseRPCReply(r)
}

func (c *Client) getRPCCommandReply(res *protocol.RPCResult) (*protocol.Reply, error) {
	return protocol.ReplyPool.AcquireRPCReply(res), nil
}

func (c *Client) handleSend(req *protocol.SendRequest, cmd *protocol.Command, started time.Time) error {
	// Send handler is a bit special since it's a one way command: client does not expect any reply.
	if c.eventHub.messageHandler == nil {
		c.node.metrics.observeCommandDuration(protocol.FrameTypeSend, time.Since(started), "", c)
		// Return DisconnectNotAvailable here since otherwise client won't even know
		// server does not have asynchronous message handler set.
		return DisconnectNotAvailable
	}
	c.eventHub.messageHandler(MessageEvent{
		Data: req.Data,
	})
	c.handleCommandFinished(cmd, protocol.FrameTypeSend, nil, nil, started, "")
	return nil
}

// cancelServerSideBuffering drops the publications buffered for connect-time
// subscriptions when the connect fails.
func (c *Client) cancelServerSideBuffering(subCtxMap map[string]subscribeContext) {
	for _, subCtx := range subCtxMap {
		c.pubSubSync.CancelBuffering(subCtx.pubSubBuffer)
	}
}

// isInTest may be true during Centrifuge test run. We use it to inject code required to
// cover various edge case scenarios. Atomic: tests set it while goroutines of earlier
// tests may still read it.
var isInTest atomic.Bool

const (
	testChannelRedisClientSubscribeRecoveryDeadlock1 = "TestRedisClientSubscribeRecoveryDeadlock1"
	testChannelRedisClientSubscribeRecoveryDeadlock2 = "TestRedisClientSubscribeRecoveryDeadlock2"
	// Two channels of one hub shard (index 36 of numHubShards).
	testChannelConnectRecoverySameShard1 = "TestConnectRecoverySameHubShard1"
	testChannelConnectRecoverySameShard2 = "TestConnectRecoverySameHubShard21"
	testChannelSubscribeJoinRecovery     = "TestSubscribeJoinRecovery"
	// Subscriptions to channels with this prefix stay between their sync point and
	// StopBuffering for a while, so that publications get queued meanwhile.
	testChannelRecoveryOrderingPrefix = "TestRecoveryOrdering"
)

// testAtSyncPoint (if set) runs for subscriptions to channels with
// testChannelRecoveryOrderingPrefix at their sync point, and then they stay there
// for testSyncPointDelay (100ms if zero).
var (
	testAtSyncPoint    atomic.Pointer[func(channel string)]
	testSyncPointDelay atomic.Int64
	// testAfterMapCommit (if set) runs for map subscriptions to channels with
	// testChannelRecoveryOrderingPrefix between their commit and their reply.
	testAfterMapCommit atomic.Pointer[func(channel string)]
	// testBeforeUnsubscribeRemoval (if set) runs in unsubscribeWaiting between
	// its waits and the removal.
	testBeforeUnsubscribeRemoval atomic.Pointer[func(channel string)]
)

// testSyncPoint runs at the sync point of subscriptions to channels with
// testChannelRecoveryOrderingPrefix (only in tests).
func testSyncPoint(channel string) {
	if f := testAtSyncPoint.Load(); f != nil {
		(*f)(channel)
	}
	delay := time.Duration(testSyncPointDelay.Load())
	if delay == 0 {
		delay = 100 * time.Millisecond
	}
	time.Sleep(delay)
}

// connectCmd handles connect command from client - client must send connect
// command immediately after establishing connection with server.
func (c *Client) connectCmd(req *protocol.ConnectRequest, cmd *protocol.Command, started time.Time, rw *replyWriter) error {
	// Releases waitConnectReply if the connect fails. Once it succeeds, that is
	// done after writing the reply: the deferred CommandProcessedHandler may
	// call Send.
	defer c.finishConnect()
	// Client name/version metric labels use fixed sentinels to keep metric
	// cardinality bounded: a reported value is only used verbatim when it's
	// explicitly registered, otherwise it collapses to "unregistered". A client
	// that reports nothing at all gets "unnamed"/"unversioned" so the series stays
	// visible and self-describing rather than carrying an empty label value.
	metricClientName := "unnamed"
	if req.Name != "" {
		metricClientName = "unregistered"
		if slices.Contains(c.node.config.Metrics.RegisteredClientNames, req.Name) {
			metricClientName = req.Name
		}
	}
	metricClientVersion := "unversioned"
	if req.Version != "" {
		metricClientVersion = "unregistered"
		if c.node.config.Metrics.CheckRegisteredClientVersion != nil && c.node.config.Metrics.CheckRegisteredClientVersion(req.Name, req.Version) {
			metricClientVersion = req.Version
		}
	}
	var acceptedFlags int64
	var dict *protocol.Dictionary

	c.mu.RLock()
	authenticated := c.authenticated
	closed := c.status == statusClosed
	c.mu.RUnlock()

	if closed {
		return DisconnectConnectionClosed
	}

	if authenticated {
		return c.logDisconnectBadRequest("client already authenticated")
	}

	config := c.node.config
	version := config.Version
	userConnectionLimit := config.UserConnectionLimit
	channelLimit := config.ClientChannelLimit

	var (
		credentials       *Credentials
		authData          protocol.Raw
		subscriptions     map[string]SubscribeOptions
		clientSideRefresh bool
		labels            map[string]string
		// What the client declared about itself. An application may override it.
		profile = req.GetProfile()
	)

	if c.node.clientEvents.connectingHandler != nil {
		e := ConnectEvent{
			ClientID:  c.ID(),
			Data:      req.Data,
			Token:     req.Token,
			Name:      req.Name,
			Version:   req.Version,
			Profile:   profile,
			Transport: c.transport,
			Headers:   req.Headers,
		}
		if len(req.Subs) > 0 {
			channels := make([]string, 0, len(req.Subs))
			for ch := range req.Subs {
				channels = append(channels, ch)
			}
			e.Channels = channels
		}
		reply, err := c.node.clientEvents.connectingHandler(c.ctx, e)
		if err != nil {
			c.startWriter(0, 0, 0, 0, false)
			return err
		}
		if reply.PingPongConfig != nil {
			c.pingInterval, c.pongTimeout = getPingPongPeriodValues(*reply.PingPongConfig)
		} else {
			c.pingInterval, c.pongTimeout = getPingPongPeriodValues(c.transport.PingPongConfig())
		}
		c.replyWithoutQueue = reply.ReplyWithoutQueue
		c.startWriter(reply.WriteDelay, reply.MaxMessagesInFrame, reply.QueueInitialCap, reply.QueueShrinkDelay, reply.WriteWithTimer)

		if reply.Credentials != nil {
			credentials = reply.Credentials
		}
		c.storage = reply.Storage
		if reply.Context != nil {
			c.mu.Lock()
			c.ctx = reply.Context
			c.mu.Unlock()
		}
		if reply.Data != nil {
			authData = reply.Data
		}
		clientSideRefresh = reply.ClientSideRefresh
		labels = reply.Labels
		// The application classifies the connection, and its answer is the whole
		// answer: an empty one means unclassified, not "keep what the client
		// said". A client's declaration is a request, and a request that nothing
		// server-side affirms must not survive - otherwise any policy expressed
		// by returning "" would be silently ignored, which is the direction a
		// mistake must never fail in.
		profile = reply.Profile
		if len(reply.Subscriptions) > 0 {
			subscriptions = make(map[string]SubscribeOptions, len(reply.Subscriptions))
			for ch, opts := range reply.Subscriptions {
				if ch == "" {
					continue
				}
				subscriptions[ch] = opts
			}
		}
	} else {
		c.startWriter(0, 0, 0, 0, false)
		c.pingInterval, c.pongTimeout = getPingPongPeriodValues(c.transport.PingPongConfig())
	}

	if channelLimit > 0 && len(subscriptions) > channelLimit {
		return DisconnectChannelLimit
	}

	if credentials == nil {
		// Try to find Credentials in context.
		if cred, ok := GetCredentials(c.ctx); ok {
			credentials = cred
		}
	}

	var (
		expires bool
		ttl     uint32
	)

	c.mu.Lock()
	c.clientSideRefresh = clientSideRefresh
	c.mu.Unlock()

	if credentials == nil {
		return c.logDisconnectBadRequest("client credentials not found")
	}

	c.mu.Lock()
	c.user = credentials.UserID
	c.info = credentials.Info
	c.exp = min(credentials.ExpireAt, time.Now().Unix()+maxTTLSeconds)

	user := c.user
	exp := c.exp
	closed = c.status == statusClosed
	c.mu.Unlock()

	if closed {
		return DisconnectConnectionClosed
	}

	if c.node.logEnabled(LogLevelDebug) {
		c.node.logger.log(newLogEntry(LogLevelDebug, "client authenticated", map[string]any{"client": c.uid, "user": c.user}))
	}

	if userConnectionLimit > 0 && user != "" && len(c.node.hub.UserConnections(user)) >= userConnectionLimit {
		c.node.logger.log(newLogEntry(LogLevelInfo, "limit of connections for user reached", map[string]any{"user": user, "client": c.uid, "limit": userConnectionLimit}))
		return DisconnectConnectionLimit
	}

	c.mu.RLock()
	if exp > 0 {
		expires = true
		now := time.Now().Unix()
		if exp < now {
			c.mu.RUnlock()
			c.node.logger.log(newLogEntry(LogLevelInfo, "connection expiration must be greater than now", map[string]any{"client": c.uid, "user": c.UserID()}))
			return ErrorExpired
		}
		ttl = uint32(exp - now)
	}
	c.mu.RUnlock()

	// Compression is negotiated here rather than earlier because it needs the
	// resolved profile, and an application only sets that in OnConnecting.
	//
	// The engine decides everything: whether this client gets a dictionary, which
	// one, and whether the client already holds it. Returning nil leaves the
	// connection uncompressed, which is what every server without the feature
	// does.
	if engine := c.node.config.DictionaryCompression; engine != nil {
		if ca, ok := c.transport.(DictionaryAwareTransport); ok {
			cc := engine.NewDictionaryConnection(DictionaryConnectionParams{
				ProtocolType: c.transport.Protocol(),
				ClientFlags:  req.Flag,
				Profile:      profile,
				UserID:       c.UserID(),
				// The dictionary this client kept from an earlier connection. An id
				// identifies content, so if the engine recognises it the dictionary
				// can be named rather than sent again.
				HeldDictionaryID: req.GetDict(),
				ClientName:       req.Name,
				ClientVersion:    req.Version,
			})
			if cc != nil {
				dict = cc.Dictionary()
				if dict == nil || (len(dict.Data) == 0 && dict.DataB64 == "" && dict.Id != req.GetDict()) {
					// No dictionary, or an engine named a dictionary by id that
					// this client never advertised: either way the client does
					// not know the bytes, and no frame compressed against them
					// could be decoded. The contract says only to name what the
					// client presented; this is the backstop for an engine that
					// gets it wrong, because the alternative is a connection that
					// receives nothing it can read and cannot say why.
					cc.Close()
					dict = nil
				} else {
					// Encoding starts on the frame AFTER this one, always. The
					// connect reply goes out in the plain protocol - text JSON,
					// length-prefixed Protobuf - so a client never has to work
					// out whether the frame that establishes compression was
					// itself compressed.
					//
					// It could be, when the client already holds the dictionary.
					// It is not, because knowing that requires the client to
					// decide how to read the reply before reading it, and the
					// two encodings are not reliably distinguishable: a Protobuf
					// ping is an empty reply, one 0x00 byte, which is exactly a
					// raw frame marker. Buying one compressed reply per
					// connection would cost either a byte on every frame or a
					// rule that only holds until someone adds a field.
					ca.SetDictionaryCompression(cc)
					acceptedFlags |= ConnectionFlagDictionaryCompression
				}
			}
		}
	}
	c.mu.Lock()
	c.profile = profile
	// close() can run concurrently with a slow connectCmd - the stale-connection
	// timer firing during a long OnConnecting, say - and it is one-shot, so a
	// codec installed after it has already run would never be closed. The
	// interface promises exactly once when the connection goes away, and an
	// implementation that batches its accounting loses everything it held.
	// Closing it here is that promise kept: connectCmd bails on the same status
	// a few lines below, so this connection writes nothing either way.
	if c.status == statusClosed {
		c.mu.Unlock()
		if ca, ok := c.transport.(DictionaryAwareTransport); ok {
			ca.CloseDictionaryCompression()
		}
		return DisconnectConnectionClosed
	}
	c.mu.Unlock()

	res := &protocol.ConnectResult{}
	res.Version = version
	res.Expires = expires
	res.Ttl = ttl
	// Tell the client which of the features it advertised were actually enabled.
	// Advertising one is not enough: the node may have it turned off, or the
	// engine may decline this particular connection.
	res.Flag = acceptedFlags
	res.Dict = dict

	if c.pingInterval > 0 {
		res.Ping = uint32(c.pingInterval.Seconds())
	}
	if !c.transport.Unidirectional() && c.pongTimeout > 0 {
		res.Pong = true
	}

	if c.transport.Unidirectional() || c.transport.Emulation() {
		res.Session = c.session
	}
	if c.transport.Emulation() {
		res.Node = c.node.ID()
	}
	if c.node.config.ClientConnectIncludeServerTime {
		res.Time = time.Now().UnixMilli()
	}

	// Client successfully connected.
	c.mu.Lock()
	if c.status == statusClosed {
		c.mu.Unlock()
		return DisconnectConnectionClosed
	}
	c.authenticated = true
	c.metricName = metricClientName
	c.metricVersion = metricClientVersion
	c.labels = labels

	// Precompute and cache the label combination pointer for zero-allocation metrics hot path
	// Do this before addClient so metrics recorded by addClient can use the cached combination
	if len(c.node.metrics.config.ClientLabels) > 0 {
		combo := c.node.metrics.getOrCreateClientLabelCombinationFromLabels(labels)
		c.labelCombinationCached.Store(combo)
	}

	c.node.addClient(c)
	// Reserve the connect-time server-side subscription channels under the same
	// lock as addClient. The client is now hub-registered, so a server-side
	// Node.Subscribe can reach it; without a reservation a concurrent
	// Client.Subscribe on one of these channels would land between the connect-time
	// subscribe's hub-add and its c.channels write and clobber its generation,
	// leaking a hub entry. With the reservation that Client.Subscribe instead gets
	// ErrorAlreadySubscribed. subscribeCmd below reuses this generation, and the
	// finalize replaces the reservation with the live context.
	reservedGens := make(map[string]uint64, len(subscriptions))
	for ch := range subscriptions {
		gen := c.subGenCounter.Add(1)
		reservedGens[ch] = gen
		c.channels[ch] = ChannelContext{subscribingCh: make(chan struct{}), subGen: gen}
	}
	c.mu.Unlock()

	if !clientSideRefresh {
		// Server will do refresh itself.
		res.Expires = false
		res.Ttl = 0
	}

	res.Client = c.uid
	if authData != nil {
		res.Data = authData
	}

	var subCtxMap map[string]subscribeContext
	if len(subscriptions) > 0 {
		var subMu sync.Mutex
		subCtxMap = make(map[string]subscribeContext, len(subscriptions))
		subs := make(map[string]*protocol.SubscribeResult, len(subscriptions))
		var subDisconnect *Disconnect
		var subError *Error
		var wg sync.WaitGroup

		wg.Add(len(subscriptions))
		for ch, opts := range subscriptions {
			go func(ch string, opts SubscribeOptions) {
				defer wg.Done()
				subCmd := &protocol.SubscribeRequest{
					Channel: ch,
				}
				if subReq, ok := req.Subs[ch]; ok && subReq != nil {
					subCmd.Recover = subReq.Recover
					subCmd.Offset = subReq.Offset
					subCmd.Epoch = subReq.Epoch
					subCmd.Delta = subReq.Delta
				}
				if isInTest.Load() && (ch == testChannelRedisClientSubscribeRecoveryDeadlock2 || ch == testChannelConnectRecoverySameShard2) { // Only for tests.
					select {
					case <-time.After(time.Second):
					case <-c.Context().Done():
					}
				}
				subCtx := c.subscribeCmd(subCmd, SubscribeReply{Options: opts}, nil, true, started, nil)
				subMu.Lock()
				subs[ch] = subCtx.result
				subCtxMap[ch] = subCtx
				if subCtx.disconnect != nil {
					subDisconnect = subCtx.disconnect
				}
				if subCtx.err != nil {
					subError = subCtx.err
				}
				subMu.Unlock()
			}(ch, opts)
		}
		wg.Wait()

		if subDisconnect != nil || subError != nil {
			c.cancelServerSideBuffering(subCtxMap)
			c.rollbackConnectServerSideSubs(subCtxMap, reservedGens)
			if subDisconnect != nil {
				return subDisconnect
			}
			return subError
		}
		res.Subs = subs
	}

	if c.transport.Unidirectional() {
		if !hasFlag(c.transport.DisabledPushFlags(), PushFlagConnect) {
			protoReply, err := c.getConnectPushReply(res)
			if err != nil {
				c.cancelServerSideBuffering(subCtxMap)
				c.rollbackConnectServerSideSubs(subCtxMap, reservedGens)
				c.node.logger.log(newErrorLogEntry(err, "error encoding connect", map[string]any{"error": err.Error()}))
				return DisconnectServerError
			}
			encoder := protocol.GetPushEncoder(c.transport.Protocol().toProto())
			data, err := encoder.Encode(protoReply.Push)
			if err != nil {
				c.node.logger.log(newErrorLogEntry(err, "error encoding connect push", map[string]any{"push": fmt.Sprintf("%v", protoReply.Push), "client": c.ID(), "user": c.UserID(), "error": err.Error()}))
				go func() { _ = c.close(DisconnectInappropriateProtocol) }()
			} else {
				if err = c.writeEncodedPushData(data, "", "", protocol.FrameTypePushConnect, ChannelBatchConfig{}); err == nil {
					if rw != nil {
						rw.write(protoReply)
					}
					if c.node.logEnabled(LogLevelTrace) {
						c.traceOutPush(&protocol.Push{Connect: protoReply.Push.Connect})
					}
				}
			}
		}
	} else {
		protoReply, err := c.getConnectCommandReply(res)
		if err != nil {
			c.cancelServerSideBuffering(subCtxMap)
			c.rollbackConnectServerSideSubs(subCtxMap, reservedGens)
			c.node.logger.log(newErrorLogEntry(err, "error encoding connect", map[string]any{"error": err.Error()}))
			return DisconnectServerError
		}
		c.writeEncodedCommandReply("", protocol.FrameTypeConnect, cmd, protoReply, rw)
		defer c.releaseConnectCommandReply(protoReply)
		defer c.handleCommandFinished(cmd, protocol.FrameTypeConnect, nil, protoReply, started, "")
	}

	c.mu.Lock()
	c.finishConnectLocked()
	closedDuringConnect := c.status == statusClosed
	var reservedSubChs []chan struct{}
	var lostReservations map[string]bool
	for channel, subCtx := range subCtxMap {
		// Take over the reservation installed above: capture its subscribingCh (to
		// release any unsubscribe waiting on the in-flight subscribe) and replace it
		// with the live context, or drop it if the client closed mid-connect.
		// Identity-match on subGen first (mirrors commitSubscription): a subscribe
		// stalled past the unsubscribe wait timeout can lose its reservation, and
		// the entry now present — if any — may be a fresh client-side subscribe's
		// reservation with a newer generation. Overwriting it (or closing its
		// subscribingCh) would corrupt that fresh subscription; leave it alone and
		// roll back this connect-time subscription below instead.
		resv, ok := c.channels[channel]
		if !ok || resv.subGen != reservedGens[channel] {
			if lostReservations == nil {
				lostReservations = make(map[string]bool, 1)
			}
			lostReservations[channel] = true
			continue
		}
		if resv.subscribingCh != nil {
			reservedSubChs = append(reservedSubChs, resv.subscribingCh)
		}
		if closedDuringConnect {
			delete(c.channels, channel)
		} else {
			c.channels[channel] = subCtx.channelContext
		}
	}
	c.mu.Unlock()

	// The connect reply is written, so the publications queued since each
	// subscription's sync point can follow it. Subscriptions which are rolled back
	// below drop theirs: their channel may already belong to another subscription.
	for channel, subCtx := range subCtxMap {
		if closedDuringConnect || lostReservations[channel] {
			c.pubSubSync.CancelBuffering(subCtx.pubSubBuffer)
			continue
		}
		if c.pubSubSync.StopBuffering(subCtx.pubSubBuffer, c.writePendingPublication) {
			go c.handleInsufficientState(channel, subCtx.channelContext.subGen, true)
		}
	}

	// Only now release unsubscribes waiting for these subscribes: their pushes
	// must not come before the publications queued since the sync points.
	for _, sc := range reservedSubChs {
		close(sc)
	}

	// Roll back connect-time subscriptions whose reservation was lost: remove the
	// hub entry this attempt registered (gen-matched, no-op if the unsubscribe
	// already removed it) and its pre-commit presence entry. The connection is
	// already being force-closed by the unsubscribe timeout path that consumed
	// the reservation.
	for channel := range lostReservations {
		_ = c.node.removeSubscription(channel, c, reservedGens[channel])
		c.removeSubscribePresence(channel, subCtxMap[channel].channelContext.flags, subCtxMap[channel].channelContext.info)
	}

	if closedDuringConnect {
		// The client closed while connect was applying these server-side
		// subscriptions. close() snapshotted c.channels before they were installed,
		// so it did not tear down their hub registrations — they would leak. Roll
		// them back here. Mirrors commitSubscription's closed path, including the
		// pre-commit presence entry subscribeCmd added for each channel.
		for channel, subCtx := range subCtxMap {
			_ = c.node.removeSubscription(channel, c, reservedGens[channel])
			c.removeSubscribePresence(channel, subCtx.channelContext.flags, subCtx.channelContext.info)
		}
		return DisconnectConnectionClosed
	}

	for channel, subCtx := range subCtxMap {
		if lostReservations[channel] {
			// Rolled back above — publishing join / adding map presence here would
			// resurrect state for a subscription that was never installed.
			continue
		}
		if subCtx.clientInfo != nil {
			// Synchronous: see comment on the same call in handleSubscribe.
			// A spawned goroutine racing a disconnect's publishLeave can land
			// Join after Leave on the wire.
			c.publishJoinAndPresence(channel, subCtx.channelContext, subCtx.clientInfo)
		}
		c.finishJoin(channel, subCtx.channelContext)
	}

	return nil
}

func (c *Client) getConnectPushReply(res *protocol.ConnectResult) (*protocol.Reply, error) {
	p := &protocol.Connect{
		Version: res.GetVersion(),
		Client:  res.GetClient(),
		Data:    res.Data,
		Subs:    res.Subs,
		Expires: res.Expires,
		Ttl:     res.Ttl,
		Ping:    res.Ping,
		Pong:    res.Pong,
		Session: res.Session,
		Node:    res.Node,
		Time:    res.Time,
	}
	return &protocol.Reply{
		Push: &protocol.Push{
			Connect: p,
		},
	}, nil
}

func (c *Client) startWriter(batchDelay time.Duration, maxMessagesInFrame int, queueInitialCap int, queueShrinkDelay time.Duration, writeWithTimer bool) {
	c.startWriterOnce.Do(func() {
		var writeMu sync.Mutex
		messageWriterConf := writerConfig{
			MaxQueueSize: c.node.config.ClientQueueMaxSize,
			WriteFn: func(item queue.Item) error {
				c.node.metrics.incTransportMessagesSent(c.transport.Name(), item.FrameType, item.Channel, len(item.Data), c)

				if c.node.clientEvents.transportWriteHandler != nil {
					pass := c.node.clientEvents.transportWriteHandler(c, transportWriteEventFromItem(item))
					if !pass {
						return nil
					}
				}
				writeMu.Lock()
				defer writeMu.Unlock()
				err := c.transport.Write(item.Data)
				if err == nil && item.PubTime != 0 {
					c.node.metrics.observePublicationWriteLag(c.transport.Name(), item.Channel, item.PubTimeLag(time.Now().UnixMilli()), c)
				}
				if err != nil {
					if c.node.logger.enabled(LogLevelTrace) {
						c.node.logger.log(newLogEntry(LogLevelTrace, "client write failed", map[string]any{"client": c.uid, "user": c.user, "error": err.Error()}))
					}
					disconnect, ok := disconnectFromError(err)
					if ok {
						c.spawnCloseUnlessClosing(*disconnect)
					} else {
						c.spawnCloseUnlessClosing(DisconnectWriteError)
					}
					return err
				}
				return nil
			},
			WriteManyFn: func(items ...queue.Item) error {
				messagesBuf := bpool.GetByteSlicesBuf(len(items))
				defer bpool.PutByteSlicesBuf(messagesBuf)

				// Batch metric updates - accumulate counts locally first
				type metricKey struct {
					frameType string
					namespace string
				}
				metricCounts := make(map[metricKey]struct {
					count int
					size  int
				})
				transportName := c.transport.Name()

				for i := 0; i < len(items); i++ {
					if c.node.clientEvents.transportWriteHandler != nil {
						pass := c.node.clientEvents.transportWriteHandler(c, transportWriteEventFromItem(items[i]))
						if !pass {
							// Not written: keep it out of the publication write lag
							// observed below. items is the writer's own buffer.
							items[i].PubTime = 0
							continue
						}
					}
					messagesBuf.B = append(messagesBuf.B, items[i].Data)

					// Accumulate metrics locally
					key := metricKey{
						frameType: items[i].FrameType.String(),
						namespace: c.node.metrics.getChannelNamespaceLabel(items[i].Channel),
					}
					stats := metricCounts[key]
					stats.count++
					stats.size += len(items[i].Data)
					metricCounts[key] = stats
				}

				// Update metrics once per unique label combination
				// Use cached client label combination for zero-allocation hot path
				// The combination is pre-cached during connect, so just load it directly
				var clientLabelValues []string
				var clientLabelCacheKey string
				if combo := c.labelCombinationCached.Load(); combo != nil {
					clientLabelValues = combo.labelValues
					clientLabelCacheKey = combo.cacheKey
				}

				for key, stats := range metricCounts {
					counters := c.node.metrics.getTransportMessagesSentCounters(transportName, key.frameType, key.namespace, clientLabelValues, clientLabelCacheKey)
					// Batch update - add count and size together
					counters.counterSent.Add(float64(stats.count))
					counters.counterSentSize.Add(float64(stats.size))
				}

				writeMu.Lock()
				err := c.transport.WriteMany(messagesBuf.B...)
				writeMu.Unlock()

				if err != nil {
					if c.node.logger.enabled(LogLevelTrace) {
						c.node.logger.log(newLogEntry(LogLevelTrace, "client write failed", map[string]any{"client": c.uid, "user": c.user, "error": err.Error()}))
					}
					disconnect, ok := disconnectFromError(err)
					if ok {
						c.spawnCloseUnlessClosing(*disconnect)
					} else {
						c.spawnCloseUnlessClosing(DisconnectWriteError)
					}
					return err
				}
				if c.node.metrics.publicationWriteLagEnabled() {
					c.observePublicationWriteLag(transportName, items)
				}
				return nil
			},
		}

		c.messageWriter = newWriter(messageWriterConf, queueInitialCap)
		if batchDelay > 0 && writeWithTimer {
			// Timer-driven mode: non-blocking, triggered by enqueue operations.
			c.messageWriter.run(batchDelay, maxMessagesInFrame, queueShrinkDelay, true)
		} else {
			// Traditional mode: dedicated goroutine for immediate writes.
			go c.messageWriter.run(batchDelay, maxMessagesInFrame, queueShrinkDelay, false)
		}
		if c.node.config.GetChannelBatchConfig != nil {
			c.perChannelWriter = newPerChannelWriter(c.writeQueueItems)
		}
	})
}

// observePublicationWriteLag observes the publication write lag of the live
// publications in items, written to the transport in one call.
func (c *Client) observePublicationWriteLag(transportName string, items []queue.Item) {
	var nowMilli int64
	for i := range items {
		if items[i].PubTime == 0 {
			continue
		}
		if nowMilli == 0 {
			nowMilli = time.Now().UnixMilli()
		}
		c.node.metrics.observePublicationWriteLag(transportName, items[i].Channel, items[i].PubTimeLag(nowMilli), c)
	}
}

func transportWriteEventFromItem(item queue.Item) TransportWriteEvent {
	return TransportWriteEvent{
		Data:      item.Data,
		Channel:   item.Channel,
		Key:       item.Key,
		FrameType: item.FrameType,
	}
}

func (c *Client) releaseConnectCommandReply(reply *protocol.Reply) {
	protocol.ReplyPool.ReleaseConnectReply(reply)
}

func (c *Client) getConnectCommandReply(res *protocol.ConnectResult) (*protocol.Reply, error) {
	return protocol.ReplyPool.AcquireConnectReply(res), nil
}

// Subscribe client to a channel.
func (c *Client) Subscribe(channel string, opts ...SubscribeOption) error {
	if channel == "" {
		return fmt.Errorf("channel is empty")
	}
	c.waitConnectReply()
	channelLimit := c.node.config.ClientChannelLimit

	// Reserve the channel before doing any subscribe work. This mirrors the
	// client-command path (validateSubscribeRequest) and gives server-side
	// subscribes the same "one in-flight subscribe per channel" guarantee: the
	// atomic check-and-reserve under c.mu rejects a duplicate/concurrent Subscribe
	// for the same channel, so two subscribes can't race their hub-add and
	// c.channels write into an inconsistent state. The reservation carries a
	// subscribingCh (with flags==0, so flagServerSide is not yet set), which the
	// existing unsubscribe wait-gate uses to synchronize a racing Unsubscribe.
	var waitDeadline time.Time
	c.mu.Lock()
	for c.status != statusClosed && c.mustWaitPendingLeaveLocked(channel, &waitDeadline) {
		c.mu.Unlock()
		if !c.waitUntil(func() bool { return !c.tracking.channelLeaves.has(channel) }, time.Until(waitDeadline)) {
			c.logLeaveNotFinished(channel)
		}
		c.mu.Lock()
	}
	if c.status == statusClosed {
		c.mu.Unlock()
		return nil
	}
	numChannels := c.numChannelsLocked()
	if channelLimit > 0 && numChannels >= channelLimit {
		c.mu.Unlock()
		go func() { _ = c.close(DisconnectChannelLimit) }()
		return nil
	}
	if _, ok := c.channels[channel]; ok {
		c.mu.Unlock()
		return ErrorAlreadySubscribed
	}
	// Also reject while a map subscribe is loading this channel: it reserves
	// c.mapSubscribing rather than c.channels (mirrors validateSubscribeRequest).
	// Without this both can commit for the same channel. Nothing leaks — the hub
	// holds one entry per (channel, client) and the later addSub overwrites it,
	// so c.channels and the hub stay in agreement — but whichever subscription
	// commits second silently replaces the other: its options, flags and stream
	// position are discarded and its OnUnsubscribe never fires. Rejecting here
	// keeps "one subscription per channel per client" true at the source.
	if _, ok := c.mapSubscribing[channel]; ok {
		c.mu.Unlock()
		return ErrorAlreadySubscribed
	}
	if c.mapSubscribePendingLocked(channel) {
		c.mu.Unlock()
		return ErrorAlreadySubscribed
	}
	subGen := c.subGenCounter.Add(1)
	c.channels[channel] = ChannelContext{subscribingCh: make(chan struct{}), subGen: subGen}
	c.mu.Unlock()

	subCmd := &protocol.SubscribeRequest{
		Channel: channel,
	}
	subscribeOpts := &SubscribeOptions{}
	for _, opt := range opts {
		opt(subscribeOpts)
	}
	if subscribeOpts.RecoverSince != nil {
		subCmd.Recover = true
		subCmd.Offset = subscribeOpts.RecoverSince.Offset
		subCmd.Epoch = subscribeOpts.RecoverSince.Epoch
	}
	subCtx := c.subscribeCmd(subCmd, SubscribeReply{
		Options: *subscribeOpts,
	}, nil, true, time.Time{}, nil)
	// Gen-matched: undo only this attempt's reservation (see onSubscribeErrorGen).
	if subCtx.disconnect != nil {
		c.onSubscribeErrorGen(subCmd.Channel, subGen)
		return subCtx.disconnect
	}
	if subCtx.err != nil {
		c.onSubscribeErrorGen(subCmd.Channel, subGen)
		return subCtx.err
	}
	// Drops the publications buffered for the subscription on the paths which
	// return before it is stopped below. Does nothing after that.
	defer c.pubSubSync.CancelBuffering(subCtx.pubSubBuffer)
	// The subscribe push and the recovered publications go before the commit, as
	// the reply of a client-side subscribe does: an unsubscribe waits for the
	// subscribe until the commit, so its push can't come before them. A write
	// error means the client is closing, but the close may run after the commit.
	subscribePushDisabled := hasFlag(c.transport.DisabledPushFlags(), PushFlagSubscribe)
	writeErr := c.writeSubscribePush(channel, subCtx.result, subscribePushDisabled)
	// Commit the reservation into c.channels, or roll back the hub entry if the
	// client closed mid-subscribe. Same commit the map path uses. The reservation
	// guaranteed no competing subscribe ran, so c.channels and the hub entry
	// subscribeCmd added describe the same generation.
	subscribingCh, committed := c.commitSubscription(channel, subCtx.channelContext, reservationChannels)
	if !committed {
		return DisconnectServerError
	}
	defer c.finishJoin(channel, subCtx.channelContext)
	if writeErr != nil {
		if subscribingCh != nil {
			close(subscribingCh)
		}
		// The committed subscription publishes its leave when it ends, so it
		// publishes its join too.
		if subCtx.clientInfo != nil {
			c.publishJoinAndPresence(channel, subCtx.channelContext, subCtx.clientInfo)
		}
		return writeErr
	}
	// Publications which came since the sync point follow the recovered ones.
	if c.pubSubSync.StopBuffering(subCtx.pubSubBuffer, c.writePendingPublication) {
		go c.handleInsufficientState(channel, subCtx.channelContext.subGen, true)
	}
	// Only now release an unsubscribe waiting for this subscribe: its push must
	// not come before the publications queued since the sync point.
	if subscribingCh != nil {
		close(subscribingCh)
	}
	if subCtx.clientInfo != nil {
		if isInTest.Load() && channel == testChannelSubscribeJoinRecovery { // Only for tests.
			select {
			case <-time.After(time.Second):
			case <-c.Context().Done():
			}
		}
		c.publishJoinAndPresence(channel, subCtx.channelContext, subCtx.clientInfo)
	}
	return nil
}

// writeSubscribePush writes the subscribe push of a subscription made with
// Client.Subscribe (unless disabled), and then the publications recovered for it,
// in order.
//
// TODO: send the recovered publications in the subscribe push, together with
// Recovered and WasRecovering, once protocol.Subscribe has fields for them, as
// the subscribe reply and the connect reply do.
func (c *Client) writeSubscribePush(channel string, res *protocol.SubscribeResult, pushDisabled bool) error {
	if !pushDisabled {
		replyData, err := c.getSubscribePushReply(channel, res)
		if err != nil {
			return err
		}
		err = c.writeEncodedPushData(replyData, channel, "", protocol.FrameTypePushSubscribe, ChannelBatchConfig{})
		if err != nil {
			return err
		}
	}
	if len(res.Publications) == 0 || hasFlag(c.transport.DisabledPushFlags(), PushFlagPublication) {
		return nil
	}
	for _, pub := range res.Publications {
		push := &protocol.Push{Channel: channel, Pub: pub}
		if c.node.logEnabled(LogLevelTrace) {
			c.traceOutPush(push)
		}
		data, err := c.encodeReply(&protocol.Reply{Push: push})
		if err != nil {
			return err
		}
		err = c.writeEncodedPushData(data, channel, pub.Key, protocol.FrameTypePushPublication, ChannelBatchConfig{})
		if err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) getSubscribePushReply(channel string, res *protocol.SubscribeResult) ([]byte, error) {
	sub := &protocol.Subscribe{
		Offset:      res.GetOffset(),
		Epoch:       res.GetEpoch(),
		Recoverable: res.GetRecoverable(),
		Positioned:  res.GetPositioned(),
		Data:        res.Data,
	}
	push := &protocol.Push{
		Channel:   channel,
		Subscribe: sub,
	}
	if c.node.logEnabled(LogLevelTrace) {
		c.traceOutPush(push)
	}
	return c.encodeReply(&protocol.Reply{
		Push: push,
	})
}

// validateSubscribeRequest validates a subscribe request and, for the regular
// (non-map) flow, installs the channel reservation. It returns the generation
// minted for that reservation so error paths can undo exactly their own
// attempt; map subscribes reserve c.mapSubscribing instead and get 0.
// For a regular subscribe it returns mustWait true instead of reserving the
// channel while mustWaitAttemptEndsLocked.
func (c *Client) validateSubscribeRequest(cmd *protocol.SubscribeRequest, waitDeadline *time.Time) (uint64, bool, *Error, *Disconnect) {
	channel := cmd.Channel
	if channel == "" {
		c.node.logger.log(newLogEntry(LogLevelInfo, "channel required for subscribe", map[string]any{"user": c.user, "client": c.uid}))
		return 0, false, nil, &DisconnectBadRequest
	}

	config := c.node.config
	channelMaxLength := config.ChannelMaxLength
	channelLimit := config.ClientChannelLimit

	if channelMaxLength > 0 && len(channel) > channelMaxLength {
		c.node.logger.log(newLogEntry(LogLevelInfo, "channel too long", map[string]any{"max": channelMaxLength, "channel": channel, "user": c.user, "client": c.uid}))
		return 0, false, ErrorBadRequest, nil
	}

	c.mu.Lock()

	// Check for map subscription continuation (pagination or live join).
	// These requests should be allowed even if mapSubscribing entry exists.
	// Type 1 = map data, Type 2 = clients presence, Type 3 = users presence.
	// All map-based subscriptions (type >= 1) share the same validation logic.
	if cmd.Type >= 1 {
		_, inMapSubscribing := c.mapSubscribing[channel]
		_, inChannels := c.channels[channel]

		if c.mapSubscribePendingLocked(channel) {
			c.mu.Unlock()
			c.node.logger.log(newLogEntry(LogLevelInfo, "client already subscribing on channel", map[string]any{"channel": channel, "user": c.user, "client": c.uid}))
			return 0, false, ErrorAlreadySubscribed, nil
		}

		// Allow continuation requests (cursor set or non-state phase).
		if inMapSubscribing && (cmd.Cursor != "" || cmd.Phase != MapPhaseState) {
			c.mu.Unlock()
			return 0, false, nil, nil
		}

		// If already fully subscribed, reject.
		if inChannels {
			c.mu.Unlock()
			c.node.logger.log(newLogEntry(LogLevelInfo, "client already subscribed on channel", map[string]any{"channel": channel, "user": c.user, "client": c.uid}))
			return 0, false, ErrorAlreadySubscribed, nil
		}

		// If already in map subscribing and this is an initial request, reject.
		if inMapSubscribing && cmd.Cursor == "" && cmd.Phase == MapPhaseState {
			c.mu.Unlock()
			c.node.logger.log(newLogEntry(LogLevelInfo, "client already subscribing on channel", map[string]any{"channel": channel, "user": c.user, "client": c.uid}))
			return 0, false, ErrorAlreadySubscribed, nil
		}

		// New map subscription - check channel limit.
		numChannels := c.numChannelsLocked()
		if channelLimit > 0 && numChannels >= channelLimit {
			c.mu.Unlock()
			c.node.logger.log(newLogEntry(LogLevelInfo, "maximum limit of channels per client reached", map[string]any{"limit": channelLimit, "user": c.user, "client": c.uid}))
			return 0, false, ErrorLimitExceeded, nil
		}
		c.mu.Unlock()
		return 0, false, nil, nil
	} // TODO: it would be better to combine with normal flow, including having subscribingCh for map subs also.

	// Regular subscription validation.
	numChannels := c.numChannelsLocked()
	_, ok := c.channels[channel]
	if !ok {
		// Also reject if a map subscribe is loading this channel: it reserves
		// mapSubscribing (not c.channels), and letting a normal subscribe reserve
		// c.channels in parallel breaks the one-in-flight-subscribe-per-channel
		// invariant commitSubscription relies on — the map sub going live would
		// overwrite the normal reservation and orphan its subscribingCh.
		_, ok = c.mapSubscribing[channel]
	}
	if !ok {
		ok = c.mapSubscribePendingLocked(channel)
	}
	if ok {
		c.mu.Unlock()
		c.node.logger.log(newLogEntry(LogLevelInfo, "client already subscribed on channel", map[string]any{"channel": channel, "user": c.user, "client": c.uid}))
		return 0, false, ErrorAlreadySubscribed, nil
	}
	if channelLimit > 0 && numChannels >= channelLimit {
		c.mu.Unlock()
		c.node.logger.log(newLogEntry(LogLevelInfo, "maximum limit of channels per client reached", map[string]any{"limit": channelLimit, "user": c.user, "client": c.uid}))
		return 0, false, ErrorLimitExceeded, nil
	}
	// Put channel to a map to track duplicate subscriptions. This channel should
	// be removed from a map upon an error during subscribe. Also initialize subscribingCh
	// which is used to sync unsubscribe requests with inflight subscriptions (useful when
	// subscribe is performed in a separate goroutine).
	if c.status == statusClosed {
		// SubscribeHandler is not called on a closed client.
		c.mu.Unlock()
		return 0, false, nil, &DisconnectConnectionClosed
	}
	if c.mustWaitAttemptEndsLocked(channel, waitDeadline) {
		c.mu.Unlock()
		return 0, true, nil, nil
	}
	subGen := c.subGenCounter.Add(1)
	c.channels[channel] = ChannelContext{
		subscribingCh: make(chan struct{}),
		subGen:        subGen,
	}
	c.mu.Unlock()

	return subGen, false, nil, nil
}

func errorDisconnectContext(replyError *Error, disconnect *Disconnect) subscribeContext {
	ctx := subscribeContext{}
	if disconnect != nil {
		ctx.disconnect = disconnect
		return ctx
	}
	ctx.err = replyError
	return ctx
}

type subscribeContext struct {
	result         *protocol.SubscribeResult
	clientInfo     *ClientInfo
	err            *Error
	disconnect     *Disconnect
	channelContext ChannelContext
	// pubSubBuffer is set for a successful server-side subscription with
	// positioning or recovery. The caller stops it once the subscription is
	// committed and the result is written, or cancels it.
	pubSubBuffer *recovery.Buffer[pendingPublication]
}

// publicationFiltered reports whether a publication with the given tags is
// excluded by the filter. A nil filter never excludes.
func publicationFiltered(tags map[string]string, tf *tagsFilter) bool {
	if tf == nil {
		return false
	}
	match, _ := filter.Match(tf.filter, tags)
	return !match
}

func isStreamRecovered(
	historyResult HistoryResult, cmdOffset uint64, cmdEpoch string, tf *tagsFilter, serverTf *tagsFilter,
) ([]*protocol.Publication, bool) {
	latestOffset := historyResult.Offset
	latestEpoch := historyResult.Epoch

	if cmdEpoch != "" && latestEpoch != cmdEpoch {
		// Epochs do not match, cannot recover.
		return nil, false
	}

	var recovered bool
	if len(historyResult.Publications) == 0 {
		recovered = latestOffset == cmdOffset
	} else {
		nextOffset := cmdOffset + 1
		recovered = historyResult.Publications[0].Offset == nextOffset &&
			historyResult.Publications[len(historyResult.Publications)-1].Offset == latestOffset
		// A hole in the history is a lost publication.
		for i := 1; recovered && i < len(historyResult.Publications); i++ {
			recovered = historyResult.Publications[i].Offset == nextOffset+uint64(i)
		}
	}
	if !recovered {
		return nil, false
	}

	recoveredPubs := make([]*protocol.Publication, 0, len(historyResult.Publications))
	for _, pub := range historyResult.Publications {
		// Apply BOTH the server-enforced and the client-requested tags filters,
		// matching the live broadcast (hub.broadcastPublication). A publication
		// excluded by either is marked (Time == -1, offset only) rather than
		// dropped, so MergePublications can account for the missing offset in its
		// gap check instead of treating it as lost — again mirroring how the live
		// path buffers filtered publications.
		if publicationFiltered(pub.Tags, serverTf) || publicationFiltered(pub.Tags, tf) {
			recoveredPubs = append(recoveredPubs, &protocol.Publication{Offset: pub.Offset, Time: -1})
			continue
		}
		recoveredPubs = append(recoveredPubs, pubToProto(pub))
	}

	return recoveredPubs, recovered
}

func isCacheRecovered(
	latestPub *Publication, recoveredPub *Publication, currentSP StreamPosition, cmdOffset uint64, cmdEpoch string,
) ([]*protocol.Publication, bool) {
	latestOffset := currentSP.Offset
	latestEpoch := currentSP.Epoch

	// Check if client state matches current state.
	clientHasSameState := cmdOffset > 0 && cmdOffset == latestOffset && cmdEpoch == latestEpoch

	if latestPub == nil {
		return nil, clientHasSameState
	}

	recovered := latestPub.Offset == latestOffset
	if recovered && !clientHasSameState {
		return []*protocol.Publication{pubToProto(recoveredPub)}, true
	}

	return nil, recovered
}

const (
	subscriptionFlagChannelCompression = 1 << iota
	subscriptionFlagRejectUnrecovered
)

// reservationKind identifies where an in-flight subscribe parked its
// placeholder reservation so commitSubscription can release it uniformly.
type reservationKind uint8

const (
	// reservationChannels — the reservation is the placeholder ChannelContext in
	// c.channels (normal subscriptions).
	reservationChannels reservationKind = iota
	// reservationMap — the reservation is the mapSubscribeState in c.mapSubscribing
	// (map/keyed subscriptions load through a separate two-phase pipeline).
	reservationMap
)

// removeSubscribePresence undoes the node-level presence entry subscribeCmd
// added before the commit point (map presence and a join without presence are
// only set up after a successful commit, so they need no rollback there).
// Without this, a rolled back subscribe leaves a presence entry behind until
// PresenceTTL: close() cannot remove it because the channel never entered its
// snapshot — that is exactly why the rollback runs. With join/leave the add
// published a join, so the removal publishes the leave: only if the entry is
// there, which the presence manager decides. Removal is idempotent. Must be
// called without c.mu held (network call).
func (c *Client) removeSubscribePresence(channel string, flags uint16, chanInfo []byte) {
	if !channelHasFlag(flags, flagEmitPresence) {
		return
	}
	c.removeNodePresence(channel, flags, chanInfo, true)
}

// commitSubscription is the single consistency-critical commit point shared by
// normal and map subscriptions. Under c.mu it either installs the finished
// subscription's channel context into c.channels, or — if the client closed
// while the subscribe was in flight — rolls it back.
//
// On success it returns the reservation's subscribingCh (or nil) and true. The
// caller is responsible for closing that channel to release any unsubscribe
// waiting on the in-flight subscribe, at the point that preserves its own
// ordering (inline, or deferred until after presence/join work so an unsubscribe
// cannot remove presence before this subscribe added it).
//
// On a closed client it drops the reservation, removes the hub entry registered
// earlier in the subscribe (ctx.subGen must match), closes its subscribingCh —
// in that order, so a woken waiter never observes a half-rolled-back attempt —
// and returns (nil, false); the caller adds any path-specific cleanup
// (reply/buffer release) and returns its own error. Lock must NOT be held.
//
// The reservation is consumed only if it still carries this attempt's generation
// (ctx.subGen). A subscribe stalled past the unsubscribe wait timeout can lose
// its reservation: the timeout path nils the reservation's subscribingCh, a
// second unsubscribe then gen-matches and deletes the entry, and a fresh
// subscribe may reserve the channel with a new generation. Without the gen check
// this late commit would close the fresh reservation's subscribingCh (waking its
// waiters early), overwrite c.channels with a context that has no hub routing —
// or, with no fresh reservation, resurrect the unsubscribed channel outright.
// On mismatch the commit rolls back its own hub entry and reports not committed;
// the connection is already being force-closed by the timeout path.
func (c *Client) commitSubscription(channel string, ctx ChannelContext, kind reservationKind) (chan struct{}, bool) {
	c.mu.Lock()
	if kind == reservationMap {
		// A map subscribe can pass its pending leave check in SubscribeHandler
		// while loading, and a key cleanup of an earlier subscription (see
		// cleanupMapKeyIfUnsubscribed) can be decided after that: what it
		// removes the subscription adds again once live, after the commit. Wait
		// for it here.
		var waitDeadline time.Time
		for c.status != statusClosed && c.mustWaitPendingLeaveLocked(channel, &waitDeadline) {
			c.mu.Unlock()
			if !c.waitUntil(func() bool { return !c.tracking.channelLeaves.has(channel) }, time.Until(waitDeadline)) {
				c.logLeaveNotFinished(channel)
			}
			c.mu.Lock()
		}
	}
	var subscribingCh chan struct{}
	reservationLost := false
	// Every map reservation belongs to an attempt SubscribeHandler allowed.
	allowed := kind == reservationMap
	switch kind {
	case reservationChannels:
		if resv, ok := c.channels[channel]; ok && resv.subGen == ctx.subGen {
			subscribingCh = resv.subscribingCh
			allowed = resv.subscribeAllowed
		} else {
			reservationLost = true
		}
	case reservationMap:
		// Only the map reservation is identity-checked; c.channels is written
		// unconditionally on purpose. The hub keeps exactly one entry per
		// (channel, client) and addSub overwrites it, so this subscribe's own
		// addSubscription already replaced whatever entry was there. Refusing to
		// install here would leave c.channels carrying an older subscription while
		// the hub carries this generation — and the rollback would then remove the
		// hub entry, producing a channel that looks subscribed but receives
		// nothing. Racing subscribes are prevented at the source instead:
		// validateSubscribeRequest and Client.Subscribe both reject a channel that
		// is already in c.channels or c.mapSubscribing.
		if st, ok := c.mapSubscribing[channel]; ok && st.subGen == ctx.subGen {
			subscribingCh = st.subscribingCh
			delete(c.mapSubscribing, channel)
		} else {
			reservationLost = true
		}
	default:
		// Unreachable: reservationKind is internal with exactly these two values.
		// Panic rather than silently defaulting to a store, so a future kind that
		// forgets to extend this switch fails loudly instead of corrupting state.
		panic("centrifuge: unknown reservationKind")
	}
	if reservationLost {
		// The entry (if any) belongs to a different subscription attempt — do not
		// touch it or its subscribingCh. Roll back only what this attempt owns:
		// its hub entry (gen-matched, so a no-op if the unsubscribe already
		// removed it). The caller cancels its recovery buffer. The attempt was
		// ended by whoever removed the reservation (or by answerSubscribeCallback).
		c.mu.Unlock()
		_ = c.node.removeSubscription(channel, c, ctx.subGen)
		if kind == reservationChannels {
			// The normal path adds node-level presence before the commit; the
			// gen-matched unsubscribe that took our reservation may have run its
			// presence removal before that add landed, so remove it again here.
			c.removeSubscribePresence(channel, ctx.flags, ctx.info)
		}
		return nil, false
	}
	if c.status == statusClosed {
		// close() snapshotted c.channels before this subscribe finalized, so the
		// hub entry added earlier would leak (a routing entry to a dead client).
		// Drop the reservation and undo the hub registration for this generation.
		if kind == reservationChannels {
			delete(c.channels, channel)
		}
		if allowed {
			c.addAttemptEndLocked(channel)
		}
		c.mu.Unlock()
		// The caller cancels the recovery buffer.
		_ = c.node.removeSubscription(channel, c, ctx.subGen)
		if kind == reservationChannels {
			// Presence was added before the commit on the normal path, and close()
			// snapshotted c.channels before this channel entered it — remove the
			// entry here or it lingers until PresenceTTL.
			c.removeSubscribePresence(channel, ctx.flags, ctx.info)
		}
		if allowed {
			c.endSubscribeAttempt(channel, nil, nil)
		}
		// Wake any waiter only after this attempt's rollback is complete (same
		// ordering as onSubscribeErrorGen). The waiter is typically the unsubscribe
		// loop inside close(), and close() fires OnDisconnect right after it — so
		// closing this first would let a caller observe a "fully disconnected"
		// client while the hub entry we are about to remove is still registered.
		if subscribingCh != nil {
			close(subscribingCh)
		}
		return nil, false
	}
	ctx.subscribingCh = nil
	c.channels[channel] = ctx
	c.mu.Unlock()
	return subscribingCh, true
}

// subscriptionExpiration returns the expiration fields of a subscribe result for
// a subscription expiring at expireAt (Unix seconds, zero means no expiration),
// shared by all subscription types. expired is true when the subscription has
// already expired. The client is only told about expiration when it refreshes the
// subscription itself.
func subscriptionExpiration(expireAt int64, clientSideRefresh bool) (expires bool, ttl uint32, expired bool) {
	if expireAt <= 0 {
		return false, 0, false
	}
	remaining := expireAt - time.Now().Unix()
	if remaining <= 0 {
		return false, 0, true
	}
	if !clientSideRefresh {
		return false, 0, false
	}
	return true, uint32(remaining), false
}

// subscribeCmd handles subscribe command - clients send this when subscribe
// on channel, if channel is private then we must validate provided sign here before
// actually subscribe client on channel. Optionally we can send missed messages to
// client if it provided last message id seen in channel.
func (c *Client) subscribeCmd(req *protocol.SubscribeRequest, reply SubscribeReply, cmd *protocol.Command, serverSide bool, started time.Time, rw *replyWriter) (retCtx subscribeContext) {
	ctx := subscribeContext{}

	// Presence is added partway through, before the subscription is committed, so
	// any failure after that point must undo it. Callers only clean up the
	// reservation and the hub entry (onSubscribeErrorGen), and close() cannot help —
	// the channel never became a committed subscription — so without this the
	// entry lingers until PresenceTTL. Covers the failure paths that return a
	// zero-valued channelContext (recovery/history errors, encode errors), which
	// carry no flags for the commit-time rollback to act on. Removal is
	// idempotent, so overlapping with commitSubscription's own rollback is safe.
	presenceAdded := false
	defer func() {
		if presenceAdded && (retCtx.disconnect != nil || retCtx.err != nil) {
			flags := uint16(flagEmitPresence)
			if reply.Options.EmitJoinLeave {
				flags |= flagEmitJoinLeave
			}
			c.removeSubscribePresence(req.Channel, flags, reply.Options.ChannelInfo)
		}
	}()

	res := &protocol.SubscribeResult{}

	expires, ttl, expired := subscriptionExpiration(reply.Options.ExpireAt, reply.ClientSideRefresh)
	if expired {
		c.node.logger.log(newLogEntry(LogLevelInfo, "subscription expiration must be greater than now", map[string]any{"client": c.uid, "user": c.UserID()}))
		return errorDisconnectContext(ErrorExpired, nil)
	}
	res.Expires = expires
	res.Ttl = ttl

	if err := checkMetaTTLInitial("HistoryMetaTTLInitial", reply.Options.HistoryMetaTTLInitial, c.node.config); err != nil {
		c.node.logger.log(newErrorLogEntry(err, "invalid subscribe options", map[string]any{"channel": req.Channel, "user": c.user, "client": c.uid, "error": err.Error()}))
		return errorDisconnectContext(ErrorInternal, nil)
	}

	if reply.Options.Data != nil {
		res.Data = reply.Options.Data
	}

	if d := reply.Options.ClientPublishDebounceInterval; d > 0 {
		res.PublishDebounce = uint32(d.Milliseconds())
	}

	channel := req.Channel

	info := &ClientInfo{
		ClientID: c.uid,
		UserID:   c.user,
		ConnInfo: c.connInfo(),
		ChanInfo: reply.Options.ChannelInfo,
	}

	useID := reply.Options.AllowChannelCompaction && req.Flag&subscriptionFlagChannelCompression != 0
	// One generation per subscription attempt, carried into both the hub entry
	// (subInfo.subGen) and the client channel context (ChannelContext.subGen), so
	// unsubscribe can remove exactly the generation it saw. When the caller already
	// reserved the channel (Client.Subscribe / validateSubscribeRequest), reuse the
	// reservation's generation so it is stable from reservation through finalize —
	// that lets a racing unsubscribe identity-match and avoid clobbering a fresh
	// concurrent subscribe. Paths without a reservation (initial server-side
	// subscribe on connect) get a fresh generation here.
	c.mu.Lock()
	subGen := c.channels[channel].subGen
	if subGen == 0 {
		// No generation on the reservation (or no reservation at all, for the
		// connect-time server-side path that subscribes before reserving). Mint
		// one and stamp it back so the commit's identity check — reservation gen
		// == context gen — holds for this attempt. Done under the write lock
		// because the read and the write-back must be atomic against a concurrent
		// unsubscribe reading the same field.
		subGen = c.subGenCounter.Add(1)
		if resv, ok := c.channels[channel]; ok {
			resv.subGen = subGen
			c.channels[channel] = resv
		}
	}
	c.mu.Unlock()
	sub := subInfo{client: c, deltaType: deltaTypeNone, useID: useID, subGen: subGen, pushJoinLeave: reply.Options.PushJoinLeave}
	if req.Tf != nil {
		if !reply.Options.AllowTagsFilter {
			c.node.logger.log(newLogEntry(LogLevelInfo, "tags filter not allowed", map[string]any{"channel": channel, "user": c.user, "client": c.uid}))
			return errorDisconnectContext(ErrorBadRequest, nil)
		}
		if err := filter.Validate(req.Tf); err != nil {
			c.node.logger.log(newLogEntry(LogLevelInfo, "invalid tags filter", map[string]any{"channel": channel, "user": c.user, "client": c.uid}))
			return errorDisconnectContext(ErrorBadRequest, nil)
		}
		sub.tagsFilter = &tagsFilter{
			filter: req.Tf,
			hash:   filter.Hash(req.Tf),
		}
	}
	stf, err := newServerTagsFilter(reply.Options.ServerTagsFilter)
	if err != nil {
		c.logInvalidServerTagsFilter(channel, err)
		return errorDisconnectContext(ErrorInternal, nil)
	}
	sub.serverTagsFilter = stf
	hasServerTagsFilter := stf != nil

	// Publications which come while the client subscribes are synced with the
	// recovery (see recovery.PubSubSync). Every failure path below cancels the
	// buffer. On success it is stopped after the result is written: here for
	// client-side subscriptions, by the caller (through ctx.pubSubBuffer) for
	// server-side ones.
	var pubSubBuf *recovery.Buffer[pendingPublication]
	if reply.Options.EnablePositioning || reply.Options.EnableRecovery {
		pubSubBuf = c.pubSubSync.StartBuffering(channel)
	} else {
		// Nothing to merge, but publications must still come after the result.
		pubSubBuf = c.pubSubSync.StartQueueing(channel)
	}

	// Delta compression isn't used together with tags filters: publications
	// filtered out for a subscriber would break the chain of deltas it applies,
	// so a subscription with a client or server tags filter gets full data.
	if req.Delta != "" && sub.tagsFilter == nil && sub.serverTagsFilter == nil {
		dt := DeltaType(req.Delta)
		if slices.Contains(reply.Options.AllowedDeltaTypes, dt) {
			res.Delta = true
			sub.deltaType = dt
		}
	}

	if !serverSide {
		c.mu.Lock()
		_, ok := c.channels[channel]
		if !ok || c.status == statusClosed {
			c.mu.Unlock()
			c.pubSubSync.CancelBuffering(pubSubBuf)
			c.node.logger.log(newLogEntry(LogLevelInfo, "client closed or unsubscribed before adding subscription", map[string]any{"channel": channel, "user": c.user, "client": c.uid}))
			ctx.disconnect = &DisconnectServerError
			return ctx
		}
		c.mu.Unlock()
	}
	chanID, err := c.node.addSubscription(channel, sub)
	if err == nil {
		c.node.observeHistoryMetaTTL(channel, reply.Options.HistoryMetaTTL)
	}
	if err != nil {
		c.node.logger.log(newErrorLogEntry(err, "error adding subscription", map[string]any{"channel": channel, "user": c.user, "client": c.uid, "error": err.Error()}))
		c.pubSubSync.CancelBuffering(pubSubBuf)
		var clientErr *Error
		if errors.As(err, &clientErr) && !errors.Is(clientErr, ErrorInternal) {
			return errorDisconnectContext(clientErr, nil)
		}
		ctx.disconnect = &DisconnectServerError
		return ctx
	}
	if chanID > 0 {
		res.Id = chanID
	}
	if !serverSide {
		c.mu.Lock()
		_, ok := c.channels[channel]
		if !ok || c.status == statusClosed {
			c.mu.Unlock()
			c.pubSubSync.CancelBuffering(pubSubBuf)
			c.node.logger.log(newLogEntry(LogLevelInfo, "client closed or unsubscribed after adding subscription", map[string]any{"channel": channel, "user": c.user, "client": c.uid}))
			ctx.disconnect = &DisconnectServerError
			return ctx
		}
		c.mu.Unlock()
	}

	// Before the reply, so that the client finds itself in presence once
	// subscribed. With join/leave the add publishes the join: it reaches this
	// client after its reply, through the subscribe buffer (see writeJoin).
	if reply.Options.EmitPresence {
		err = c.node.addPresence(channel, info, AddPresenceOptions{EmitJoin: reply.Options.EmitJoinLeave})
		// Marked even on error: the add may have landed server-side before
		// reporting failure, and removal is idempotent.
		presenceAdded = true
		if err != nil {
			c.node.logger.log(newErrorLogEntry(err, "error adding presence", map[string]any{"channel": channel, "user": c.user, "client": c.uid, "error": err.Error()}))
			c.pubSubSync.CancelBuffering(pubSubBuf)
			ctx.disconnect = &DisconnectServerError
			return ctx
		}
	}

	var (
		latestOffset  uint64
		latestEpoch   string
		recoveredPubs []*protocol.Publication
		maxSeenOffset uint64
	)

	// autoCacheRecover reflects server-forced cache recovery via SubscribeOptions.AutoCacheRecover
	// (no client position). It only applies in cache recovery mode, where it delivers the latest
	// publication regardless of position. In stream recovery mode it is intentionally ignored:
	// forcing recovery without a position can't preserve continuity, and delivering history
	// there would break the "recovered=false implies no publications" contract. Stream
	// subscriptions that want to recover from a specific position must use req.Recover (client)
	// or SubscribeOptions.RecoverSince (server).
	autoCacheRecover := reply.Options.AutoCacheRecover && reply.Options.RecoveryMode == RecoveryModeCache

	if reply.Options.EnablePositioning || reply.Options.EnableRecovery {
		handleErr := func(err error) subscribeContext {
			c.pubSubSync.CancelBuffering(pubSubBuf)
			var clientErr *Error
			if errors.As(err, &clientErr) && !errors.Is(clientErr, ErrorInternal) {
				return errorDisconnectContext(clientErr, nil)
			}
			ctx.disconnect = &DisconnectServerError
			return ctx
		}

		res.Positioned = true
		if reply.Options.EnableRecovery {
			res.Recoverable = true
		}

		// Recovery is attempted either when the client itself asked for it (req.Recover)
		// or when the server forces it in cache recovery mode via SubscribeOptions.AutoCacheRecover
		// (e.g. for server-side subscriptions of unidirectional clients, to deliver the latest
		// publication without a client-provided position).
		if reply.Options.EnableRecovery && (req.Recover || autoCacheRecover) {
			cmdOffset := req.Offset
			cmdEpoch := req.Epoch
			recoveryMode := reply.Options.RecoveryMode

			// Try to recover missed publications automatically from history (we assume here
			// that the history configured wisely).

			if recoveryMode == RecoveryModeCache {
				var latestPub *Publication
				var recoveredPub *Publication
				var currentSP StreamPosition
				latestPub, recoveredPub, currentSP, err = c.node.recoverCache(channel, reply.Options.HistoryMetaTTL, reply.Options.HistoryMetaTTLInitial, reply.Options.RecoveryMaxPublicationLimit, sub.tagsFilter, sub.serverTagsFilter)
				if err != nil {
					c.node.logger.log(newErrorLogEntry(err, "error on cache recover", map[string]any{"channel": channel, "user": c.user, "client": c.uid, "error": err.Error()}))
					return handleErr(err)
				}
				latestOffset = currentSP.Offset
				latestEpoch = currentSP.Epoch
				var recovered bool
				recoveredPubs, recovered = isCacheRecovered(latestPub, recoveredPub, currentSP, cmdOffset, cmdEpoch)
				res.Recovered = recovered
				if latestPub == nil && c.node.clientEvents.cacheEmptyHandler != nil {
					cacheReply, err := c.node.clientEvents.cacheEmptyHandler(CacheEmptyEvent{Channel: channel})
					if err != nil {
						c.node.logger.log(newErrorLogEntry(err, "error on cache empty", map[string]any{"channel": channel, "user": c.user, "client": c.uid, "error": err.Error()}))
						return handleErr(err)
					}
					if cacheReply.Populated && !recovered {
						// One more chance to recover in case we know cache was populated.
						latestPub, recoveredPub, currentSP, err = c.node.recoverCache(channel, reply.Options.HistoryMetaTTL, reply.Options.HistoryMetaTTLInitial, reply.Options.RecoveryMaxPublicationLimit, sub.tagsFilter, sub.serverTagsFilter)
						if err != nil {
							c.node.logger.log(newErrorLogEntry(err, "error on populated cache recover", map[string]any{"channel": channel, "user": c.user, "client": c.uid, "error": err.Error()}))
							return handleErr(err)
						}
						latestOffset = currentSP.Offset
						latestEpoch = currentSP.Epoch
						recoveredPubs, recovered = isCacheRecovered(latestPub, recoveredPub, currentSP, cmdOffset, cmdEpoch)
						res.Recovered = recovered
						c.node.metrics.incRecover(res.Recovered, channel, len(recoveredPubs) > 0, c)
						if res.Recovered {
							c.node.metrics.observeRecoveredPublications(len(recoveredPubs), channel, c)
						}
					} else {
						c.node.metrics.incRecover(res.Recovered, channel, len(recoveredPubs) > 0, c)
						if res.Recovered {
							c.node.metrics.observeRecoveredPublications(len(recoveredPubs), channel, c)
						}
					}
				} else {
					c.node.metrics.incRecover(res.Recovered, channel, len(recoveredPubs) > 0, c)
					if res.Recovered {
						c.node.metrics.observeRecoveredPublications(len(recoveredPubs), channel, c)
					}
				}
			} else {
				historyResult, err := c.node.recoverHistory(channel, StreamPosition{Offset: cmdOffset, Epoch: cmdEpoch}, reply.Options.HistoryMetaTTL, reply.Options.HistoryMetaTTLInitial, reply.Options.RecoveryMaxPublicationLimit)
				if err != nil {
					if errors.Is(err, ErrorUnrecoverablePosition) {
						if req.Flag&subscriptionFlagRejectUnrecovered != 0 {
							c.pubSubSync.CancelBuffering(pubSubBuf)
							return errorDisconnectContext(ErrorUnrecoverablePosition, nil)
						}
						// Result contains stream position in case of ErrorUnrecoverablePosition
						// during recovery.
						latestOffset = historyResult.Offset
						latestEpoch = historyResult.Epoch
						res.Recovered = false
						c.node.metrics.incRecover(res.Recovered, channel, false, c)
					} else {
						c.node.logger.log(newErrorLogEntry(err, "error on recover", map[string]any{"channel": channel, "user": c.user, "client": c.uid, "error": err.Error()}))
						return handleErr(err)
					}
				} else {
					latestOffset = historyResult.Offset
					latestEpoch = historyResult.Epoch
					var recovered bool
					recoveredPubs, recovered = isStreamRecovered(historyResult, cmdOffset, cmdEpoch, sub.tagsFilter, sub.serverTagsFilter)
					if !recovered && req.Flag&subscriptionFlagRejectUnrecovered != 0 {
						c.pubSubSync.CancelBuffering(pubSubBuf)
						return errorDisconnectContext(ErrorUnrecoverablePosition, nil)
					}
					res.Recovered = recovered
					// isStreamRecovered marks filtered publications with Time == -1
					// (stripped later by MergePublications). Exclude those markers from
					// the recovery metrics so the recovered-publications histogram and
					// the has-publications flag reflect what is actually delivered.
					realRecovered := 0
					for _, p := range recoveredPubs {
						if p.Time != -1 {
							realRecovered++
						}
					}
					c.node.metrics.incRecover(res.Recovered, channel, realRecovered > 0, c)
					if res.Recovered {
						c.node.metrics.observeRecoveredPublications(realRecovered, channel, c)
					}
				}
			}
		} else {
			streamTop, err := c.node.streamTop(channel, reply.Options.HistoryMetaTTL, reply.Options.HistoryMetaTTLInitial)
			if err != nil {
				c.node.logger.log(newErrorLogEntry(err, "error getting stream state for channel", map[string]any{"channel": channel, "user": c.user, "client": c.uid, "error": err.Error()}))
				return handleErr(err)
			}
			latestOffset = streamTop.Offset
			latestEpoch = streamTop.Epoch
		}

		res.Epoch = latestEpoch
		res.Offset = latestOffset

		bufferedPubs, canMerge := c.pubSubSync.ReadBuffered(pubSubBuf, latestEpoch, latestOffset)
		if isInTest.Load() && strings.HasPrefix(channel, testChannelRecoveryOrderingPrefix) { // Only for tests.
			testSyncPoint(channel)
		}
		if !canMerge {
			// Too many publications came while the client subscribed, or the stream
			// changed its epoch meanwhile: they can't be merged with the history.
			c.pubSubSync.CancelBuffering(pubSubBuf)
			ctx.disconnect = &DisconnectInsufficientState
			return ctx
		}
		var okMerge bool
		recoveredPubs, maxSeenOffset, okMerge = recovery.MergePublications(recoveredPubs, bufferedPubs, latestEpoch, latestOffset)
		if !okMerge {
			c.pubSubSync.CancelBuffering(pubSubBuf)
			ctx.disconnect = &DisconnectInsufficientState
			return ctx
		}
		if latestEpoch == "" && len(bufferedPubs) > 0 {
			// The read knew no epoch (a lagging replica): the merged publications
			// move the position into theirs.
			latestEpoch = c.pubSubSync.CollectedEpoch(pubSubBuf)
			res.Epoch = latestEpoch
		}
		if reply.Options.RecoveryMode == RecoveryModeCache && len(recoveredPubs) > 1 && req.Delta == "" {
			// In RecoveryModeCache case client is only interested in last message. So if delta encoding is
			// not used then we can only send the last publication.
			recoveredPubs = recoveredPubs[len(recoveredPubs)-1:]
		}
	}

	if len(recoveredPubs) > 0 {
		lastPubOffset := recoveredPubs[len(recoveredPubs)-1].Offset
		if lastPubOffset > res.Offset {
			// There can be a case when recovery returned a limited set of publications
			// thus last publication offset will be smaller than history current offset.
			// In this case res.Recovered will be false. So we take a maximum here.
			latestOffset = lastPubOffset
			res.Offset = latestOffset
		}
	}

	if maxSeenOffset > latestOffset {
		// Some entries could be filtered, but it's normal so we put max seen offset as the latest.
		latestOffset = maxSeenOffset
		res.Offset = latestOffset
	}
	if reply.Options.EnablePositioning || reply.Options.EnableRecovery {
		c.node.observeSubscribedPosition(channel, StreamPosition{Offset: latestOffset, Epoch: latestEpoch})
	}

	var channelFlags uint16

	if res.Recovered {
		// Only append recovered publications in case continuity in a channel can be achieved.
		if res.Delta && req.Delta == string(DeltaTypeFossil) {
			res.Publications = c.makeRecoveredPubsDeltaFossil(recoveredPubs)
			// Allow delta for the following real-time publications only if recovered publications
			// were sent: makeRecoveredPubsDeltaFossil sends the first one with full data, which gives
			// the client its base. With nothing recovered the client has no base yet, so the first
			// real-time publication goes with full data and the write path allows delta after it.
			if len(res.Publications) > 0 {
				channelFlags |= flagDeltaAllowed
			}
		} else {
			res.Publications = recoveredPubs
		}
		// In case of successful recovery attach stream offset from request to subscribe response.
		// This simplifies client implementation as it doesn't need to distinguish between cases when
		// subscribe response has recovered publications, or it has no recovered publications.
		// Valid stream position will be then caught up upon processing publications.
		res.Offset = req.Offset
	}
	// WasRecovering reflects whether a recovery attempt was made for this subscription –
	// either requested by the client (req.Recover) or forced by the server in cache recovery
	// mode via SubscribeOptions.AutoCacheRecover. This keeps the documented invariant that
	// Recovered can only be true when WasRecovering is true, and makes a server-forced recovery
	// look the same to the client as a client-initiated one.
	res.WasRecovering = req.Recover || (reply.Options.EnableRecovery && autoCacheRecover)

	// Append publications from subscribe reply (e.g., initial full state).
	if len(reply.Publications) > 0 && len(res.Publications) == 0 {
		// With fossil delta over JSON a client gets publication data as a JSON
		// string, as makeRecoveredPubsDeltaFossil and live publications send it.
		jsonDelta := res.Delta && req.Delta == string(DeltaTypeFossil) && c.transport.Protocol() == ProtocolTypeJSON
		protoPubs := make([]*protocol.Publication, 0, len(reply.Publications))
		for _, pub := range reply.Publications {
			protoPub := pubToProto(pub)
			if jsonDelta {
				protoPub.Data = cfjson.AppendString(nil, convert.BytesToString(pub.Data))
			}
			protoPubs = append(protoPubs, protoPub)
		}
		res.Publications = protoPubs
	}

	if !serverSide {
		// Write subscription reply only if initiated by client.
		protoReply, err := c.getSubscribeCommandReply(res)
		if err != nil {
			c.node.logger.log(newErrorLogEntry(err, "error encoding subscribe", map[string]any{"error": err.Error()}))
			c.pubSubSync.CancelBuffering(pubSubBuf)
			ctx.disconnect = &DisconnectServerError
			return ctx
		}

		// Need to flush data from writer so subscription response is
		// sent before any subscription publication.
		c.writeEncodedCommandReply(channel, protocol.FrameTypeSubscribe, cmd, protoReply, rw)
		defer c.releaseSubscribeCommandReply(protoReply)
		defer c.handleCommandFinished(cmd, protocol.FrameTypeSubscribe, nil, protoReply, started, "")
	}

	channelFlags |= flagSubscribed
	if serverSide {
		channelFlags |= flagServerSide
	}
	if reply.ClientSideRefresh {
		channelFlags |= flagClientSideRefresh
	}
	if reply.Options.EnablePositioning || reply.Options.EnableRecovery {
		channelFlags |= flagPositioning
	}
	if reply.Options.EmitPresence {
		channelFlags |= flagEmitPresence
	}
	if reply.Options.EmitJoinLeave {
		channelFlags |= flagEmitJoinLeave
	}
	if reply.Options.PushJoinLeave {
		channelFlags |= flagPushJoinLeave
	}
	if reply.Options.MapClientPresenceChannel != "" {
		channelFlags |= flagMapClientPresence
	}
	if reply.Options.MapUserPresenceChannel != "" {
		channelFlags |= flagMapUserPresence
	}
	if hasServerTagsFilter {
		channelFlags |= flagServerTagsFilter
	}

	channelContext := ChannelContext{
		info:     reply.Options.ChannelInfo,
		flags:    channelFlags,
		expireAt: reply.Options.ExpireAt,
		streamPosition: StreamPosition{
			Offset: latestOffset,
			Epoch:  latestEpoch,
		},
		metaTTLSeconds:           int64(reply.Options.HistoryMetaTTL.Seconds()),
		metaTTLInitialSeconds:    metaTTLInitialSeconds(reply.Options.HistoryMetaTTLInitial),
		Source:                   reply.Options.Source,
		mapClientPresenceChannel: reply.Options.MapClientPresenceChannel,
		mapUserPresenceChannel:   reply.Options.MapUserPresenceChannel,
		subGen:                   subGen,
	}
	if reply.Options.EnableRecovery || reply.Options.EnablePositioning {
		channelContext.positionCheckTime = time.Now().Unix()
	}
	if reply.Options.EmitJoinLeave || reply.Options.MapClientPresenceChannel != "" {
		// Join and map presence are done after the commit.
		channelContext.joinGate = &joinGate{added: true} // Presence was added before the commit.
	}

	if !serverSide {
		// In case of server-side sub this will be done later by the caller.
		// Same commit as the server-side and map paths. If the client closed
		// mid-subscribe the reservation and hub entry are rolled back and we abort
		// so the caller runs onSubscribeErrorGen.
		subscribingCh, committed := c.commitSubscription(channel, channelContext, reservationChannels)
		if !committed {
			// Client closed mid-subscribe. Drop the recovery/PUB-SUB buffer
			// StartBuffering opened above before aborting, as every other failure
			// path in subscribeCmd does.
			c.pubSubSync.CancelBuffering(pubSubBuf)
			ctx.disconnect = &DisconnectServerError
			return ctx
		}
		if subscribingCh != nil {
			// Release any unsubscribe waiting on this in-flight subscribe. Deferred
			// to subscribeCmd's return (matching the prior behavior); by this point
			// addPresence above has already run, so a woken unsubscribe's
			// removePresence cannot precede this subscribe's presence add. This is
			// our own captured channel — no identity-match is needed, and
			// commitSubscription already cleared subscribingCh in c.channels, so a
			// racing unsubscribe cannot double-close it.
			defer close(subscribingCh)
		}
		// The reply is written, so the publications queued since the sync point
		// can follow it. In case of server side subscription the caller does this.
		if c.pubSubSync.StopBuffering(pubSubBuf, c.writePendingPublication) {
			go c.handleInsufficientState(channel, subGen, false)
		}
	}

	if c.node.logger.enabled(LogLevelDebug) {
		c.node.logger.log(newLogEntry(LogLevelDebug, "client subscribed to channel", map[string]any{"client": c.uid, "user": c.user, "channel": req.Channel}))
	}

	ctx.result = res
	ctx.clientInfo = info
	ctx.channelContext = channelContext
	if serverSide {
		ctx.pubSubBuffer = pubSubBuf
	}
	return ctx
}

func (c *Client) makeRecoveredPubsDeltaFossil(recoveredPubs []*protocol.Publication) []*protocol.Publication {
	if len(recoveredPubs) == 0 {
		return nil
	}
	prevPub := recoveredPubs[0]
	if c.transport.Protocol() == ProtocolTypeJSON {
		// For JSON case we need to use JSON string (js) for data.
		pub := &protocol.Publication{
			Offset: prevPub.Offset,
			Info:   prevPub.Info,
			Tags:   prevPub.Tags,
			Data:   cfjson.AppendString(nil, convert.BytesToString(prevPub.Data)),
			Delta:  false,
		}
		recoveredPubs[0] = pub
	}
	// Probably during recovery we should not make deltas? This is something to investigate, in
	// RecoveryModeCache case this won't be used since there is only one publication max recovered.
	isJSON := c.transport.Protocol() == ProtocolTypeJSON
	for i := 1; i < len(recoveredPubs); i++ {
		pub := recoveredPubs[i]
		// Each recovered publication is the base for the next one, so every
		// payload is scanned at most once across the whole recovery.
		prevUTF8 := lazyutf8.New(prevPub.Data)
		deltaData := createFossilDelta(&prevUTF8, pub.Data, isJSON)
		delta := deltaData != nil
		if !delta {
			deltaData = pub.Data
		}
		if isJSON {
			deltaData = cfjson.AppendString(nil, convert.BytesToString(deltaData))
		}
		deltaPub := &protocol.Publication{
			Offset: pub.Offset,
			Data:   deltaData,
			Info:   pub.Info,
			Tags:   pub.Tags,
			Delta:  delta,
		}
		prevPub = pub
		recoveredPubs[i] = deltaPub
	}
	return recoveredPubs
}

// makeRecoveredMapPubsDeltaFossil is a per-key variant of makeRecoveredPubsDeltaFossil
// for map subscriptions. Live publications use per-key delta (delta from previous state
// value for the same key), so recovery publications must use the same strategy. The
// sequential delta used by makeRecoveredPubsDeltaFossil would produce wrong bases when
// publications for different keys are interleaved.
func (c *Client) makeRecoveredMapPubsDeltaFossil(recoveredPubs []*protocol.Publication) []*protocol.Publication {
	if len(recoveredPubs) == 0 {
		return nil
	}
	isJSON := c.transport.Protocol() == ProtocolTypeJSON
	prevByKey := make(map[string]*protocol.Publication)
	for i, pub := range recoveredPubs {
		key := pub.Key
		if pub.Removed {
			// Removals are not delta-encoded (matches live behavior).
			delete(prevByKey, key)
			if isJSON && len(pub.Data) > 0 {
				recoveredPubs[i] = copyMapPubWithData(pub, cfjson.AppendString(nil, convert.BytesToString(pub.Data)), false) //nolint:gosec // i is from range recoveredPubs
			}
			continue
		}
		prev, hasPrev := prevByKey[key]
		if !hasPrev {
			// First occurrence of this key — send full data.
			prevByKey[key] = pub
			if isJSON {
				recoveredPubs[i] = copyMapPubWithData(pub, cfjson.AppendString(nil, convert.BytesToString(pub.Data)), false)
			}
			continue
		}
		// Subsequent occurrence — compute per-key delta.
		prevUTF8 := lazyutf8.New(prev.Data)
		deltaData := createFossilDelta(&prevUTF8, pub.Data, isJSON)
		delta := deltaData != nil
		if !delta {
			deltaData = pub.Data
		}
		if isJSON {
			deltaData = cfjson.AppendString(nil, convert.BytesToString(deltaData))
		}
		prevByKey[key] = pub
		recoveredPubs[i] = copyMapPubWithData(pub, deltaData, delta)
	}
	return recoveredPubs
}

func copyMapPubWithData(pub *protocol.Publication, data []byte, delta bool) *protocol.Publication {
	return &protocol.Publication{
		Offset:  pub.Offset,
		Data:    data,
		Info:    pub.Info,
		Tags:    pub.Tags,
		Delta:   delta,
		Key:     pub.Key,
		Removed: pub.Removed,
		Score:   pub.Score,
	}
}

func (c *Client) releaseSubscribeCommandReply(reply *protocol.Reply) {
	protocol.ReplyPool.ReleaseSubscribeReply(reply)
}

func (c *Client) getSubscribeCommandReply(res *protocol.SubscribeResult) (*protocol.Reply, error) {
	return protocol.ReplyPool.AcquireSubscribeReply(res), nil
}

// handleInsufficientState tells the client its state in channel ch can't be
// continued. subGen is the generation of the subscription whose state was found
// insufficient: the async unsubscribe is restricted to it, so a fresh
// subscription that replaced it in the meantime is left alone.
func (c *Client) handleInsufficientState(ch string, subGen uint64, serverSide bool) {
	if c.node.config.GetInsufficientStateMaxDelay == nil {
		c.tellInsufficientState(ch, subGen, serverSide)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.insufficientStateLocked(ch, subGen, serverSide)
}

func (c *Client) tellInsufficientState(ch string, subGen uint64, serverSide bool) {
	if c.isAsyncUnsubscribe(serverSide) {
		c.handleAsyncUnsubscribe(ch, subGen, unsubscribeInsufficientState)
	} else {
		c.handleInsufficientStateDisconnect()
	}
}

func (c *Client) isAsyncUnsubscribe(serverSide bool) bool {
	return !serverSide
}

func (c *Client) handleInsufficientStateDisconnect() {
	_ = c.close(DisconnectInsufficientState)
}

// handleAsyncUnsubscribe unsubscribes the client from the channel on the
// server's initiative. A non-zero subGen restricts it to that subscription, see
// unsubscribeWaiting.
func (c *Client) handleAsyncUnsubscribe(ch string, subGen uint64, unsub Unsubscribe) {
	err := c.unsubscribeWaiting(ch, unsub, nil, subscribeInProgressTimeout.get(), true, subGen)
	if err != nil {
		c.node.logger.log(newErrorLogEntry(err, "error async unsubscribing", map[string]any{"channel": ch, "user": c.user, "client": c.uid, "error": err.Error()}))
		_ = c.close(DisconnectServerError)
		return
	}
}

func (c *Client) writePublicationUpdatePosition(
	ch string, pub *protocol.Publication, prep preparedData, sp StreamPosition, maxLagExceeded bool,
	batchConfig ChannelBatchConfig, nowUnix int64,
) error {
	c.mu.Lock()
	data, ok := c.publicationDataUpdatePositionLocked(ch, pub, prep, sp, maxLagExceeded, nowUnix)
	c.mu.Unlock()
	if !ok {
		return nil
	}
	if c.node.logEnabled(LogLevelTrace) {
		c.traceOutPush(&protocol.Push{Channel: ch, Pub: pub})
	}
	return c.writeEncodedPublicationData(data, ch, pub.Key, prep.pubTime, batchConfig)
}

// publicationDataUpdatePositionLocked checks a publication against the
// subscription to ch and advances its position (a publication without offset,
// queued while the client subscribed, has none to advance). It returns the data to write
// to the client, ok is false if nothing must be written. c.mu must be held.
//
// nowUnix is the time the position counts as checked at, read once per broadcast
// rather than per subscriber. Zero means read it here.
func (c *Client) publicationDataUpdatePositionLocked(
	ch string, pub *protocol.Publication, prep preparedData, sp StreamPosition, maxLagExceeded bool,
	nowUnix int64,
) ([]byte, bool) {
	channelContext, ok := c.channels[ch]
	if !ok || !channelHasFlag(channelContext.flags, flagSubscribed) {
		return nil, false
	}
	if c.heldByInsufficientStateLocked(ch, channelContext, pub, sp, maxLagExceeded) {
		return nil, false
	}
	deltaAllowed := channelHasFlag(channelContext.flags, flagDeltaAllowed)
	if pub.Offset == 0 || !channelHasFlag(channelContext.flags, flagPositioning) {
		// Publication without offset (queued while the client subscribed), or
		// with offset, but client does not use positioning.
		if hasFlag(c.transport.DisabledPushFlags(), PushFlagPublication) {
			return nil, false
		}
		if pub.Offset == math.MaxUint64 {
			// This is a special pub to trigger insufficient state. Noop in non-positioning case.
			return nil, false
		}

		// For non-positioning case, if publication should be filtered, skip it
		if prep.wasFiltered && !prep.deltaSub {
			return nil, false
		}

		if prep.deltaSub {
			if deltaAllowed {
				return prep.localDeltaData, true
			}
			channelContext.flags |= flagDeltaAllowed
			c.channels[ch] = channelContext
		}
		return prep.fullData, true
	}
	serverSide := channelHasFlag(channelContext.flags, flagServerSide)
	currentPositionOffset := channelContext.streamPosition.Offset
	nextExpectedOffset := currentPositionOffset + 1
	pubOffset := pub.Offset
	pubEpoch := sp.Epoch
	if maxLagExceeded {
		// PUB/SUB lag is too big.
		if c.node.logger.enabled(LogLevelDebug) {
			c.node.logger.log(newLogEntry(LogLevelDebug, "client insufficient state (lag)", map[string]any{"channel": ch, "user": c.user, "client": c.uid}))
		}
		// Tell client about insufficient state, can reconnect/resubscribe to recover the state.
		subGen := channelContext.subGen
		c.insufficientStateLocked(ch, subGen, serverSide)
		return nil, false
	}
	if pubEpoch != channelContext.streamPosition.Epoch {
		if channelContext.streamPosition.Epoch == "" {
			// Channel subscribed when no data existed (empty epoch) — e.g. due to
			// a lagging read replica that didn't have the meta row yet. The first
			// publication carries the real epoch — adopt it. This avoids a needless
			// re-subscribe and is safe: the only way to have epoch="" is "no data
			// existed at subscribe time", so there is no stale state to protect.
			// Applies to both stream and map subscriptions.
			channelContext.streamPosition.Epoch = pubEpoch
			c.channels[ch] = channelContext
		} else {
			// Real epoch mismatch (e.g. after Clear) — insufficient state.
			if c.node.logger.enabled(LogLevelDebug) {
				c.node.logger.log(newLogEntry(LogLevelDebug, "client insufficient state (epoch)", map[string]any{"channel": ch, "user": c.user, "client": c.uid, "epoch": pubEpoch, "expectedEpoch": channelContext.streamPosition.Epoch}))
			}
			subGen := channelContext.subGen
			c.insufficientStateLocked(ch, subGen, serverSide)
			return nil, false
		}
	}
	if pubOffset > nextExpectedOffset {
		// Missed message detected.
		if c.node.logger.enabled(LogLevelDebug) {
			c.node.logger.log(newLogEntry(LogLevelDebug, "client insufficient state (offset)", map[string]any{"channel": ch, "user": c.user, "client": c.uid, "offset": pubOffset, "expectedOffset": nextExpectedOffset}))
		}
		// Tell client about insufficient state, can reconnect/resubscribe to recover the state.
		subGen := channelContext.subGen
		c.insufficientStateLocked(ch, subGen, serverSide)
		return nil, false
	} else if pubOffset < nextExpectedOffset {
		// Epoch is correct, but due to the lag in PUB/SUB processing we received non-actual update
		// here. Safe to just skip for the subscriber.
		return nil, false
	}
	if nowUnix == 0 {
		nowUnix = time.Now().Unix()
	}
	channelContext.positionCheckTime = nowUnix
	channelContext.streamPosition.Offset = pub.Offset
	if hasFlag(c.transport.DisabledPushFlags(), PushFlagPublication) {
		c.channels[ch] = channelContext
		return nil, false
	}

	// If publication should be filtered, skip sending it but keep the offset updated
	if prep.wasFiltered && !prep.deltaSub {
		c.channels[ch] = channelContext
		return nil, false
	}
	if prep.deltaSub {
		if deltaAllowed {
			c.channels[ch] = channelContext
			return prep.brokerDeltaData, true
		}
		channelContext.flags |= flagDeltaAllowed
	}
	c.channels[ch] = channelContext
	return prep.fullData, true
}

func (c *Client) writePublicationNoDelta(ch string, pub *protocol.Publication, data []byte, sp StreamPosition, batchConfig ChannelBatchConfig) error {
	return c.writePublication(
		ch, pub, preparedData{
			fullData: data, brokerDeltaData: nil, localDeltaData: nil, deltaSub: false, wasFiltered: false,
		},
		sp, false, batchConfig, 0)
}

// writePublication writes a publication broadcast to ch. nowUnix is the broadcast
// time (see publicationDataUpdatePositionLocked), zero if the caller has none.
func (c *Client) writePublication(ch string, pub *protocol.Publication, prep preparedData, sp StreamPosition, maxLagExceeded bool, batchConfig ChannelBatchConfig, nowUnix int64) error {
	if c.pubSubSync.Buffering() {
		// The client may be subscribing to ch: the publication goes to its recovery
		// buffer, or is queued until the subscription's result is written (or, without
		// offset, dropped before the sync point).
		syncPub := pub
		if prep.wasFiltered {
			syncPub = prep.filteredPub
		}
		if c.pubSubSync.SyncPublication(ch, syncPub, sp.Epoch, len(prep.fullData), pendingPublication{
			channel: ch, pub: pub, prep: prep, sp: sp, maxLagExceeded: maxLagExceeded, batchConfig: batchConfig, nowUnix: nowUnix,
		}, c.node.config.ClientQueueMaxSize) {
			return nil
		}
	}
	if pub.Offset == 0 {
		return c.writeOffsetlessPublication(ch, pub, prep, batchConfig)
	}
	_ = c.writePublicationUpdatePosition(ch, pub, prep, sp, maxLagExceeded, batchConfig, nowUnix)
	return nil
}

// writeOffsetlessPublication writes a publication without offset: there is no
// position to check or update.
func (c *Client) writeOffsetlessPublication(ch string, pub *protocol.Publication, prep preparedData, batchConfig ChannelBatchConfig) error {
	if hasFlag(c.transport.DisabledPushFlags(), PushFlagPublication) {
		return nil
	}

	// For publications without offset, if filtering is needed, we can skip them
	// early since there's no position tracking to maintain.
	if prep.wasFiltered && !prep.deltaSub {
		return nil
	}

	// The client is in the hub from addSubscription on, but subscribed only once the
	// subscription is committed. A subscribe attempt which fails after
	// addSubscription cancels its buffer before it leaves the hub: without this
	// check its publications would reach the client meanwhile.
	c.mu.RLock()
	channelContext, ok := c.channels[ch]
	c.mu.RUnlock()
	if !ok || !channelHasFlag(channelContext.flags, flagSubscribed) || channelHasFlag(channelContext.flags, flagInsufficientState) {
		return nil
	}

	if prep.deltaSub {
		// For this path (no Offset) delta may come from channel medium layer, so that we can use it
		// here if allowed for the connection.
		deltaAllowed := channelHasFlag(channelContext.flags, flagDeltaAllowed)
		if deltaAllowed {
			if c.node.logEnabled(LogLevelTrace) {
				c.traceOutPush(&protocol.Push{Channel: ch, Pub: pub})
			}
			return c.writeEncodedPublicationData(prep.localDeltaData, ch, pub.Key, prep.pubTime, batchConfig)
		}
		// Set flagDeltaAllowed so subsequent pubs use delta.
		c.mu.Lock()
		if chCtx, chCtxOK := c.channels[ch]; chCtxOK {
			chCtx.flags |= flagDeltaAllowed
			c.channels[ch] = chCtx
		}
		c.mu.Unlock()
	}

	if c.node.logEnabled(LogLevelTrace) {
		c.traceOutPush(&protocol.Push{Channel: ch, Pub: pub})
	}
	return c.writeEncodedPublicationData(prep.fullData, ch, pub.Key, prep.pubTime, batchConfig)
}

// pendingPublication is a publication queued between the sync point of a
// subscription and StopBuffering, with what writing it needs.
type pendingPublication struct {
	channel        string
	pub            *protocol.Publication
	prep           preparedData
	sp             StreamPosition
	maxLagExceeded bool
	batchConfig    ChannelBatchConfig
	// nowUnix is the broadcast time: written later, the position counts as
	// checked a bit earlier than it was, which only brings the next check closer.
	nowUnix int64
	// joinLeave is the frame type of a queued join or leave (its encoded push
	// in prep.fullData): the client's own join (syncOwnJoin), or a join or
	// leave of a committed subscription which still buffers
	// (syncCommittedJoinLeave). Zero for a publication.
	joinLeave protocol.FrameType
	// ownJoin marks the client's own join (syncOwnJoin), which an own leave of
	// an earlier subscription drops (dropStaleOwnJoins).
	ownJoin bool
	// subGen is the subscription a join or leave queued by
	// syncCommittedJoinLeave was checked for: written only to it. Zero for the
	// client's own join, queued before its subscription is committed.
	subGen uint64
}

// writePendingPublication checks and writes a queued publication under c.mu. The
// subscription is committed already, so an unsubscribe of it does not wait for
// StopBuffering: it removes the subscription under c.mu and then writes its reply
// or push. The publication is written either before that or not at all, never
// after the unsubscribe or, as a duplicate, after the result of a resubscribe.
// Broadcasts get the same order from the hub shard lock.
func (c *Client) writePendingPublication(q pendingPublication) {
	if q.joinLeave != 0 {
		c.writePendingJoinLeave(q)
		return
	}
	c.mu.Lock()
	data, ok := c.publicationDataUpdatePositionLocked(q.channel, q.pub, q.prep, q.sp, q.maxLagExceeded, q.nowUnix)
	if ok {
		_ = c.writeEncodedPublicationData(data, q.channel, q.pub.Key, q.prep.pubTime, q.batchConfig)
	}
	c.mu.Unlock()
	if ok && c.node.logEnabled(LogLevelTrace) {
		c.traceOutPush(&protocol.Push{Channel: q.channel, Pub: q.pub})
	}
}

// pendingPublicationKey returns the map key a queued publication is the latest
// value of, for StartQueueingLatest. Joins and leaves have none.
func pendingPublicationKey(q pendingPublication) (string, bool) {
	if q.joinLeave != 0 || q.pub == nil {
		return "", false
	}
	return q.pub.Key, q.pub.Key != ""
}

// pendingPublicationFiltered reports whether the subscriber's tags filter drops a
// publication, which a subscription without positioning then has no use for.
func pendingPublicationFiltered(q pendingPublication) bool {
	return q.prep.wasFiltered && !q.prep.deltaSub
}

// writePendingJoinLeave writes a queued join or leave (syncOwnJoin,
// syncCommittedJoinLeave) under c.mu, as writePendingPublication: before an
// unsubscribe of the subscription or not at all, and one checked for a
// subscription only to that subscription, not to a later one of the channel
// whose buffer it got into.
func (c *Client) writePendingJoinLeave(q pendingPublication) {
	c.mu.Lock()
	channelContext, ok := c.channels[q.channel]
	if ok && channelHasFlag(channelContext.flags, flagSubscribed) && channelHasFlag(channelContext.flags, flagPushJoinLeave) &&
		(q.subGen == 0 || q.subGen == channelContext.subGen) {
		_ = c.writeEncodedPushData(q.prep.fullData, q.channel, "", q.joinLeave, q.batchConfig)
	}
	c.mu.Unlock()
}

// syncOwnJoin queues the client's own join for a channel it is subscribing
// to, so that it comes after the subscribe result (see PubSubSync.SyncItem):
// the presence add publishes it before the reply, when the subscription is not
// committed yet. Joins and leaves of other clients which come then are dropped,
// as before the subscription. Reports whether the join was taken.
func (c *Client) syncOwnJoin(ch string, join *protocol.Join, data []byte, batchConfig ChannelBatchConfig) bool {
	if !c.pubSubSync.Buffering() || join.Info == nil || join.Info.Client != c.uid {
		return false
	}
	return c.pubSubSync.SyncItem(ch, len(data), pendingPublication{
		channel: ch, prep: preparedData{fullData: data}, batchConfig: batchConfig, joinLeave: protocol.FrameTypePushJoin, ownJoin: true,
	}, c.node.config.ClientQueueMaxSize)
}

// dropStaleOwnJoins drops the client's own joins queued by syncOwnJoin when
// its own leave comes while it subscribes to the channel again: the leave is
// of an earlier subscription (the new one is not done subscribing, so it
// cannot be unsubscribed yet), and so are joins queued before it, as a
// channel's join and leave messages come in the order they were published,
// and the new subscription's join is published after the earlier one's leave
// (a resubscribe waits for the pending leave; if that wait times out the old
// entry is usually still there and the add publishes no join). Without it a join of the earlier subscription, delayed
// in PUB/SUB, would come after the new subscription's result, then its own
// join: two joins without a leave between (the leave is dropped, the
// subscription not being committed). A join StopBuffering already writes is
// not dropped.
func (c *Client) dropStaleOwnJoins(ch string, leave *protocol.Leave) {
	if !c.pubSubSync.Buffering() || leave.Info == nil || leave.Info.Client != c.uid {
		return
	}
	c.pubSubSync.DropItems(ch, func(q pendingPublication) bool {
		return q.ownJoin
	}, func(q pendingPublication) int {
		return len(q.prep.fullData)
	}, c.node.config.ClientQueueMaxSize)
}

// syncCommittedJoinLeave queues a join or leave of a committed subscription
// which still buffers, to be written by StopBuffering in order with the
// publications queued there (see PubSubSync.SyncItem). A map subscription is
// committed before its reply is written: written at once, a join or leave
// coming then would go before the subscription's result. Reports whether it
// was queued; when the channel does not buffer the caller writes it. subGen
// is the subscription the caller checked: the item is written only to it.
// Like any queued item it is delivered at most once: one over
// ClientQueueMaxSize is dropped.
func (c *Client) syncCommittedJoinLeave(ch string, subGen uint64, data []byte, batchConfig ChannelBatchConfig, frameType protocol.FrameType) bool {
	if !c.pubSubSync.Buffering() {
		return false
	}
	return c.pubSubSync.SyncItem(ch, len(data), pendingPublication{
		channel: ch, prep: preparedData{fullData: data}, batchConfig: batchConfig, joinLeave: frameType, subGen: subGen,
	}, c.node.config.ClientQueueMaxSize)
}

func (c *Client) writeJoin(ch string, join *protocol.Join, data []byte, batchConfig ChannelBatchConfig) error {
	if c.node.logEnabled(LogLevelTrace) {
		c.traceOutPush(&protocol.Push{Channel: ch, Join: join})
	}
	if hasFlag(c.transport.DisabledPushFlags(), PushFlagJoin) {
		return nil
	}
	if c.syncOwnJoin(ch, join, data, batchConfig) {
		return nil
	}
	c.mu.RLock()
	channelContext, ok := c.channels[ch]
	if !ok || !channelHasFlag(channelContext.flags, flagSubscribed) {
		c.mu.RUnlock()
		return nil
	}
	if !channelHasFlag(channelContext.flags, flagPushJoinLeave) {
		c.mu.RUnlock()
		return nil
	}
	subGen := channelContext.subGen
	c.mu.RUnlock()
	if c.syncCommittedJoinLeave(ch, subGen, data, batchConfig, protocol.FrameTypePushJoin) {
		return nil
	}
	return c.writeEncodedPushData(data, ch, "", protocol.FrameTypePushJoin, batchConfig)
}

func (c *Client) writeLeave(ch string, leave *protocol.Leave, data []byte, batchConfig ChannelBatchConfig) error {
	if c.node.logEnabled(LogLevelTrace) {
		c.traceOutPush(&protocol.Push{Channel: ch, Leave: leave})
	}
	c.dropStaleOwnJoins(ch, leave)
	if hasFlag(c.transport.DisabledPushFlags(), PushFlagLeave) {
		return nil
	}
	c.mu.RLock()
	channelContext, ok := c.channels[ch]
	if !ok || !channelHasFlag(channelContext.flags, flagSubscribed) {
		c.mu.RUnlock()
		return nil
	}
	if !channelHasFlag(channelContext.flags, flagPushJoinLeave) {
		c.mu.RUnlock()
		return nil
	}
	subGen := channelContext.subGen
	c.mu.RUnlock()
	if c.syncCommittedJoinLeave(ch, subGen, data, batchConfig, protocol.FrameTypePushLeave) {
		return nil
	}
	return c.writeEncodedPushData(data, ch, "", protocol.FrameTypePushLeave, batchConfig)
}

// Lock must not be held.
func (c *Client) unsubscribe(channel string, unsubscribe Unsubscribe, disconnect *Disconnect) error {
	return c.unsubscribeWaiting(channel, unsubscribe, disconnect, subscribeInProgressTimeout.get(), false, 0)
}

// subscribeInProgressTimeout bounds how long an unsubscribe waits for a
// subscribe to the channel in progress.
var subscribeInProgressTimeout = newWaitTimeout(5 * time.Second)

// closeSubscribesTimeout bounds how long close() waits for all subscribes in
// progress together (regular, shared poll and map ones), each of them for up to
// subscribeInProgressTimeout.
var closeSubscribesTimeout = newWaitTimeout(10 * time.Second)

// waitOtherUnsubscribe is called by a client unsubscribe which found nothing
// to remove: another unsubscribe may have removed the subscription, so the
// reply waits for its leave and unsubscribe push (see addPendingLeaveLocked).
// Otherwise the client could subscribe again and get the push of the previous
// subscription after the new one's reply.
func (c *Client) waitOtherUnsubscribe(channel string, unsubscribe Unsubscribe, disconnect *Disconnect, timeout time.Duration) {
	if disconnect != nil || unsubscribe.Code != UnsubscribeCodeClient {
		return
	}
	c.waitUntil(func() bool {
		return c.tracking == nil || !c.tracking.channelLeaves.has(channel)
	}, timeout)
}

// unsubscribeWaiting is unsubscribe waiting at most maxWaitTimeout for a
// subscribe to the channel in progress. With push, a server-side unsubscribe
// also sends the unsubscribe push when it removed something: a new subscribe to
// the channel waits for it (see addPendingLeaveLocked), so the push can't come
// after that subscribe's reply.
//
// A non-zero subGen restricts the unsubscribe to that subscription: it does
// nothing if the channel holds another one, e.g. a resubscribe came after the
// check which decided to unsubscribe.
func (c *Client) unsubscribeWaiting(channel string, unsubscribe Unsubscribe, disconnect *Disconnect, maxWaitTimeout time.Duration, push bool, subGen uint64) error {
	// A map subscribe of the channel may be in SubscribeHandler, holding no
	// reservation the unsubscribe could remove yet. Wait for it, like for a
	// regular subscribe in progress below.
	c.waitChannelMapSubscribePending(channel, maxWaitTimeout)

	c.mu.RLock()
	chCtx, ok := c.channels[channel]
	subscribingCh := chCtx.subscribingCh
	// Identity of the subscription this unsubscribe targets. subGen is stable from
	// reservation through finalize, so we can tear down exactly this subscription
	// and never a fresh one that a concurrent subscribe installed in the meantime.
	targetSubGen := chCtx.subGen
	isSubscribed := channelHasFlag(chCtx.flags, flagSubscribed)
	serverSide := channelHasFlag(chCtx.flags, flagServerSide)
	// Also check for in-progress map subscriptions.
	keyedState, hasKeyedState := c.mapSubscribing[channel]
	var mapSubscribingCh chan struct{}
	if hasKeyedState {
		mapSubscribingCh = keyedState.subscribingCh
		if !ok {
			// The subscription is a map sub still loading (in mapSubscribing, not
			// yet in c.channels). It will finalize into c.channels carrying this
			// reservation's generation, so target that: after the wait below the
			// delete matches the live entry, and a fresh map resubscribe with a
			// different generation is left untouched.
			targetSubGen = keyedState.subGen
		}
	}
	if subGen != 0 && targetSubGen != subGen {
		c.mu.RUnlock()
		return nil
	}
	// A map subscribe request in progress holds the channel's pagination lock,
	// also after its go-live commit moved the channel into c.channels.
	_, paginating := c.mapPaginationLocks[channel]
	paginating = paginating || c.keyedTracks[channel] > 0
	c.mu.RUnlock()

	// If channel is not in channels map, check if it's only in mapSubscribing.
	if !ok && !hasKeyedState {
		c.waitOtherUnsubscribe(channel, unsubscribe, disconnect, maxWaitTimeout)
		return nil
	}

	// Wait for normal subscription in progress.
	if ok && !serverSide && !isSubscribed && subscribingCh != nil {
		// If client is not yet subscribed on a client-side channel, and subscribe
		// command is in progress - we need to wait for it to finish before proceeding.
		// We hang no longer than maxWaitTimeout here, if timeout happens - it's a signal
		// of server malfunction since long subscribes should not happen. In this case,
		// we disconnect client to let it re-init the state from scratch.
		tm := timers.AcquireTimer(maxWaitTimeout)
		select {
		case <-subscribingCh:
			timers.ReleaseTimer(tm)
			c.mu.RLock()
			chCtx, ok = c.channels[channel]
			c.mu.RUnlock()
			// Keep the original targetSubGen: subGen is stable from reservation
			// through finalize, so our target still identifies the same subscription
			// once it finalizes. If instead a fresh subscribe reserved the channel
			// after ours was removed, its generation differs and we must not adopt
			// it as our target and tear it down.
			if !ok {
				// Another unsubscribe removed it meanwhile.
				c.waitOtherUnsubscribe(channel, unsubscribe, disconnect, maxWaitTimeout)
				return nil
			}
		case <-tm.C:
			timers.ReleaseTimer(tm)
			c.mu.Lock()
			currentChCtx, ok := c.channels[channel]
			if ok && currentChCtx.subscribingCh != nil {
				close(currentChCtx.subscribingCh)
				currentChCtx.subscribingCh = nil
				c.channels[channel] = currentChCtx
			}
			c.mu.Unlock()
			go func() {
				_ = c.close(DisconnectServerError)
			}()
			c.node.logger.log(newLogEntry(LogLevelInfo, "timeout waiting for subscribe to finish", map[string]any{"channel": channel, "user": c.user, "client": c.uid}))
			return nil
		}
	}

	// Wait for a map subscribe in progress. A state or stream page, or the
	// go-live transition, hold the channel's pagination lock until their reply,
	// the buffered publications and presence are written (a go-live commit moves
	// the channel into c.channels before that, so neither the loading reservation
	// nor the subscription tells whether it is done).
	//
	// A client unsubscribe (and a disconnect) waits only for such a request:
	// between pages the loading reservation is removed right away below. Waiting
	// for the whole load would stall until the timeout, as the client can't send
	// its next page while its commands wait for this unsubscribe. A server
	// unsubscribe waits for the whole load instead: the client's next page may
	// already be on its way, and must find the load (a stream or live request
	// without one would subscribe anew).
	if (hasKeyedState && mapSubscribingCh != nil) || paginating {
		wholeLoad := disconnect == nil && unsubscribe.Code != UnsubscribeCodeClient
		settled := c.waitUntil(func() bool {
			state, exists := c.mapSubscribing[channel]
			if hasKeyedState && exists && state != keyedState {
				// A fresh subscribe replaced the reservation this unsubscribe targets.
				return true
			}
			if _, paginating := c.mapPaginationLocks[channel]; paginating || c.keyedTracks[channel] > 0 {
				return false
			}
			return !wholeLoad || !hasKeyedState || !exists
		}, maxWaitTimeout)
		if settled {
			c.mu.RLock()
			chCtx, ok = c.channels[channel]
			state, exists := c.mapSubscribing[channel]
			loading := exists && state == keyedState
			c.mu.RUnlock()
			if !ok && !loading {
				// Another unsubscribe may have removed it meanwhile.
				c.waitOtherUnsubscribe(channel, unsubscribe, disconnect, maxWaitTimeout)
				return nil
			}
		} else {
			// Identity-match: only close/delete if the entry still corresponds to
			// the *mapSubscribeState we were waiting on. A fresh resubscribe may
			// have replaced it between the RUnlock and this Lock — clobbering
			// that fresh entry would leak its subscribingCh waiters.
			c.mu.Lock()
			removedState := false
			var removedJoin *mapLoadJoin
			if state, exists := c.mapSubscribing[channel]; exists && state == keyedState {
				removedJoin = state.join
				if state.subscribingCh != nil {
					close(state.subscribingCh)
				}
				delete(c.mapSubscribing, channel)
				removedState = true
				c.addAttemptEndLocked(channel)
			}
			current, committed := c.channels[channel]
			c.mu.Unlock()
			if removedState {
				c.leaveStreamlessMap(channel, removedJoin)
				c.endSubscribeAttempt(channel, &unsubscribe, disconnect)
			}
			c.node.logger.log(newLogEntry(LogLevelInfo, "timeout waiting for keyed subscribe to finish", map[string]any{"channel": channel, "user": c.user, "client": c.uid}))
			if disconnect == nil || !committed || current.subGen != targetSubGen {
				go func() {
					_ = c.close(DisconnectServerError)
				}()
				return nil
			}
			// close() waited for a go-live which committed the subscription but
			// still adds presence or publishes join: nothing would remove the
			// subscription after close() moves on, so remove it below. Its presence
			// removal and leave come after the go-live's, see joinGate.
			chCtx = current
		}
	}

	if f := testBeforeUnsubscribeRemoval.Load(); f != nil {
		(*f)(channel)
	}
	c.mu.Lock()
	// A shared poll track may have committed its keys since the snapshot: it must
	// join the keyed hub and write its reply before the removal below, see
	// startKeyedTrackLocked. Checked here, in the removal's critical section, so
	// no track commits between the check and the removal.
	var trackDeadline time.Time
	for c.keyedTracks[channel] > 0 {
		if trackDeadline.IsZero() {
			trackDeadline = time.Now().Add(maxWaitTimeout)
		} else if !time.Now().Before(trackDeadline) {
			c.node.logger.log(newLogEntry(LogLevelInfo, "timeout waiting for shared poll track to finish", map[string]any{"channel": channel, "user": c.user, "client": c.uid}))
			break
		}
		c.mu.Unlock()
		c.waitUntil(func() bool { return c.keyedTracks[channel] == 0 }, time.Until(trackDeadline))
		c.mu.Lock()
	}
	// Clean up normal subscription. Identity-match on subGen (mirrors the
	// mapSubscribing cleanup below): only tear down the entry if it is still the
	// subscription this unsubscribe targeted. A concurrent subscribe may have
	// removed our target and installed a fresh reservation with a newer generation
	// between the wait above and this lock — deleting that would strand it in
	// c.channels with no hub routing (and, for a gen-0 reservation, unconditionally
	// remove its hub entry).
	removedNow := false
	// endedAttempt is set when the removed entry is a subscribe attempt allowed by
	// SubscribeHandler which did not become a subscription yet.
	endedAttempt := false
	var removedSubGen uint64
	if currentChCtx, exists := c.channels[channel]; exists && currentChCtx.subGen == targetSubGen {
		if currentChCtx.subscribingCh != nil {
			close(currentChCtx.subscribingCh)
		}
		// Hub removal only affects this generation — a concurrent resubscribe has a
		// newer generation and must not be torn down by this unsubscribe.
		removedSubGen = currentChCtx.subGen
		delete(c.channels, channel)
		removedNow = true
		// Describe what is actually removed: the snapshot taken before the wait
		// may predate the commit of this same subscription.
		chCtx = currentChCtx
		endedAttempt = chCtx.subscribeAllowed && !channelHasFlag(chCtx.flags, flagSubscribed)
	}
	// Clean up map subscribing state. Identity-match against the snapshot so we
	// don't close a fresh entry installed by a concurrent resubscribe.
	removedMapLoad := false
	var removedJoin *mapLoadJoin
	if hasKeyedState {
		if state, exists := c.mapSubscribing[channel]; exists && state == keyedState {
			if state.subscribingCh != nil {
				close(state.subscribingCh)
			}
			delete(c.mapSubscribing, channel)
			removedNow = true
			endedAttempt = true
			removedMapLoad = true
			removedSubGen = state.subGen
			removedJoin = state.join
		}
	}
	// The push goes only to a client which knows about the subscription: it got
	// the subscribe result, or the replies of a map subscribe loading. A
	// reservation is removed without its subscribe having written a result when
	// a wait for the subscribe timed out (the client is being disconnected then):
	// the subscribe fails, nothing of the channel may come before its result.
	pushUnsubscribe := push && (removedMapLoad || channelHasFlag(chCtx.flags, flagSubscribed))
	// The channel's batch writer is removed again below: a new subscribe to the
	// channel waits for that too, or it would lose its own writer.
	removesWriter := disconnect == nil && c.perChannelWriter != nil
	if removedNow && removesWriter {
		c.perChannelWriter.delWriter(channel, false)
	}
	// Remove presence, run map cleanup and publish leave below, unless the
	// subscribe still has to add presence and publish join (it does this after
	// them then, see joinGate) or the presence tick may still add presence (it
	// does this after its adds, see handOverLeaveToTickLocked).
	leaveNow := false
	if removedNow {
		// For the UnsubscribeHandler call below, or for endSubscribeAttempt. A
		// server unsubscribe of a live subscription is tracked as an attempt end
		// too, so the next SubscribeHandler of the channel waits for its
		// UnsubscribeHandler call (the client may subscribe again as soon as it
		// gets the push). A client unsubscribe makes that call before its reply.
		if endedAttempt || push {
			c.addAttemptEndLocked(channel)
		} else {
			c.addPendingUnsubscribeLocked()
		}
		if channelHasFlag(chCtx.flags, flagSubscribed) {
			leaveNow = chCtx.joinGate.leave()
			if !leaveNow || hasPresenceOrLeave(chCtx.flags) {
				// Done here, by the subscribe or by the presence tick, a new
				// subscribe to the channel must not go live before them.
				c.addPendingLeaveLocked(channel)
			}
			if leaveNow && c.handOverLeaveToTickLocked(channel, chCtx) {
				leaveNow = false
			}
		}
		if push || removesWriter {
			c.addPendingLeaveLocked(channel)
		}
	}
	c.mu.Unlock()

	// Multiple goroutines can reach this point for the same channel — e.g. the
	// presence ticker spawns a fresh handleAsyncUnsubscribe goroutine on every
	// tick until the channel is actually removed, and ticks can overlap if the
	// first goroutine is still blocked on a network call or the write lock.
	// Each goroutine captured its own chCtx snapshot under RLock and would
	// otherwise re-run presence/leave/removeSubscription/unsubscribeHandler
	// (which double-fires user callbacks and panics on patterns like a single
	// `close(doneCh)` in OnUnsubscribe). Only the goroutine that won the delete
	// race owns the cleanup; the rest exit here.
	if !removedNow {
		c.waitOtherUnsubscribe(channel, unsubscribe, disconnect, maxWaitTimeout)
		return nil
	}
	if removedJoin != nil {
		c.pubSubSync.CancelBuffering(removedJoin.buf)
	}
	if endedAttempt {
		c.endSubscribeAttempt(channel, &unsubscribe, disconnect)
	} else if push {
		defer c.finishAttemptEnd(channel)
	} else {
		defer c.finishPendingUnsubscribe()
	}

	if leaveNow {
		c.removePresenceAndLeave(channel, chCtx)
		if hasPresenceOrLeave(chCtx.flags) {
			c.finishPendingLeave(channel)
		}
	}

	// Clean up keyed subscription state (shared poll).
	if channelHasFlag(chCtx.flags, flagKeyed) {
		c.cleanupKeyed(channel)
	}

	err := c.node.removeSubscription(channel, c, removedSubGen)
	if removesWriter {
		// A broadcast between the removal from c.channels and from the hub could
		// create the channel's writer again: drop it before the unsubscribe push,
		// its publications belong to the removed subscription.
		c.perChannelWriter.delWriter(channel, false)
	}
	if push {
		if err == nil && pushUnsubscribe {
			_ = c.sendUnsubscribe(channel, unsubscribe)
		}
	}
	if push || removesWriter {
		c.finishPendingLeave(channel)
	}
	if err != nil {
		c.node.logger.log(newErrorLogEntry(err, "error removing subscription", map[string]any{"channel": channel, "user": c.user, "client": c.uid, "error": err.Error()}))
		return err
	}

	if channelHasFlag(chCtx.flags, flagSubscribed) {
		if c.eventHub.unsubscribeHandler != nil {
			c.eventHub.unsubscribeHandler(UnsubscribeEvent{
				Channel: channel,
				// Recomputed from the post-wait context: the pre-wait `serverSide`
				// snapshot may come from a reservation with flags==0 that finalized
				// into a server-side subscription while the wait gate was blocked —
				// the event must describe the subscription actually torn down.
				ServerSide:  channelHasFlag(chCtx.flags, flagServerSide),
				Unsubscribe: unsubscribe,
				Disconnect:  disconnect,
				Subscribed:  true,
			})
		}
	}

	if c.node.logger.enabled(LogLevelDebug) {
		c.node.logger.log(newLogEntry(LogLevelDebug, "client unsubscribed from channel", map[string]any{"channel": channel, "user": c.user, "client": c.uid}))
	}

	return nil
}

func (c *Client) logDisconnectBadRequest(message string) error {
	c.node.logger.log(newLogEntry(LogLevelInfo, message, map[string]any{"user": c.user, "client": c.uid}))
	return DisconnectBadRequest
}

func (c *Client) logWriteInternalErrorFlush(ch string, frameType protocol.FrameType, cmd *protocol.Command, err error, message string, started time.Time, rw *replyWriter) {
	defer func() {
		c.node.metrics.observeCommandDuration(frameType, time.Since(started), ch, c)
	}()
	var clientErr *Error
	if errors.As(err, &clientErr) {
		errorReply := &protocol.Reply{Error: clientErr.toProto()}
		c.writeError(ch, frameType, cmd, errorReply, rw)
		return
	}
	c.node.logger.log(newErrorLogEntry(err, message, map[string]any{"error": err.Error()}))

	errorReply := &protocol.Reply{Error: ErrorInternal.toProto()}
	c.writeError(ch, frameType, cmd, errorReply, rw)
	if c.node.clientEvents.commandProcessedHandler != nil {
		event := newCommandProcessedEvent(cmd, nil, errorReply, started)
		c.issueCommandProcessedEvent(event)
	}
}

func toClientErr(err error) *Error {
	var clientErr *Error
	if errors.As(err, &clientErr) {
		return clientErr
	}
	return ErrorInternal
}

func disconnectFromError(err error) (*Disconnect, bool) {
	var disconnect *Disconnect
	if errors.As(err, &disconnect) {
		return disconnect, true
	}
	var disconnectValue Disconnect
	if errors.As(err, &disconnectValue) {
		return &disconnectValue, true
	}
	return nil, false
}

// logInvalidServerTagsFilter logs a server tags filter given by the application
// which is not valid: the subscription is refused (or its refresh fails), as
// matching publications against it is impossible.
func (c *Client) logInvalidServerTagsFilter(channel string, err error) {
	c.node.logger.log(newLogEntry(LogLevelError, "invalid server tags filter", map[string]any{"channel": channel, "user": c.user, "client": c.uid, "error": err.Error()}))
}
