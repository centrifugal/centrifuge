package centrifuge

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/centrifugal/centrifuge/internal/redispartition"
	"github.com/centrifugal/protocol"
	"github.com/redis/rueidis"
)

// RedisPresenceManager publishes join/leave from its presence scripts and
// receives them over its own PUB/SUB, on the shared loop (runPubSubLoop), the
// same way RedisBroker does for publications:
//
//   - standalone Redis and Redis Cluster without sharded PUB/SUB: PUBLISH, to
//     a channel named after the channel. In a cluster it reaches subscribers on
//     every node over the cluster bus.
//   - Redis Cluster with NumShardedPubSubPartitions: SPUBLISH, to a channel
//     with the partition hash tag, which the presence keys carry too, so the
//     script publishing it runs in its slot. One PUB/SUB connection per
//     partition (and subscribe shard), as in RedisBroker.
const (
	redisPresenceEventPrefix  = ".presence.event."
	redisPresenceShardChannel = ".presence.shard"
)

// A join/leave message is one type byte and the protobuf ClientInfo. The
// channel carries nothing else, so no other framing is needed. Batched
// messages, if they come, get their own type bytes.
const (
	presenceJoinMessage  byte = 'j'
	presenceLeaveMessage byte = 'l'
)

// presencePubSubShard is the PUB/SUB state of one Redis shard, as
// shardWrapper is for RedisBroker.
type presencePubSubShard struct {
	shard        *RedisShard
	subClientsMu sync.Mutex
	// subClients is [partitions (1 without sharded PUB/SUB)][numSubscribeShards],
	// indexed through pubSubRunner.subClientsIndex.
	subClients [][]rueidis.DedicatedClient
	// subscribed holds the channels Subscribe added and no Unsubscribe or
	// failed subscribe removed: what a PUB/SUB reconnect resubscribes.
	// Guarded by subClientsMu.
	subscribed          map[string]struct{}
	pubSubStartChannels [][]*pubSubStart
	logFields           map[string]any
	pubSubRunner        presencePubSubRunner
}

// presencePubSubRunner abstracts the subscriber-side PUB/SUB strategy, as
// brokerPubSubRunner does for RedisBroker: init from NewRedisPresenceManager
// (no goroutines), run from RegisterEventHandler (starts the loops, readiness
// through pubSubStartChannels), subClientsIndex maps a partition to the first
// index of subClients.
type presencePubSubRunner interface {
	init(s *presencePubSubShard, shard *RedisShard) error
	run(s *presencePubSubShard, h PresenceEventHandler) error
	subClientsIndex(partition int) int
}

// newPresencePubSubRunnerHook is an optional package-private hook to install
// an alternative PUB/SUB runner (node-grouped), see newBrokerPubSubRunnerHook.
var newPresencePubSubRunnerHook func(m *RedisPresenceManager, shard *RedisShard) presencePubSubRunner

func (m *RedisPresenceManager) initPubSub() error {
	c := &m.config
	if c.numSubscribeShards == 0 {
		c.numSubscribeShards = 1
	}
	if c.numResubscribeShards == 0 {
		c.numResubscribeShards = 16
	}
	if c.numPubSubProcessors == 0 {
		c.numPubSubProcessors = runtime.NumCPU() / c.numSubscribeShards
		if c.NumShardedPubSubPartitions > 0 {
			c.numPubSubProcessors /= c.NumShardedPubSubPartitions
		}
		c.numPubSubProcessors = max(c.numPubSubProcessors, 1)
	}
	c.pubSubProbeInterval = normalizePubSubProbeInterval(c.pubSubProbeInterval)
	if c.UsePrecomputedPartitionTags {
		if c.NumShardedPubSubPartitions <= 0 {
			return errors.New("presence: UsePrecomputedPartitionTags requires NumShardedPubSubPartitions > 0")
		}
		tags, err := redispartition.FindTags(c.NumShardedPubSubPartitions)
		if err != nil {
			return fmt.Errorf("presence: %w", err)
		}
		m.partitionTags = tags
	}
	if c.SubscribeOnReplica {
		for i, s := range c.Shards {
			if s.replicaClient == nil {
				return fmt.Errorf("presence: SubscribeOnReplica enabled but no replica client initialized in shard[%d] (ReplicaClientEnabled option)", i)
			}
		}
	}
	m.eventPrefix = c.Prefix + redisPresenceEventPrefix
	m.shardChannel = c.Prefix + redisPresenceShardChannel
	m.pubSubBudget = newPubSubBudget(c.PubSubQueueMaxSize)
	m.closeCh = make(chan struct{})
	m.pubSubShards = make([]*presencePubSubShard, 0, len(m.shards))
	for _, s := range m.shards {
		if !s.isCluster && c.NumShardedPubSubPartitions > 0 {
			return errors.New("presence: can use sharded PUB/SUB feature (non-zero number of pub/sub partitions) only with Redis Cluster")
		}
		logFields := map[string]any{"shard": s.string(), "presence_manager": true}
		if c.Name != "" {
			logFields["broker_name"] = c.Name
		}
		ps := &presencePubSubShard{shard: s, subscribed: map[string]struct{}{}, logFields: logFields}
		if newPresencePubSubRunnerHook != nil {
			ps.pubSubRunner = newPresencePubSubRunnerHook(m, s)
		}
		if ps.pubSubRunner == nil {
			ps.pubSubRunner = &defaultPresencePubSubRunner{m: m}
		}
		if err := ps.pubSubRunner.init(ps, s); err != nil {
			return err
		}
		m.pubSubShards = append(m.pubSubShards, ps)
	}
	return nil
}

func (m *RedisPresenceManager) useShardedPubSub(s *RedisShard) bool {
	return s.isCluster && m.config.NumShardedPubSubPartitions > 0
}

// pubSubPartitionHashTag returns the hash tag of a partition, see
// RedisBroker.pubSubPartitionHashTag.
func (m *RedisPresenceManager) pubSubPartitionHashTag(partitionIdx int) string {
	if m.partitionTags != nil {
		return m.partitionTags[partitionIdx]
	}
	return strconv.Itoa(partitionIdx)
}

func (m *RedisPresenceManager) partition(ch string) int {
	return consistentIndex(ch, m.config.NumShardedPubSubPartitions)
}

// eventChannelID is the PUB/SUB channel of a channel's join/leave messages.
func (m *RedisPresenceManager) eventChannelID(s *RedisShard, ch string) string {
	if !m.useShardedPubSub(s) {
		return m.eventPrefix + ch
	}
	tag := m.pubSubPartitionHashTag(m.partition(ch))
	var b strings.Builder
	b.Grow(len(m.eventPrefix) + len(tag) + 3 + len(ch))
	b.WriteString(m.eventPrefix)
	b.WriteByte('{')
	b.WriteString(tag)
	b.WriteString("}.")
	b.WriteString(ch)
	return b.String()
}

func (m *RedisPresenceManager) extractChannel(s *RedisShard, chID string) string {
	if !strings.HasPrefix(chID, m.eventPrefix) {
		return ""
	}
	ch := chID[len(m.eventPrefix):]
	if !m.useShardedPubSub(s) {
		return ch
	}
	if !strings.HasPrefix(ch, "{") {
		return ""
	}
	i := strings.Index(ch, "}.")
	if i < 0 {
		return ""
	}
	return ch[i+2:]
}

func (m *RedisPresenceManager) eventShardChannelID(partition, psShardIndex int, useShardedPubSub bool) string {
	id := m.shardChannel + "." + strconv.Itoa(psShardIndex)
	if useShardedPubSub {
		id += ".{" + m.pubSubPartitionHashTag(partition) + "}"
	}
	return id
}

type defaultPresencePubSubRunner struct {
	m *RedisPresenceManager
}

func (r *defaultPresencePubSubRunner) init(s *presencePubSubShard, shard *RedisShard) error {
	numPartitions := 1
	if r.m.useShardedPubSub(shard) {
		numPartitions = r.m.config.NumShardedPubSubPartitions
	}
	s.subClients = make([][]rueidis.DedicatedClient, numPartitions)
	s.pubSubStartChannels = make([][]*pubSubStart, numPartitions)
	for i := range s.subClients {
		s.subClients[i] = make([]rueidis.DedicatedClient, r.m.config.numSubscribeShards)
		for j := 0; j < r.m.config.numSubscribeShards; j++ {
			s.pubSubStartChannels[i] = append(s.pubSubStartChannels[i], &pubSubStart{errCh: make(chan error, 1)})
		}
	}
	return nil
}

func (r *defaultPresencePubSubRunner) subClientsIndex(partition int) int {
	return partition
}

func (r *defaultPresencePubSubRunner) run(s *presencePubSubShard, h PresenceEventHandler) error {
	m := r.m
	for i := range s.subClients {
		partition := i
		for j := range s.subClients[i] {
			psShardIndex := j
			logFields := make(map[string]any, len(s.logFields)+1)
			for k, v := range s.logFields {
				logFields[k] = v
			}
			logFields["pub_sub_shard"] = psShardIndex
			// Allocated outside runForever: probe state and the sweep hold
			// must survive loop restarts.
			probeState := &pubSubProbeState{}
			hold := m.newPubSubLoopHold(s.shard)
			go m.runForever(func() {
				select {
				case <-m.closeCh:
					return
				default:
				}
				run := hold.run()
				m.runPubSub(s, h, logFields, partition, psShardIndex, m.useShardedPubSub(s.shard), probeState, func(err error) {
					hold.started(run, err)
					s.pubSubStartChannels[partition][psShardIndex].once.Do(func() {
						s.pubSubStartChannels[partition][psShardIndex].errCh <- err
					})
				})
				hold.ended()
			})
		}
	}
	return nil
}

// RegisterEventHandler - see PresenceManager interface description. Starts the
// PUB/SUB loops and waits until they are ready.
func (m *RedisPresenceManager) RegisterEventHandler(h PresenceEventHandler) error {
	for _, s := range m.pubSubShards {
		if err := s.pubSubRunner.run(s, h); err != nil {
			return err
		}
		if m.useShardedPubSub(s.shard) {
			if err := checkShardedPubSubSupported(s.shard, m.config.Prefix); err != nil {
				return fmt.Errorf("capability error on shard [%s]: %v", s.shard.string(), err)
			}
		}
	}
	for _, s := range m.pubSubShards {
		for _, chs := range s.pubSubStartChannels {
			for _, st := range chs {
				<-st.errCh
			}
		}
	}
	m.startSweep()
	return nil
}

// checkShardedPubSubSupported checks the SPUBLISH command exists.
func checkShardedPubSubSupported(s *RedisShard, prefix string) error {
	result := s.client.Do(context.Background(), s.client.B().Spublish().Channel(prefix+".__check.spublish").Message("").Build())
	if result.Error() != nil {
		if strings.Contains(result.Error().Error(), "unknown command") {
			return errors.New("this Redis version does not support cluster sharded PUB/SUB feature")
		}
		return result.Error()
	}
	return nil
}

func (m *RedisPresenceManager) runForever(fn func()) {
	for {
		select {
		case <-m.closeCh:
			return
		default:
		}
		fn()
		select {
		case <-m.closeCh:
			return
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func (m *RedisPresenceManager) makePubSubCallbacks(s *presencePubSubShard, h PresenceEventHandler) pubSubCallbacks {
	return pubSubCallbacks{
		handleMessage: func(_ bool, chID string, data []byte) error {
			return m.handleMessage(s.shard, h, chID, data)
		},
		shardChannelID: m.eventShardChannelID,
		messageChannelID: func(ch string) string {
			return m.eventChannelID(s.shard, ch)
		},
		shardForChannel: func(ch string) *RedisShard {
			return m.getShard(ch)
		},
	}
}

func (m *RedisPresenceManager) runPubSub(s *presencePubSubShard, h PresenceEventHandler, logFields map[string]any, partition, psShardIndex int, useShardedPubSub bool, probeState *pubSubProbeState, startOnce func(error)) {
	numPartitions := m.config.NumShardedPubSubPartitions
	if numPartitions == 0 {
		numPartitions = 1
	}
	runPubSubLoop(
		s.shard,
		&s.subClientsMu,
		s.subClients,
		s.subscribed,
		m.makePubSubCallbacks(s, h),
		m.node,
		m.config.Name,
		m.node.metrics.presencePubSub,
		m.pubSubBudget,
		m.config.SubscribeOnReplica,
		m.config.pubSubProbeInterval,
		probeState,
		m.config.numPubSubProcessors,
		m.config.numResubscribeShards,
		m.config.numSubscribeShards,
		numPartitions,
		logFields,
		partition, psShardIndex,
		useShardedPubSub,
		startOnce,
	)
}

// errPresencePubSubLost holds the sweep when a presence PUB/SUB loop ends.
var errPresencePubSubLost = errors.New("presence PUB/SUB connection lost")

// errPresenceSweepStarted holds the sweep of a node just started (startSweep).
var errPresenceSweepStarted = errors.New("presence sweep started")

// pubSubLoopHold holds the sweep of a shard for one presence PUB/SUB loop,
// across its restarts. Every node keeps this connection, with clients or
// without, so every node notices an outage of the shard, not only one whose
// presence calls failed (see holdSweep).
//
// The loop ending holds the sweep: its connection was lost (an error, or the
// connection's keepalive timing out when Redis is unreachable) or could not
// be set up, as when Redis is unavailable. The loop starting again after an
// end holds it once more: Redis is back then, and the hold counts from there.
// A hold from the last end alone may run out early, as that end comes a
// restart attempt before Redis is back, and an attempt takes up to the
// connect timeout, or the IO timeout with Redis accepting connections but
// not replying. A loop restarted with Redis available (a slot moved, a
// resubscribe error) holds the sweep too, which only puts off leaves. Nothing
// is held once the presence manager is closed.
//
// A runner of its own (newPresencePubSubRunnerHook) keeps one per loop, as
// defaultPresencePubSubRunner does: started with every start result of the
// loop (startOnce) and the run it was taken for before the loop started,
// ended when the loop returns.
type pubSubLoopHold struct {
	m          *RedisPresenceManager
	shard      *RedisShard
	restarting atomic.Bool
	// runs counts the loop's ends. A start result of an earlier run, which
	// a goroutine of that run may report after the run ended (its connection
	// lost just after it subscribed), is not the restart's.
	runs atomic.Uint64
}

func (m *RedisPresenceManager) newPubSubLoopHold(shard *RedisShard) *pubSubLoopHold {
	return &pubSubLoopHold{m: m, shard: shard}
}

// run is the loop's current run, taken before it starts.
func (h *pubSubLoopHold) run() uint64 {
	return h.runs.Load()
}

// ended is called when the loop returns.
func (h *pubSubLoopHold) ended() {
	h.runs.Add(1)
	if h.m.isClosed() {
		return
	}
	h.restarting.Store(true)
	h.m.holdSweep(h.shard, errPresencePubSubLost)
}

// started is called with a start result of the loop's run (nil once it
// subscribed).
func (h *pubSubLoopHold) started(run uint64, err error) {
	if err != nil || run != h.runs.Load() || !h.restarting.Swap(false) || h.m.isClosed() {
		return
	}
	h.m.holdSweep(h.shard, errPresencePubSubLost)
}

func (m *RedisPresenceManager) isClosed() bool {
	select {
	case <-m.closeCh:
		return true
	default:
		return false
	}
}

func (m *RedisPresenceManager) handleMessage(s *RedisShard, h PresenceEventHandler, chID string, data []byte) error {
	ch := m.extractChannel(s, chID)
	if ch == "" {
		return fmt.Errorf("unsupported channel: %s", chID)
	}
	if len(data) == 0 || (data[0] != presenceJoinMessage && data[0] != presenceLeaveMessage) {
		return fmt.Errorf("malformed presence PUB/SUB data: %q", data)
	}
	isJoin := data[0] == presenceJoinMessage
	var info protocol.ClientInfo
	if err := info.UnmarshalCF(data[1:]); err != nil {
		return err
	}
	if isJoin {
		return h.HandleJoin(ch, infoFromProto(&info))
	}
	return h.HandleLeave(ch, infoFromProto(&info))
}

// Subscribe - see PresenceManager interface description.
func (m *RedisPresenceManager) Subscribe(channels ...string) error {
	return m.subscribeChannels(channels, false)
}

// Unsubscribe - see PresenceManager interface description.
func (m *RedisPresenceManager) Unsubscribe(channels ...string) error {
	return m.subscribeChannels(channels, true)
}

type presenceConnKey struct {
	shardIdx   int
	partition  int
	psShardIdx int
}

// subscribeChannels subscribes (or unsubscribes) channels grouped by PUB/SUB
// connection, keeping the subscribed set as RedisMapBroker.subscribeBatch does.
// A failed subscribe leaves none of the channels subscribed.
func (m *RedisPresenceManager) subscribeChannels(channels []string, unsub bool) error {
	if len(channels) == 0 {
		return nil
	}
	if !unsub {
		// A channel the presence keys can't take is refused here too, as
		// RedisBroker.Subscribe does.
		for _, ch := range channels {
			if err := m.checkChannel(ch); err != nil {
				return err
			}
		}
	}
	groups := map[presenceConnKey][]string{}
	var order []presenceConnKey
	for _, ch := range channels {
		key := presenceConnKey{psShardIdx: index(ch, m.config.numSubscribeShards)}
		key.shardIdx = m.shardIndex(ch)
		if m.useShardedPubSub(m.pubSubShards[key.shardIdx].shard) {
			key.partition = m.partition(ch)
		}
		if _, ok := groups[key]; !ok {
			order = append(order, key)
		}
		groups[key] = append(groups[key], ch)
	}
	var completed []presenceConnKey
	for _, key := range order {
		chs := groups[key]
		ps := m.pubSubShards[key.shardIdx]
		ps.subClientsMu.Lock()
		if unsub {
			// Leaves the subscribed set whatever the outcome: a reconnect does
			// not resubscribe it, a failed unsubscribe is retried by the caller.
			for _, ch := range chs {
				delete(ps.subscribed, ch)
			}
		}
		// The slot index (node-grouped: the partition mapping) is read under
		// subClientsMu, see RedisMapBroker.subscribe.
		conn := ps.subClients[ps.pubSubRunner.subClientsIndex(key.partition)][key.psShardIdx]
		if conn == nil {
			ps.subClientsMu.Unlock()
			if !unsub {
				m.rollbackSubscribe(groups, completed)
			}
			return errPubSubConnUnavailable
		}
		if !unsub {
			// Recorded together with the connection read: a reconnect's
			// resubscribe snapshot, taken once this connection left its
			// slot, has the channel.
			for _, ch := range chs {
				ps.subscribed[ch] = struct{}{}
			}
		}
		ps.subClientsMu.Unlock()

		err := m.subscribeOn(ps.shard, conn, chs, unsub)
		if err != nil {
			if !unsub {
				m.subscribeFailed(ps, key, conn, chs)
				m.rollbackSubscribe(groups, completed)
			}
			return err
		}
		completed = append(completed, key)
	}
	return nil
}

func (m *RedisPresenceManager) subscribeOn(s *RedisShard, conn rueidis.DedicatedClient, chs []string, unsub bool) error {
	chIDs := make([]string, len(chs))
	for i, ch := range chs {
		chIDs[i] = m.eventChannelID(s, ch)
	}
	var cmd rueidis.Completed
	switch {
	case m.useShardedPubSub(s) && unsub:
		cmd = conn.B().Sunsubscribe().Channel(chIDs...).Build()
	case m.useShardedPubSub(s):
		cmd = conn.B().Ssubscribe().Channel(chIDs...).Build()
	case unsub:
		cmd = conn.B().Unsubscribe().Channel(chIDs...).Build()
	default:
		cmd = conn.B().Subscribe().Channel(chIDs...).Build()
	}
	return conn.Do(context.Background(), cmd).Error()
}

// subscribeFailed removes channels whose subscribe on conn failed from the
// subscribed set. A connection published for the slot since may have
// resubscribed them from a snapshot which still had them: they are
// unsubscribed there (best effort), see RedisMapBroker.subscribeFailed.
func (m *RedisPresenceManager) subscribeFailed(ps *presencePubSubShard, key presenceConnKey, conn rueidis.DedicatedClient, chs []string) {
	ps.subClientsMu.Lock()
	for _, ch := range chs {
		delete(ps.subscribed, ch)
	}
	cur := ps.subClients[ps.pubSubRunner.subClientsIndex(key.partition)][key.psShardIdx]
	ps.subClientsMu.Unlock()
	if cur != nil && cur != conn {
		_ = m.subscribeOn(ps.shard, cur, chs, true)
	}
}

// rollbackSubscribe unsubscribes the groups already subscribed. Best effort.
func (m *RedisPresenceManager) rollbackSubscribe(groups map[presenceConnKey][]string, completed []presenceConnKey) {
	for _, key := range completed {
		chs := groups[key]
		ps := m.pubSubShards[key.shardIdx]
		ps.subClientsMu.Lock()
		for _, ch := range chs {
			delete(ps.subscribed, ch)
		}
		conn := ps.subClients[ps.pubSubRunner.subClientsIndex(key.partition)][key.psShardIdx]
		ps.subClientsMu.Unlock()
		if conn != nil {
			_ = m.subscribeOn(ps.shard, conn, chs, true)
		}
	}
}

// publishCommandArg is the command the presence scripts publish with.
func (m *RedisPresenceManager) publishCommandArg(s *RedisShard) string {
	if m.useShardedPubSub(s) {
		return "spublish"
	}
	return "publish"
}

// publishEvent publishes a join or leave message without touching presence
// (SkipStore). It leaves from the node of the channel's presence keys, in
// order with the messages the presence scripts publish there: SPUBLISH is
// routed by its channel's slot, which is the keys' slot; in a cluster without
// sharded PUB/SUB a keyed script routes it.
func (m *RedisPresenceManager) publishEvent(ctx context.Context, s *RedisShard, ch string, messageType byte, info *ClientInfo) error {
	data, err := infoToProto(info).MarshalCF()
	if err != nil {
		return err
	}
	msg := make([]byte, 0, 1+len(data))
	msg = append(msg, messageType)
	msg = append(msg, data...)
	chID := m.eventChannelID(s, ch)
	switch {
	case m.useShardedPubSub(s):
		err = s.client.Do(ctx, s.client.B().Spublish().Channel(chID).Message(string(msg)).Build()).Error()
	case s.isCluster:
		keys := []string{string(m.presenceHashKey(s, ch))}
		err = m.publishScript.Exec(ctx, s.client, keys, []string{chID, string(msg)}).Error()
	default:
		err = s.client.Do(ctx, s.client.B().Publish().Channel(chID).Message(string(msg)).Build()).Error()
	}
	s.noteError(err)
	return err
}
