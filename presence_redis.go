package centrifuge

import (
	"context"
	"crypto/fips140"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "embed"

	"github.com/centrifugal/centrifuge/internal/convert"

	"github.com/centrifugal/protocol"
	"github.com/redis/rueidis"
)

var _ PresenceManager = (*RedisPresenceManager)(nil)

// RedisPresenceManager keeps presence in Redis thus allows scaling nodes.
type RedisPresenceManager struct {
	node                *Node
	config              RedisPresenceManagerConfig
	shards              []*RedisShard
	sharding            bool
	addPresenceScript   *rueidis.Lua
	remPresenceScript   *rueidis.Lua
	presenceScript      *rueidis.Lua
	presencePageScript  *rueidis.Lua
	presenceStatsScript *rueidis.Lua
	publishScript       *rueidis.Lua
	sweepScript         *rueidis.Lua
	orderedScript       *rueidis.Lua
	// now is time.Now, set by tests.
	now func() time.Time
	// sweepIndexBase is the sweep index key without a partition tag.
	sweepIndexBase string

	// Join/leave PUB/SUB, see presence_redis_pubsub.go.
	pubSubShards []*presencePubSubShard
	// partitionTags, when UsePrecomputedPartitionTags is on, see RedisBroker.
	partitionTags []string
	pubSubBudget  *pubSubBudget
	eventPrefix   string
	shardChannel  string
	closeOnce     sync.Once
	closeCh       chan struct{}

	// sweepHold is, per shard, the time (unix nanoseconds) until which this
	// node does not sweep it, see holdSweep.
	sweepHold map[*RedisShard]*atomic.Int64
}

// RedisPresenceManagerConfig is a config for RedisPresenceManager.
type RedisPresenceManagerConfig struct {
	// Prefix to use before every channel name and key in Redis. By default,
	// "centrifuge" prefix will be used.
	Prefix string

	// PresenceTTL is an interval how long to consider presence info
	// valid after receiving presence update. This allows to automatically
	// clean up unnecessary presence entries after TTL passed. Zero value
	// means 60 seconds.
	PresenceTTL time.Duration

	// Shards is a slice of RedisShard to use. At least one shard must be provided.
	// Data will be consistently sharded by channel over provided Redis shards.
	Shards []*RedisShard

	// EnableUserMapping when returns true tells RedisPresenceManager to additionally store
	// user to num client connections hash map and sorted set with unique users in Redis.
	// This increases Redis memory usage since additional structures are used, but provides
	// a way to optimize presence stats retrieving as we can calculate stats quickly on
	// Redis side instead of loading the entire presence information. By default, user mapping
	// is not maintained.
	EnableUserMapping func(channel string) bool

	// UseHashFieldTTL allows using HEXPIRE command to set TTL for hash field. It's only available
	// since Redis 7.4.0 thus disabled by default. Using hash field TTL can be useful to avoid
	// maintaining expiration index in ZSET – so both useful from the throughput and memory usage
	// perspective.
	UseHashFieldTTL bool

	// ReadFromReplica enables reading presence information from replica Redis servers.
	// This only works in Redis Cluster and Sentinel setups and requires replica client
	// to be initialized in each RedisShard using RedisShardConfig.ReplicaClientEnabled.
	// It also requires UseHashFieldTTL or LeaveOnExpire: with neither, reads
	// remove expired entries themselves.
	// Unordered pages (PresenceOptions.Limit without Ordered) are still read
	// from the primary: their cursor is valid only in the Redis server which
	// returned it, and nodes read from different replicas.
	ReadFromReplica bool

	// LeaveOnExpire publishes leaves of the clients whose presence expired: their
	// node crashed, or their removal failed. Without it such a client just
	// disappears from presence after PresenceTTL, no leave is published. The
	// nodes look for expired presence in the background then, so a leave comes up
	// to tens of seconds after PresenceTTL, and a presence update costs Redis
	// more. OrderedPresence requires it. In Redis Cluster it requires
	// NumShardedPubSubPartitions.
	//
	// All nodes should have the same value: a node without it deletes expired
	// entries when it reads presence, with no leave. With UseHashFieldTTL, after
	// it is turned off, reads may return clients of nodes which crashed shortly
	// before for up to about an hour.
	LeaveOnExpire bool

	// LoadSHA1 enables loading SHA1 from Redis via SCRIPT LOAD instead of calculating
	// it on the client side. This is useful for FIPS compliance. It is always on
	// in FIPS-only mode (GODEBUG=fips140=only), where SHA-1 can't be computed here.
	LoadSHA1 bool

	// Join/leave PUB/SUB options below mirror RedisBrokerConfig: the presence
	// manager publishes and receives join/leave over its own PUB/SUB.

	// Name of the presence manager, for observability purposes – i.e. becomes
	// part of metrics/logs (broker_name label of the presence_manager PUB/SUB
	// metrics). By default, empty string is used.
	Name string

	// SubscribeOnReplica allows subscribing to join/leave PUB/SUB on replica
	// Redis nodes, see RedisBrokerConfig.SubscribeOnReplica.
	SubscribeOnReplica bool

	// NumShardedPubSubPartitions when greater than zero turns on sharded
	// PUB/SUB in Redis Cluster, see RedisBrokerConfig.NumShardedPubSubPartitions.
	// Join/leave are published with SPUBLISH to partition channels, and the
	// presence keys of a channel carry the partition hash tag instead of the
	// channel name, so the presence scripts publish within their slot.
	//
	// Note (!), that turning it on changes the names of presence keys in Redis
	// Cluster: presence written before is not seen after the change.
	NumShardedPubSubPartitions int

	// UsePrecomputedPartitionTags, see RedisBrokerConfig.UsePrecomputedPartitionTags.
	UsePrecomputedPartitionTags bool

	// PubSubQueueMaxSize is the maximum size in bytes of join/leave messages
	// received over PUB/SUB which wait to be processed, see
	// RedisBrokerConfig.PubSubQueueMaxSize. Zero value means 64MB.
	PubSubQueueMaxSize int

	// sweepInterval is how often the nodes look for expired presence with
	// LeaveOnExpire (see presence_sweep.go). Zero means the default
	// (sweepInterval method). Not exported: the default is expected to work,
	// the knob exists for tests.
	sweepInterval time.Duration

	// Join/leave PUB/SUB tuning, internal (as in RedisBrokerConfig).
	numSubscribeShards   int
	numResubscribeShards int
	numPubSubProcessors  int
	pubSubProbeInterval  time.Duration

	// sweepEntryBatch is the most entries (and, separately, users) one sweep
	// call removes. Zero means presenceSweepEntryBatch. For tests.
	sweepEntryBatch int
	// sweepChannelBatch is the most due channels a sweep round takes from an
	// index. Zero means presenceSweepChannelBatch. For tests.
	sweepChannelBatch int
	// sweepIdleWaitMax caps a sweep loop's wait for the earliest channel of
	// its index. Zero means PresenceTTL. For tests moving the clock.
	sweepIdleWaitMax time.Duration

	// OrderedPresence when returns true turns on ordered presence for the
	// channel: entries get a join time and can be read ordered by it (see
	// PresenceOptions.Ordered), at the cost of one more sorted set per
	// channel and a ZSCORE per presence refresh. Requires LeaveOnExpire,
	// refused with UseHashFieldTTL. Turned on for a channel with members, it
	// gives them a join time at their next presence refresh: ordered reads
	// leave them out until then.
	OrderedPresence func(channel string) bool
}

var (
	//go:embed internal/redis_lua/presence_add.lua
	addPresenceScriptSource string

	//go:embed internal/redis_lua/presence_rem.lua
	remPresenceScriptSource string

	//go:embed internal/redis_lua/presence_get.lua
	presenceScriptSource string

	//go:embed internal/redis_lua/presence_get_page.lua
	presencePageScriptSource string

	//go:embed internal/redis_lua/presence_stats_get.lua
	presenceStatsScriptSource string

	//go:embed internal/redis_lua/presence_publish.lua
	presencePublishScriptSource string

	//go:embed internal/redis_lua/presence_sweep.lua
	presenceSweepScriptSource string

	//go:embed internal/redis_lua/presence_get_ordered.lua
	presenceOrderedScriptSource string
)

// NewRedisPresenceManager creates new RedisPresenceManager.
func NewRedisPresenceManager(n *Node, config RedisPresenceManagerConfig) (*RedisPresenceManager, error) {
	if len(config.Shards) == 0 {
		return nil, errors.New("presence: no Redis shards provided in configuration")
	}
	if fips140.Enforced() {
		// SHA-1 can't be computed here in FIPS-only mode.
		config.LoadSHA1 = true
	}

	if config.LeaveOnExpire {
		for _, s := range config.Shards {
			if !redisPresenceSweeps(s, config) {
				return nil, errors.New("presence: LeaveOnExpire requires NumShardedPubSubPartitions in Redis Cluster")
			}
		}
	}

	if config.OrderedPresence != nil {
		// The order key is kept exact by the presence scripts and the sweep:
		// Redis expiring hash fields itself, or reads deleting expired
		// entries, would leave members there.
		if config.UseHashFieldTTL {
			return nil, errors.New("presence: OrderedPresence can't be used with UseHashFieldTTL")
		}
		if !config.LeaveOnExpire {
			return nil, errors.New("presence: OrderedPresence requires LeaveOnExpire")
		}
	}

	if config.ReadFromReplica && !config.UseHashFieldTTL {
		// Replicas take read-only scripts. Reads are read-only with the sweep
		// (it removes expired entries) or with hash field TTL (Redis does);
		// without both, a read removes expired entries itself.
		if !config.LeaveOnExpire {
			return nil, errors.New("presence: ReadFromReplica requires UseHashFieldTTL or LeaveOnExpire")
		}
	}

	if config.ReadFromReplica {
		for i, s := range config.Shards {
			if s.replicaClient == nil {
				return nil, fmt.Errorf("presence: ReadFromReplica enabled but no replica client initialized in shard[%d] (ReplicaClientEnabled option)", i)
			}
		}
	}

	if len(config.Shards) > 1 {
		n.logger.log(newLogEntry(LogLevelInfo, fmt.Sprintf("presence: Redis sharding enabled: %d shards", len(config.Shards)), nil))
	}

	if config.Prefix == "" {
		config.Prefix = "centrifuge"
	}
	for _, s := range config.Shards {
		s.ensureLineage(n)
	}

	if config.PresenceTTL == 0 {
		config.PresenceTTL = 60 * time.Second
	}

	m := &RedisPresenceManager{
		node:     n,
		shards:   config.Shards,
		config:   config,
		sharding: len(config.Shards) > 1,

		addPresenceScript:   rueidis.NewLuaScript(addPresenceScriptSource, rueidis.WithLoadSHA1(config.LoadSHA1)),
		remPresenceScript:   rueidis.NewLuaScript(remPresenceScriptSource, rueidis.WithLoadSHA1(config.LoadSHA1)),
		presenceScript:      rueidis.NewLuaScript(presenceScriptSource, rueidis.WithLoadSHA1(config.LoadSHA1)),
		presencePageScript:  rueidis.NewLuaScript(presencePageScriptSource, rueidis.WithLoadSHA1(config.LoadSHA1)),
		presenceStatsScript: rueidis.NewLuaScript(presenceStatsScriptSource, rueidis.WithLoadSHA1(config.LoadSHA1)),
		publishScript:       rueidis.NewLuaScript(presencePublishScriptSource, rueidis.WithLoadSHA1(config.LoadSHA1)),
		sweepScript:         rueidis.NewLuaScript(presenceSweepScriptSource, rueidis.WithLoadSHA1(config.LoadSHA1)),
		orderedScript:       rueidis.NewLuaScript(presenceOrderedScriptSource, rueidis.WithLoadSHA1(config.LoadSHA1)),
		now:                 time.Now,
		sweepHold:           make(map[*RedisShard]*atomic.Int64, len(config.Shards)),
	}
	for _, s := range config.Shards {
		m.sweepHold[s] = &atomic.Int64{}
	}
	if err := m.initPubSub(); err != nil {
		return nil, err
	}
	// An index per storage mode, as markKey: a sweep only knows the expiries
	// of its mode, and would take channels of the other one out (nodes of both
	// run while UseHashFieldTTL is rolled out).
	m.sweepIndexBase = m.config.Prefix + ".presence.sweep"
	if config.UseHashFieldTTL {
		m.sweepIndexBase += ".expire"
	}
	return m, nil
}

// Close stops the join/leave PUB/SUB.
func (m *RedisPresenceManager) Close(_ context.Context) error {
	m.closeOnce.Do(func() {
		close(m.closeCh)
	})
	return nil
}

func (m *RedisPresenceManager) getShard(channel string) *RedisShard {
	return m.shards[m.shardIndex(channel)]
}

// shardIndex is the index of the Redis shard of the channel: its presence
// keys, sweep index and join/leave PUB/SUB.
func (m *RedisPresenceManager) shardIndex(channel string) int {
	if !m.sharding {
		return 0
	}
	return consistentIndex(channel, len(m.shards))
}

// AddPresence - see PresenceManager interface description.
func (m *RedisPresenceManager) AddPresence(ctx context.Context, ch string, info *ClientInfo, opts AddPresenceOptions) (AddPresenceResult, error) {
	if err := m.checkChannel(ch); err != nil {
		return AddPresenceResult{}, err
	}
	s := m.getShard(ch)
	if opts.SkipStore {
		if !opts.EmitJoin {
			return AddPresenceResult{}, nil
		}
		if err := m.publishEvent(ctx, s, ch, presenceJoinMessage, info); err != nil {
			return AddPresenceResult{}, err
		}
		return AddPresenceResult{Joined: true}, nil
	}
	return m.addPresence(ctx, s, ch, info.ClientID, info, m.emitsJoin(s, opts))
}

// emitsJoin tells whether an add publishes a join if its entry is new. Without
// the sweep a refresh does not: reads delete expired entries, so after an outage
// of Redis longer than PresenceTTL the refreshes of live clients would publish
// joins again, with no leaves before them.
func (m *RedisPresenceManager) emitsJoin(s *RedisShard, opts AddPresenceOptions) bool {
	return opts.EmitJoin && (!opts.Refresh || m.sweepEnabled(s))
}

func boolArg(b bool) string {
	if b {
		return "1"
	}
	return "0"
}

func (m *RedisPresenceManager) addPresenceScriptKeysArgs(s *RedisShard, ch string, uid string, info *ClientInfo, emitJoin bool) ([]string, []string, error) {
	expire := int(m.config.PresenceTTL.Seconds())
	infoBytes, err := infoToProto(info).MarshalCF()
	if err != nil {
		return nil, nil, err
	}

	setKey := m.presenceSetKey(s, ch)
	hashKey := m.presenceHashKey(s, ch)
	userSetKey := m.userSetKey(s, ch)
	userHashKey := m.userHashKey(s, ch)
	keys := []string{string(setKey), string(hashKey), string(userSetKey), string(userHashKey), string(m.markKey(s, ch)), m.sweepIndexKeyOrSlot(s, ch), string(m.orderKey(s, ch))}

	expireAt := m.now().Unix() + int64(expire)
	useUserMapping := m.useUserMappingArg(ch)
	var eventChannel string
	if emitJoin {
		eventChannel = m.eventChannelID(s, ch)
	}
	args := []string{
		strconv.Itoa(expire), strconv.FormatInt(expireAt, 10), uid,
		convert.BytesToString(infoBytes), info.UserID, useUserMapping, m.useHashFieldTTLArg(),
		boolArg(emitJoin), eventChannel, m.publishCommandArg(s),
		boolArg(m.sweepEnabled(s)), ch, strconv.Itoa(m.sweepKeyExpireSeconds()),
		strconv.Itoa(sweepOnlyExpireSeconds(m.sweepKeyExpireSeconds())),
		boolArg(m.ordered(ch)),
	}

	return keys, args, nil
}

// ordered tells whether the channel has ordered presence.
func (m *RedisPresenceManager) ordered(ch string) bool {
	return m.config.OrderedPresence != nil && m.config.OrderedPresence(ch)
}

func (m *RedisPresenceManager) useUserMappingArg(ch string) string {
	useUserMapping := "0"
	if m.config.EnableUserMapping != nil && m.config.EnableUserMapping(ch) {
		useUserMapping = "1"
	}
	return useUserMapping
}

func (m *RedisPresenceManager) useHashFieldTTLArg() string {
	useHashFieldTTL := "0"
	if m.config.UseHashFieldTTL {
		useHashFieldTTL = "1"
	}
	return useHashFieldTTL
}

func (m *RedisPresenceManager) addPresence(ctx context.Context, s *RedisShard, ch string, uid string, info *ClientInfo, emitJoin bool) (AddPresenceResult, error) {
	keys, args, err := m.addPresenceScriptKeysArgs(s, ch, uid, info, emitJoin)
	if err != nil {
		return AddPresenceResult{}, err
	}
	if !m.sweepEnabled(s) {
		// Redis pays for each key and argument of the call: only what the
		// script uses then.
		keys, args = keys[:4], args[:10]
	}
	resp := m.addPresenceScript.Exec(ctx, s.client, keys, args)
	s.noteError(resp.Error())
	m.holdSweep(s, resp.Error())
	if rueidis.IsRedisNil(resp.Error()) {
		return AddPresenceResult{}, nil
	}
	if resp.Error() != nil {
		return AddPresenceResult{}, resp.Error()
	}
	return addPresenceResult(resp.ToArray())
}

// addPresenceResult parses the reply of presence_add.lua: {joined, join time},
// or nil (handled by the caller) when both are 0.
func addPresenceResult(reply []rueidis.RedisMessage, err error) (AddPresenceResult, error) {
	if err != nil {
		return AddPresenceResult{}, err
	}
	if len(reply) != 2 {
		return AddPresenceResult{}, errors.New("wrong Redis reply: must have two values")
	}
	joined, _ := reply[0].AsInt64()
	joinedAt, _ := reply[1].AsInt64()
	return AddPresenceResult{Joined: joined == 1, JoinedAt: joinedAt}, nil
}

// RemovePresence - see PresenceManager interface description.
func (m *RedisPresenceManager) RemovePresence(ctx context.Context, ch string, info *ClientInfo, opts RemovePresenceOptions) (RemovePresenceResult, error) {
	if err := m.checkChannel(ch); err != nil {
		return RemovePresenceResult{}, err
	}
	s := m.getShard(ch)
	if opts.SkipStore {
		if !opts.EmitLeave {
			return RemovePresenceResult{}, nil
		}
		if err := m.publishEvent(ctx, s, ch, presenceLeaveMessage, info); err != nil {
			return RemovePresenceResult{}, err
		}
		return RemovePresenceResult{Left: true}, nil
	}
	return m.removePresence(ctx, s, ch, info, opts.EmitLeave)
}

func (m *RedisPresenceManager) removePresenceScriptKeysArgs(s *RedisShard, ch string, info *ClientInfo, emitLeave bool) ([]string, []string, error) {
	setKey := m.presenceSetKey(s, ch)
	hashKey := m.presenceHashKey(s, ch)
	userSetKey := m.userSetKey(s, ch)
	userHashKey := m.userHashKey(s, ch)

	keys := []string{string(setKey), string(hashKey), string(userSetKey), string(userHashKey), string(m.markKey(s, ch)), string(m.orderKey(s, ch)), m.sweepIndexKeyOrSlot(s, ch)}

	var eventChannel, infoPayload string
	if emitLeave {
		infoBytes, err := infoToProto(info).MarshalCF()
		if err != nil {
			return nil, nil, err
		}
		eventChannel = m.eventChannelID(s, ch)
		infoPayload = convert.BytesToString(infoBytes)
	}
	useUserMapping := m.useUserMappingArg(ch)
	args := []string{info.ClientID, info.UserID, useUserMapping, m.useHashFieldTTLArg(), boolArg(emitLeave), eventChannel, infoPayload, m.publishCommandArg(s), boolArg(m.sweepEnabled(s)), ch}
	return keys, args, nil
}

func (m *RedisPresenceManager) removePresence(ctx context.Context, s *RedisShard, ch string, info *ClientInfo, emitLeave bool) (RemovePresenceResult, error) {
	keys, args, err := m.removePresenceScriptKeysArgs(s, ch, info, emitLeave)
	if err != nil {
		return RemovePresenceResult{}, err
	}
	if !m.sweepEnabled(s) {
		keys, args = keys[:4], args[:8] // as in addPresence
	}
	resp := m.remPresenceScript.Exec(ctx, s.client, keys, args)
	s.noteError(resp.Error())
	m.holdSweep(s, resp.Error())
	if rueidis.IsRedisNil(resp.Error()) {
		return RemovePresenceResult{}, nil
	}
	if resp.Error() != nil {
		return RemovePresenceResult{}, resp.Error()
	}
	left, _ := resp.AsInt64()
	return RemovePresenceResult{Left: left == 1}, nil
}

// Presence - see PresenceManager interface description. Pages come from
// HSCAN of the presence hash, Limit is its COUNT hint, the cursor is HSCAN's.
func (m *RedisPresenceManager) Presence(ctx context.Context, ch string, opts PresenceOptions) (PresenceResult, error) {
	if err := m.checkChannel(ch); err != nil {
		return PresenceResult{}, err
	}
	if opts.Ordered {
		if !m.ordered(ch) {
			return PresenceResult{}, ErrorBadRequest
		}
		return m.presenceOrdered(ctx, m.getShard(ch), ch, opts)
	}
	if opts.Limit > 0 {
		return m.presencePage(ctx, m.getShard(ch), ch, opts)
	}
	entries, err := m.presence(ctx, m.getShard(ch), ch)
	if err != nil {
		return PresenceResult{}, err
	}
	return PresenceResult{Items: entries}, nil
}

func (m *RedisPresenceManager) presencePageScriptKeysArgs(s *RedisShard, ch string, opts PresenceOptions) ([]string, []string) {
	keys := []string{string(m.presenceSetKey(s, ch)), string(m.presenceHashKey(s, ch)), string(m.markKey(s, ch))}
	cursor := opts.Cursor
	if cursor == "" {
		cursor = "0"
	}
	args := []string{strconv.FormatInt(m.now().Unix(), 10), m.useHashFieldTTLArg(), cursor, strconv.Itoa(opts.Limit)}
	return keys, args
}

func (m *RedisPresenceManager) presencePage(ctx context.Context, s *RedisShard, ch string, opts PresenceOptions) (PresenceResult, error) {
	if opts.Cursor != "" {
		if _, err := strconv.ParseUint(opts.Cursor, 10, 64); err != nil {
			return PresenceResult{}, ErrorBadRequest
		}
	}
	keys, args := m.presencePageScriptKeysArgs(s, ch, opts)
	// Never from a replica: an HSCAN cursor of one server skips entries in
	// another, each hashes with its own seed.
	resp, err := m.presencePageScript.Exec(ctx, s.client, keys, args).ToArray()
	if err != nil {
		return PresenceResult{}, err
	}
	if len(resp) != 2 {
		return PresenceResult{}, errors.New("wrong Redis reply: must have two values")
	}
	cursor, err := resp[0].ToString()
	if err != nil {
		return PresenceResult{}, errors.New("wrong Redis reply cursor")
	}
	entries, err := resp[1].ToArray()
	if err != nil {
		return PresenceResult{}, errors.New("wrong Redis reply entries")
	}
	page, err := presenceEntries(entries)
	if err != nil {
		return PresenceResult{}, err
	}
	if cursor == "0" {
		cursor = ""
	}
	return PresenceResult{Items: page, Cursor: cursor}, nil
}

func (m *RedisPresenceManager) presenceOrderedScriptKeysArgs(s *RedisShard, ch string, opts PresenceOptions, pos presencePosition) ([]string, []string) {
	keys := []string{string(m.presenceSetKey(s, ch)), string(m.presenceHashKey(s, ch)), string(m.orderKey(s, ch))}
	var posScore string
	if pos.clientID != "" {
		posScore = strconv.FormatInt(pos.joinedAt, 10)
	}
	// Lua numbers are doubles: a larger limit is not an integer for Redis.
	limit := min(max(opts.Limit, 0), math.MaxInt32)
	args := []string{strconv.FormatInt(m.now().Unix(), 10), posScore, pos.clientID, strconv.Itoa(limit), boolArg(opts.Reverse)}
	return keys, args
}

// presenceOrdered reads presence ordered by join time (presence_get_ordered.lua).
func (m *RedisPresenceManager) presenceOrdered(ctx context.Context, s *RedisShard, ch string, opts PresenceOptions) (PresenceResult, error) {
	var pos presencePosition
	if opts.Limit > 0 && opts.Cursor != "" {
		var ok bool
		pos, ok = parseOrderedPresenceCursor(opts.Cursor)
		if !ok {
			return PresenceResult{}, ErrorBadRequest
		}
	}
	keys, args := m.presenceOrderedScriptKeysArgs(s, ch, opts, pos)
	client := s.client
	if m.config.ReadFromReplica {
		client = s.replicaClient
	}
	resp, err := m.orderedScript.Exec(ctx, client, keys, args).ToArray()
	if err != nil {
		return PresenceResult{}, err
	}
	if len(resp) != 3 {
		return PresenceResult{}, errors.New("wrong Redis reply: must have three values")
	}
	nextScore, err := resp[0].ToString()
	if err != nil {
		return PresenceResult{}, errors.New("wrong Redis reply position")
	}
	nextID, err := resp[1].ToString()
	if err != nil {
		return PresenceResult{}, errors.New("wrong Redis reply position")
	}
	values, err := resp[2].ToArray()
	if err != nil || len(values)%3 != 0 {
		return PresenceResult{}, errors.New("wrong Redis reply entries")
	}
	entries := make([]PresenceItem, 0, len(values)/3)
	for i := 0; i < len(values); i += 3 {
		payload, err := values[i+1].ToString()
		if err != nil {
			return PresenceResult{}, errors.New("wrong Redis reply entries")
		}
		var f protocol.ClientInfo
		if err := f.UnmarshalCF(convert.StringToBytes(payload)); err != nil {
			return PresenceResult{}, errors.New("can not unmarshal value to ClientInfo")
		}
		score, err := values[i+2].ToString()
		if err != nil {
			return PresenceResult{}, errors.New("wrong Redis reply entries")
		}
		joinedAt, err := parseJoinTime(score)
		if err != nil {
			return PresenceResult{}, errors.New("wrong Redis reply join time")
		}
		entries = append(entries, PresenceItem{Info: infoFromProto(&f), JoinedAt: joinedAt})
	}
	result := PresenceResult{Items: entries}
	if opts.Limit > 0 && nextID != "" {
		joinedAt, err := parseJoinTime(nextScore)
		if err != nil {
			return PresenceResult{}, errors.New("wrong Redis reply position")
		}
		result.Cursor = presencePosition{joinedAt: joinedAt, clientID: nextID}.cursor()
	}
	return result, nil
}

// parseJoinTime parses a join time score.
func parseJoinTime(score string) (int64, error) {
	if v, err := strconv.ParseInt(score, 10, 64); err == nil {
		return v, nil
	}
	f, err := strconv.ParseFloat(score, 64)
	if err != nil {
		return 0, err
	}
	return int64(f), nil
}

func (m *RedisPresenceManager) presenceScriptKeysArgs(s *RedisShard, ch string) ([]string, []string, error) {
	setKey := m.presenceSetKey(s, ch)
	hashKey := m.presenceHashKey(s, ch)
	keys := []string{string(setKey), string(hashKey)}

	now := int(m.now().Unix())
	args := []string{strconv.Itoa(now), m.useHashFieldTTLArg()}
	if m.sweepEnabled(s) {
		keys, args = append(keys, string(m.markKey(s, ch))), append(args, "1")
	}

	return keys, args, nil
}

func (m *RedisPresenceManager) presenceStatsScriptKeysArgs(s *RedisShard, ch string) ([]string, []string, error) {
	setKey := m.presenceSetKey(s, ch)
	hashKey := m.presenceHashKey(s, ch)
	userSetKey := m.userSetKey(s, ch)
	userHashKey := m.userHashKey(s, ch)
	keys := []string{string(setKey), string(hashKey), string(userSetKey), string(userHashKey)}

	now := int(m.now().Unix())
	args := []string{strconv.Itoa(now), m.useHashFieldTTLArg()}
	if m.sweepEnabled(s) {
		keys, args = append(keys, string(m.markKey(s, ch))), append(args, "1")
	}

	return keys, args, nil
}

func (m *RedisPresenceManager) presence(ctx context.Context, s *RedisShard, ch string) ([]PresenceItem, error) {
	keys, args, err := m.presenceScriptKeysArgs(s, ch)
	if err != nil {
		return nil, err
	}
	client := s.client
	if m.config.ReadFromReplica {
		client = s.replicaClient
	}
	resp, err := m.presenceScript.Exec(ctx, client, keys, args).ToArray()
	if err != nil {
		return nil, err
	}
	return presenceEntries(resp)
}

// presenceEntries decodes client ID / client info pairs (HGETALL, HSCAN).
func presenceEntries(result []rueidis.RedisMessage) ([]PresenceItem, error) {
	if len(result)%2 != 0 {
		return nil, errors.New("presenceEntries expects even number of values result")
	}
	entries := make([]PresenceItem, 0, len(result)/2)
	for i := 0; i < len(result); i += 2 {
		value, err := result[i+1].ToString()
		if err != nil {
			return nil, errors.New("value is not string")
		}
		var f protocol.ClientInfo
		err = f.UnmarshalCF(convert.StringToBytes(value))
		if err != nil {
			return nil, errors.New("can not unmarshal value to ClientInfo")
		}
		entries = append(entries, PresenceItem{Info: infoFromProto(&f)})
	}
	return entries, nil
}

func (m *RedisPresenceManager) presenceStats(ctx context.Context, s *RedisShard, ch string) (PresenceStats, error) {
	keys, args, err := m.presenceStatsScriptKeysArgs(s, ch)
	if err != nil {
		return PresenceStats{}, err
	}
	client := s.client
	if m.config.ReadFromReplica {
		client = s.replicaClient
	}

	replies, err := m.presenceStatsScript.Exec(ctx, client, keys, args).ToArray()
	if err != nil {
		return PresenceStats{}, err
	}
	if len(replies) != 2 {
		return PresenceStats{}, errors.New("wrong Redis reply: must have two values")
	}
	numClients, err := replies[0].AsInt64()
	if err != nil {
		return PresenceStats{}, errors.New("wrong Redis reply num clients")
	}
	numUsers, err := replies[1].AsInt64()
	if err != nil {
		return PresenceStats{}, errors.New("wrong Redis reply num users")
	}

	return PresenceStats{
		NumClients: int(numClients),
		NumUsers:   int(numUsers),
	}, nil
}

// PresenceStats - see PresenceManager interface description.
func (m *RedisPresenceManager) PresenceStats(ctx context.Context, ch string) (PresenceStats, error) {
	if err := m.checkChannel(ch); err != nil {
		return PresenceStats{}, err
	}
	if m.config.EnableUserMapping != nil && m.config.EnableUserMapping(ch) {
		return m.presenceStats(ctx, m.getShard(ch), ch)
	}

	presence, err := m.presence(ctx, m.getShard(ch), ch)
	if err != nil {
		return PresenceStats{}, err
	}

	numClients := len(presence)
	numUsers := 0
	uniqueUsers := map[string]struct{}{}

	for _, e := range presence {
		userID := e.Info.UserID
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

// checkChannel refuses a channel whose keys could not share a slot. Only a
// cluster without sharded PUB/SUB tags presence keys by channel - see
// errRedisUnsupportedChannel; sharded PUB/SUB tags them by partition.
func (m *RedisPresenceManager) checkChannel(ch string) error {
	if s := m.getShard(ch); s.isCluster && !m.useShardedPubSub(s) {
		return checkRedisChannelTag(ch)
	}
	return nil
}

func (m *RedisPresenceManager) presenceHashKey(s *RedisShard, ch string) channelID {
	return m.presenceKey(s, ch, ".presence.data.")
}

func (m *RedisPresenceManager) presenceSetKey(s *RedisShard, ch string) channelID {
	return m.presenceKey(s, ch, ".presence.expire.")
}

// orderKey is the key of the channel's order: a sorted set of client ID ->
// join time (Unix ms), in channels with ordered presence.
func (m *RedisPresenceManager) orderKey(s *RedisShard, ch string) channelID {
	return m.presenceKey(s, ch, ".presence.order.")
}

func (m *RedisPresenceManager) userSetKey(s *RedisShard, ch string) channelID {
	return m.presenceKey(s, ch, ".presence.user.expire.")
}

func (m *RedisPresenceManager) userHashKey(s *RedisShard, ch string) channelID {
	return m.presenceKey(s, ch, ".presence.user.clients.")
}

// markKey is the key of the channel's join/leave mark: the client IDs whose
// entries get a leave when the sweep removes them (a set in zset mode, a zset
// of their expiry in hash field TTL mode). Used with the sweep only.
func (m *RedisPresenceManager) markKey(s *RedisShard, ch string) channelID {
	if m.config.UseHashFieldTTL {
		return m.presenceKey(s, ch, ".presence.jl_expire.")
	}
	return m.presenceKey(s, ch, ".presence.jl.")
}

// presenceKey names a presence key of the channel:
//   - standalone: prefix + infix + ch
//   - cluster: prefix + infix + "{" + ch + "}", tagged by channel
//   - cluster with sharded PUB/SUB: prefix + infix + "{" + partition tag + "}." + ch,
//     in the slot of the channel's join/leave PUB/SUB channel.
func (m *RedisPresenceManager) presenceKey(s *RedisShard, ch string, infix string) channelID {
	if !s.isCluster {
		return channelID(m.config.Prefix + infix + ch)
	}
	var b strings.Builder
	if m.useShardedPubSub(s) {
		tag := m.pubSubPartitionHashTag(m.partition(ch))
		b.Grow(len(m.config.Prefix) + len(infix) + len(tag) + 3 + len(ch))
		b.WriteString(m.config.Prefix)
		b.WriteString(infix)
		b.WriteByte('{')
		b.WriteString(tag)
		b.WriteString("}.")
		b.WriteString(ch)
		return channelID(b.String())
	}
	b.Grow(len(m.config.Prefix) + len(infix) + len(ch) + 2)
	b.WriteString(m.config.Prefix)
	b.WriteString(infix)
	b.WriteByte('{')
	b.WriteString(ch)
	b.WriteByte('}')
	return channelID(b.String())
}
