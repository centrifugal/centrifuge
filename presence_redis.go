package centrifuge

import (
	"context"
	"crypto/fips140"
	"errors"
	"fmt"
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
	// In Redis Cluster without NumShardedPubSubPartitions it also requires
	// UseHashFieldTTL: there reads remove expired entries themselves.
	ReadFromReplica bool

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

	// sweepInterval is how often each node sweeps expired presence (see
	// presence_sweep.go). Zero means defaultPresenceSweepInterval, negative
	// disables the sweep (expired entries are then deleted by reads, as
	// without the sweep). Not exported: the default is expected to work, the
	// knob exists for tests.
	sweepInterval time.Duration

	// Join/leave PUB/SUB tuning, internal (as in RedisBrokerConfig).
	numSubscribeShards   int
	numResubscribeShards int
	numPubSubProcessors  int
	pubSubProbeInterval  time.Duration

	// sweepEntryBatch is the most entries (and, separately, users) one sweep
	// call removes. Zero means presenceSweepEntryBatch. For tests.
	sweepEntryBatch int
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

	if config.ReadFromReplica && !config.UseHashFieldTTL {
		// Replicas take read-only scripts. Reads are read-only with the sweep
		// (it removes expired entries) or with hash field TTL (Redis does);
		// without both, a read removes expired entries itself.
		for _, s := range config.Shards {
			if !redisPresenceSweeps(s, config) {
				return nil, errors.New("presence: ReadFromReplica requires UseHashFieldTTL in Redis Cluster without NumShardedPubSubPartitions")
			}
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
		now:                 time.Now,
		sweepHold:           make(map[*RedisShard]*atomic.Int64, len(config.Shards)),
	}
	for _, s := range config.Shards {
		m.sweepHold[s] = &atomic.Int64{}
	}
	if err := m.initPubSub(); err != nil {
		return nil, err
	}
	m.sweepIndexBase = m.config.Prefix + ".presence.sweep"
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
func (m *RedisPresenceManager) AddPresence(ch string, uid string, info *ClientInfo, opts AddPresenceOptions) (AddPresenceResult, error) {
	if err := m.checkChannel(ch); err != nil {
		return AddPresenceResult{}, err
	}
	s := m.getShard(ch)
	if opts.SkipStore {
		if !opts.EmitJoin {
			return AddPresenceResult{}, nil
		}
		if err := m.publishEvent(s, ch, presenceJoinMessage, info); err != nil {
			return AddPresenceResult{}, err
		}
		return AddPresenceResult{Joined: true}, nil
	}
	return m.addPresence(s, ch, uid, info, opts.EmitJoin)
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
	keys := []string{string(setKey), string(hashKey), string(userSetKey), string(userHashKey), string(m.markKey(s, ch)), m.sweepIndexKeyOrSlot(s, ch)}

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
	}

	return keys, args, nil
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

func (m *RedisPresenceManager) addPresence(s *RedisShard, ch string, uid string, info *ClientInfo, emitJoin bool) (AddPresenceResult, error) {
	keys, args, err := m.addPresenceScriptKeysArgs(s, ch, uid, info, emitJoin)
	if err != nil {
		return AddPresenceResult{}, err
	}
	resp := m.addPresenceScript.Exec(context.Background(), s.client, keys, args)
	s.noteError(resp.Error())
	m.holdSweep(s, resp.Error())
	if rueidis.IsRedisNil(resp.Error()) {
		return AddPresenceResult{}, nil
	}
	if resp.Error() != nil {
		return AddPresenceResult{}, resp.Error()
	}
	joined, _ := resp.AsInt64()
	return AddPresenceResult{Joined: joined == 1}, nil
}

// RemovePresence - see PresenceManager interface description.
func (m *RedisPresenceManager) RemovePresence(ch string, info *ClientInfo, opts RemovePresenceOptions) (RemovePresenceResult, error) {
	if err := m.checkChannel(ch); err != nil {
		return RemovePresenceResult{}, err
	}
	s := m.getShard(ch)
	if opts.SkipStore {
		if !opts.EmitLeave {
			return RemovePresenceResult{}, nil
		}
		if err := m.publishEvent(s, ch, presenceLeaveMessage, info); err != nil {
			return RemovePresenceResult{}, err
		}
		return RemovePresenceResult{Left: true}, nil
	}
	return m.removePresence(s, ch, info, opts.EmitLeave)
}

func (m *RedisPresenceManager) removePresenceScriptKeysArgs(s *RedisShard, ch string, info *ClientInfo, emitLeave bool) ([]string, []string, error) {
	setKey := m.presenceSetKey(s, ch)
	hashKey := m.presenceHashKey(s, ch)
	userSetKey := m.userSetKey(s, ch)
	userHashKey := m.userHashKey(s, ch)

	keys := []string{string(setKey), string(hashKey), string(userSetKey), string(userHashKey), string(m.markKey(s, ch))}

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
	args := []string{info.ClientID, info.UserID, useUserMapping, m.useHashFieldTTLArg(), boolArg(emitLeave), eventChannel, infoPayload, m.publishCommandArg(s), boolArg(m.sweepEnabled(s))}
	return keys, args, nil
}

func (m *RedisPresenceManager) removePresence(s *RedisShard, ch string, info *ClientInfo, emitLeave bool) (RemovePresenceResult, error) {
	keys, args, err := m.removePresenceScriptKeysArgs(s, ch, info, emitLeave)
	if err != nil {
		return RemovePresenceResult{}, err
	}
	resp := m.remPresenceScript.Exec(context.Background(), s.client, keys, args)
	s.noteError(resp.Error())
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
func (m *RedisPresenceManager) Presence(ch string, opts PresenceOptions) (PresenceResult, error) {
	if err := m.checkChannel(ch); err != nil {
		return PresenceResult{}, err
	}
	if opts.Limit > 0 {
		return m.presencePage(m.getShard(ch), ch, opts)
	}
	presence, err := m.presence(m.getShard(ch), ch)
	if err != nil {
		return PresenceResult{}, err
	}
	return PresenceResult{Presence: presence}, nil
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

func (m *RedisPresenceManager) presencePage(s *RedisShard, ch string, opts PresenceOptions) (PresenceResult, error) {
	if opts.Cursor != "" {
		if _, err := strconv.ParseUint(opts.Cursor, 10, 64); err != nil {
			return PresenceResult{}, ErrorBadRequest
		}
	}
	keys, args := m.presencePageScriptKeysArgs(s, ch, opts)
	client := s.client
	if m.config.ReadFromReplica {
		client = s.replicaClient
	}
	resp, err := m.presencePageScript.Exec(context.Background(), client, keys, args).ToArray()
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
	presence, err := mapStringClientInfo(entries)
	if err != nil {
		return PresenceResult{}, err
	}
	if cursor == "0" {
		cursor = ""
	}
	return PresenceResult{Presence: presence, Cursor: cursor}, nil
}

func (m *RedisPresenceManager) presenceScriptKeysArgs(s *RedisShard, ch string) ([]string, []string, error) {
	setKey := m.presenceSetKey(s, ch)
	hashKey := m.presenceHashKey(s, ch)
	keys := []string{string(setKey), string(hashKey), string(m.markKey(s, ch))}

	now := int(m.now().Unix())
	args := []string{strconv.Itoa(now), m.useHashFieldTTLArg(), boolArg(m.sweepEnabled(s))}

	return keys, args, nil
}

func (m *RedisPresenceManager) presenceStatsScriptKeysArgs(s *RedisShard, ch string) ([]string, []string, error) {
	setKey := m.presenceSetKey(s, ch)
	hashKey := m.presenceHashKey(s, ch)
	userSetKey := m.userSetKey(s, ch)
	userHashKey := m.userHashKey(s, ch)
	keys := []string{string(setKey), string(hashKey), string(userSetKey), string(userHashKey), string(m.markKey(s, ch))}

	now := int(m.now().Unix())
	args := []string{strconv.Itoa(now), m.useHashFieldTTLArg(), boolArg(m.sweepEnabled(s))}

	return keys, args, nil
}

func (m *RedisPresenceManager) presence(s *RedisShard, ch string) (map[string]*ClientInfo, error) {
	keys, args, err := m.presenceScriptKeysArgs(s, ch)
	if err != nil {
		return nil, err
	}
	client := s.client
	if m.config.ReadFromReplica {
		client = s.replicaClient
	}
	resp, err := m.presenceScript.Exec(context.Background(), client, keys, args).ToArray()
	if err != nil {
		return nil, err
	}
	return mapStringClientInfo(resp)
}

func mapStringClientInfo(result []rueidis.RedisMessage) (map[string]*ClientInfo, error) {
	if len(result)%2 != 0 {
		return nil, errors.New("mapStringClientInfo expects even number of values result")
	}
	m := make(map[string]*ClientInfo, len(result)/2)
	for i := 0; i < len(result); i += 2 {
		key, err := result[i].ToString()
		if err != nil {
			return nil, errors.New("key is not string")
		}
		value, err := result[i+1].ToString()
		if err != nil {
			return nil, errors.New("value is not string")
		}
		var f protocol.ClientInfo
		err = f.UnmarshalCF(convert.StringToBytes(value))
		if err != nil {
			return nil, errors.New("can not unmarshal value to ClientInfo")
		}
		m[key] = infoFromProto(&f)
	}
	return m, nil
}

func (m *RedisPresenceManager) presenceStats(s *RedisShard, ch string) (PresenceStats, error) {
	keys, args, err := m.presenceStatsScriptKeysArgs(s, ch)
	if err != nil {
		return PresenceStats{}, err
	}
	client := s.client
	if m.config.ReadFromReplica {
		client = s.replicaClient
	}

	replies, err := m.presenceStatsScript.Exec(context.Background(), client, keys, args).ToArray()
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
func (m *RedisPresenceManager) PresenceStats(ch string) (PresenceStats, error) {
	if err := m.checkChannel(ch); err != nil {
		return PresenceStats{}, err
	}
	if m.config.EnableUserMapping != nil && m.config.EnableUserMapping(ch) {
		return m.presenceStats(m.getShard(ch), ch)
	}

	presence, err := m.presence(m.getShard(ch), ch)
	if err != nil {
		return PresenceStats{}, err
	}

	numClients := len(presence)
	numUsers := 0
	uniqueUsers := map[string]struct{}{}

	for _, info := range presence {
		userID := info.UserID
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
		return m.presenceKey(s, ch, ".presence.jl.expire.")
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
