//go:build integration

package centrifuge

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/redis/rueidis"
	"github.com/stretchr/testify/require"
)

type lineageRedisTest struct {
	Name       string
	UseCluster bool
	Port       int
	// Gate: the server can use the script-cache gate (Redis 7+, Valkey).
	Gate bool
}

var lineageRedisTests = []lineageRedisTest{
	{"rd_single", false, 6379, true},
	{"vk_single", false, 16379, true},
	{"df_single", false, 36379, false},
	{"rd_cluster", true, 7001, true},
	{"vk_cluster", true, 17000, true},
}

func newLineageTestBroker(t *testing.T, tt lineageRedisTest, allowInfo bool) *RedisBroker {
	t.Helper()
	return newLineageTestBrokerPrefix(t, tt, allowInfo, getUniquePrefix())
}

func newLineageTestBrokerPrefix(t *testing.T, tt lineageRedisTest, allowInfo bool, prefix string) *RedisBroker {
	t.Helper()
	return newLineageTestBrokerProbe(t, tt, allowInfo, prefix, true)
}

// newLineageTestBrokerProbe is newLineageTestBrokerPrefix with the idle probe
// on or off. A test counting the rotations of a node turns it off: in Redis
// Cluster the probe calls every primary, and on a server whose scripts the
// test flushed it rotates too.
func newLineageTestBrokerProbe(t *testing.T, tt lineageRedisTest, allowInfo bool, prefix string, probe bool) *RedisBroker {
	t.Helper()
	node := testNode(t)
	var conf RedisShardConfig
	if tt.UseCluster {
		var addrs []string
		for i := 0; i < 3; i++ {
			addrs = append(addrs, net.JoinHostPort("127.0.0.1", strconv.Itoa(tt.Port+i)))
		}
		conf = RedisShardConfig{ClusterAddresses: addrs, IOTimeout: 10 * time.Second}
	} else {
		conf = testSingleRedisConf(tt.Port)
	}
	s, err := NewRedisShard(node, conf)
	require.NoError(t, err)
	// Before the broker starts: the probe starts with the gate.
	s.lineageFor(prefix).noProbeForTest = !probe
	b, err := NewRedisBroker(node, RedisBrokerConfig{
		Prefix:                   prefix,
		Shards:                   []*RedisShard{s},
		DetectLostWrites:         true,
		DetectLostWritesWithInfo: allowInfo,
	})
	require.NoError(t, err)
	closeReplaced(node.broker)
	node.SetBroker(b)
	require.NoError(t, node.Run())
	addCleanup(t, func() {
		_ = node.Shutdown(context.Background())
		stopRedisBroker(b)
	})
	return b
}

// primaries returns a client per primary of the shard (the shard client
// outside Redis Cluster).
func lineagePrimaries(t *testing.T, s *RedisShard) []rueidis.Client {
	t.Helper()
	if !s.isCluster {
		return []rueidis.Client{s.client}
	}
	var out []rueidis.Client
	for _, c := range s.client.Nodes() {
		role, err := c.Do(context.Background(), c.B().Role().Build()).ToArray()
		require.NoError(t, err)
		r, _ := role[0].ToString()
		if r == "master" {
			out = append(out, c)
		}
	}
	require.NotEmpty(t, out)
	return out
}

// flushScripts empties the script cache of every primary: what a restart or a
// promotion leaves behind.
func flushScripts(t *testing.T, s *RedisShard) {
	t.Helper()
	for _, c := range lineagePrimaries(t, s) {
		require.NoError(t, c.Do(context.Background(), c.B().ScriptFlush().Build()).Error())
	}
}

func lineagePublish(t *testing.T, b *RedisBroker, ch string, n int) StreamPosition {
	t.Helper()
	var sp StreamPosition
	for i := 0; i < n; i++ {
		res, err := b.Publish(context.Background(), ch, []byte(`{"n":`+strconv.Itoa(i)+`}`), PublishOptions{
			HistorySize: 10, HistoryTTL: time.Minute,
		})
		require.NoError(t, err)
		sp = res.StreamPosition
	}
	return sp
}

func TestRedisLineage_Mode(t *testing.T) {
	for _, tt := range lineageRedisTests {
		t.Run(tt.Name, func(t *testing.T) {
			b := newLineageTestBroker(t, tt, false)
			s := b.shards[0].shard
			mode, err := b.lin(s).mode(context.Background(), b.config.DetectLostWritesWithInfo)
			require.NoError(t, err)
			if tt.Gate {
				require.Equal(t, lineageGate, mode)
			} else {
				require.Equal(t, lineageNone, mode, "no INFO without DetectLostWritesWithInfo")
			}
		})
	}
}

func TestRedisLineage_DragonflyWithInfo(t *testing.T) {
	tt := lineageRedisTest{"df_single", false, 36379, false}
	b := newLineageTestBroker(t, tt, true)
	s := b.shards[0].shard
	mode, err := b.lin(s).mode(context.Background(), true)
	require.NoError(t, err)
	require.Equal(t, lineageInfo, mode)

	ch := "lineage_df_" + randString(6)
	sp := lineagePublish(t, b, ch, 2)
	require.Equal(t, uint64(2), sp.Offset)
	stamp, err := s.client.Do(context.Background(), s.client.B().Hget().Key(string(b.historyMetaKey(s, ch))).Field(lineageStampInfo).Build()).ToString()
	require.NoError(t, err)
	require.Equal(t, byte('r'), stamp[0], "stamped with master_replid")
}

// A new lineage (a script cache emptied by a restart or a promotion) starts a
// new epoch for every stream on the server.
func TestRedisLineage_NewLineageStartsNewEpoch(t *testing.T) {
	for _, tt := range lineageRedisTests {
		if !tt.Gate {
			continue
		}
		t.Run(tt.Name, func(t *testing.T) {
			b := newLineageTestBroker(t, tt, false)
			s := b.shards[0].shard
			ch := "lineage_new_" + randString(6)

			before := lineagePublish(t, b, ch, 3)
			require.Equal(t, uint64(3), before.Offset)

			// The same lineage keeps the epoch.
			same := lineagePublish(t, b, ch, 1)
			require.Equal(t, before.Epoch, same.Epoch)
			require.Equal(t, uint64(4), same.Offset)

			m := b.node.metrics
			resets := counterValue(t, m.redisPotentialLostWritesEpochResets.WithLabelValues(b.config.Name, "stream", "script_cache"))
			detections := counterValue(t, m.redisPotentialLostWritesDetections.WithLabelValues(b.config.Name, "restart_or_failover"))

			flushScripts(t, s)

			// A read after the new lineage gives a new epoch and drops the old history.
			pubs, sp, err := b.History(context.Background(), ch, HistoryOptions{Filter: HistoryFilter{Limit: -1}})
			require.NoError(t, err)
			require.NotEqual(t, before.Epoch, sp.Epoch)
			require.GreaterOrEqual(t, counterValue(t, m.redisPotentialLostWritesEpochResets.WithLabelValues(b.config.Name, "stream", "script_cache")), resets+1, "the reset stream is counted")
			require.GreaterOrEqual(t, counterValue(t, m.redisPotentialLostWritesDetections.WithLabelValues(b.config.Name, "restart_or_failover")), detections+1, "the new lineage is counted")
			require.Zero(t, sp.Offset)
			require.Empty(t, pubs)

			after := lineagePublish(t, b, ch, 1)
			require.Equal(t, sp.Epoch, after.Epoch)
			require.Equal(t, uint64(1), after.Offset)
		})
	}
}

// centrifugo#1319: a lossy failover keeps the epoch and moves the top offset
// back. Emulated by rolling the offset back together with a new lineage: the
// next publication must not reuse an offset under the old epoch.
func TestRedisLineage_LossyFailoverEmulated(t *testing.T) {
	for _, tt := range lineageRedisTests {
		if !tt.Gate {
			continue
		}
		t.Run(tt.Name, func(t *testing.T) {
			b := newLineageTestBroker(t, tt, false)
			s := b.shards[0].shard
			ch := "lineage_loss_" + randString(6)
			before := lineagePublish(t, b, ch, 6)

			metaKey := string(b.historyMetaKey(s, ch))
			require.NoError(t, s.client.Do(context.Background(), s.client.B().Hset().Key(metaKey).FieldValue().FieldValue("s", "3").Build()).Error())
			flushScripts(t, s)

			after := lineagePublish(t, b, ch, 1)
			require.NotEqual(t, before.Epoch, after.Epoch, "a reused offset under the old epoch would be skipped by live clients")
			require.Equal(t, uint64(1), after.Offset)

			// A client holding the old position doesn't recover across the new epoch.
			_, sp, err := b.History(context.Background(), ch, HistoryOptions{Filter: HistoryFilter{Since: &before, Limit: -1}})
			require.NoError(t, err)
			require.NotEqual(t, before.Epoch, sp.Epoch)
		})
	}
}

// Metas written before lineage detection (no stamp) are adopted, not reset.
func TestRedisLineage_AdoptsUnstampedMeta(t *testing.T) {
	for _, tt := range lineageRedisTests {
		if !tt.Gate {
			continue
		}
		t.Run(tt.Name, func(t *testing.T) {
			b := newLineageTestBroker(t, tt, false)
			s := b.shards[0].shard
			ch := "lineage_adopt_" + randString(6)
			metaKey := string(b.historyMetaKey(s, ch))
			require.NoError(t, s.client.Do(context.Background(),
				s.client.B().Hset().Key(metaKey).FieldValue().FieldValue("e", "oldepoch").FieldValue("s", "5").Build()).Error())

			sp := lineagePublish(t, b, ch, 1)
			require.Equal(t, "oldepoch", sp.Epoch)
			require.Equal(t, uint64(6), sp.Offset)
			stamp, err := s.client.Do(context.Background(), s.client.B().Hget().Key(metaKey).Field("i").Build()).ToString()
			require.NoError(t, err)
			require.NotEmpty(t, stamp)
		})
	}
}

// A lost token key (eviction, a manual delete) can't let a stale meta pass.
// Outside Redis Cluster nothing else vouches for the server: a new token, a new
// epoch. In Redis Cluster other slots of the server still hold its token and
// marker, so its lineage is intact: the slot is adopted and keeps its epoch.
func TestRedisLineage_TokenKeyLost(t *testing.T) {
	for _, tt := range lineageRedisTests {
		if !tt.Gate {
			continue
		}
		t.Run(tt.Name, func(t *testing.T) {
			b := newLineageTestBroker(t, tt, false)
			s := b.shards[0].shard
			ch := "lineage_token_" + randString(6)
			before := lineagePublish(t, b, ch, 2)
			tokenKey := b.lin(s).tokenKey(string(b.historyMetaKey(s, ch)))
			require.NoError(t, s.client.Do(context.Background(), s.client.B().Del().Key(tokenKey).Build()).Error())
			after := lineagePublish(t, b, ch, 1)
			if tt.UseCluster {
				require.Equal(t, before.Epoch, after.Epoch, "the server's lineage is intact")
				require.Equal(t, uint64(3), after.Offset)
			} else {
				require.NotEqual(t, before.Epoch, after.Epoch)
				require.Equal(t, uint64(1), after.Offset)
			}
		})
	}
}

// A new broker on the same lineage (a Centrifugo restart or upgrade) keeps
// every epoch: the marker script is still loaded, so scripts missing on the
// server (a newer version's) load without a rotation.
func TestRedisLineage_SameLineageKeepsEpoch(t *testing.T) {
	for _, tt := range lineageRedisTests {
		if !tt.Gate {
			continue
		}
		t.Run(tt.Name, func(t *testing.T) {
			b1 := newLineageTestBroker(t, tt, false)
			ch := "lineage_restart_" + randString(6)
			before := lineagePublish(t, b1, ch, 2)

			s1 := b1.shards[0].shard
			tokenKey := b1.lin(s1).tokenKey(string(b1.historyMetaKey(s1, ch)))
			token, err := s1.client.Do(context.Background(), s1.client.B().Hget().Key(tokenKey).Field("t").Build()).ToString()
			require.NoError(t, err)
			for _, c := range lineagePrimaries(t, s1) {
				require.NoError(t, c.Do(context.Background(), c.B().ScriptFlush().Build()).Error())
				require.NoError(t, c.Do(context.Background(), c.B().ScriptLoad().Script(lineageMarkerSource(token)).Build()).Error())
			}

			b2 := newLineageTestBrokerPrefix(t, tt, false, b1.config.Prefix)
			after := lineagePublish(t, b2, ch, 1)
			require.Equal(t, before.Epoch, after.Epoch)
			require.Equal(t, uint64(3), after.Offset)
		})
	}
}

// sentinelSetupPorts finds the primary and a replica of the Sentinel setup
// (ports 6380-6382).
func sentinelSetupPorts(t *testing.T) (primary, replica int) {
	t.Helper()
	for _, port := range []int{6380, 6381, 6382} {
		c, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{"127.0.0.1:" + strconv.Itoa(port)}, DisableCache: true})
		if err != nil {
			continue
		}
		hello, err := c.Do(context.Background(), c.B().Hello().Build()).AsMap()
		c.Close()
		if err != nil {
			continue
		}
		if parseHelloReply(helloFields(hello)).primary {
			if primary == 0 {
				primary = port
			}
		} else if replica == 0 {
			replica = port
		}
	}
	if primary == 0 || replica == 0 {
		t.Skip("no Sentinel setup with a primary and a replica")
	}
	return primary, replica
}

// The gate relies on a replica never holding the primary's scripts. Pinned for
// the Redis version in CI: the Sentinel setup has a primary on 6380 and
// replicas on 6381, 6382.
func TestRedisLineage_ReplicaHasNoScripts(t *testing.T) {
	pPort, rPort := sentinelSetupPorts(t)
	primary, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{"127.0.0.1:" + strconv.Itoa(pPort)}, DisableCache: true})
	require.NoError(t, err)
	defer primary.Close()
	replica, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{"127.0.0.1:" + strconv.Itoa(rPort)}, DisableCache: true})
	require.NoError(t, err)
	defer replica.Close()

	ctx := context.Background()
	hello, err := primary.Do(ctx, primary.B().Hello().Build()).AsMap()
	require.NoError(t, err)
	if !parseHelloReply(helloFields(hello)).gateCapable {
		t.Skip("server can't use the gate")
	}

	src := "return 'lineage-replica-probe-" + randString(8) + "'"
	sha, err := primary.Do(ctx, primary.B().ScriptLoad().Script(src).Build()).ToString()
	require.NoError(t, err)
	_, err = primary.Do(ctx, primary.B().Eval().Script(src+" -- eval").Numkeys(0).Build()).ToString()
	require.NoError(t, err)
	// The server computes the digest: SHA-1 is unavailable here in FIPS-only mode.
	evalSha, err := primary.Do(ctx, primary.B().Eval().Script(lineageSha1Source).Numkeys(0).Arg(src+" -- eval").Build()).ToString()
	require.NoError(t, err)
	// Replication is asynchronous: let it catch up with a write first.
	probeKey := "lineage-probe-" + randString(8)
	require.NoError(t, primary.Do(ctx, primary.B().Set().Key(probeKey).Value("1").Ex(time.Minute).Build()).Error())
	require.Eventually(t, func() bool {
		v, err := replica.Do(ctx, replica.B().Get().Key(probeKey).Build()).ToString()
		return err == nil && v == "1"
	}, 5*time.Second, 50*time.Millisecond)

	exists, err := replica.Do(ctx, replica.B().ScriptExists().Sha1(sha, evalSha).Build()).AsIntSlice()
	require.NoError(t, err)
	require.Equal(t, []int64{0, 0}, exists, "a replica must never hold the primary's scripts, or the lineage gate can't see promotions")
}

// Another node rotated the token: this node's scripts get a LINEAGE error and
// it follows the server's token without rotating again.
func TestRedisLineage_FollowsTokenOfAnotherNode(t *testing.T) {
	for _, tt := range lineageRedisTests {
		if !tt.Gate {
			continue
		}
		t.Run(tt.Name, func(t *testing.T) {
			// Without b1's idle probe: it would rotate on the other primaries
			// of a cluster, whose scripts are flushed below too.
			b1 := newLineageTestBrokerProbe(t, tt, false, getUniquePrefix(), false)
			ch := "lineage_follow_" + randString(6)
			lineagePublish(t, b1, ch, 1)

			b2 := newLineageTestBrokerPrefix(t, tt, false, b1.config.Prefix)
			s2 := b2.shards[0].shard
			flushScripts(t, s2)
			// b2 opens the gate first: a rotation and a new epoch.
			after := lineagePublish(t, b2, ch, 1)
			require.Equal(t, uint64(1), after.Offset)

			before := lineageRotations(b1)
			// b1 still knows the old token: LINEAGE error, then the new token's scripts.
			sp := lineagePublish(t, b1, ch, 1)
			require.Equal(t, after.Epoch, sp.Epoch)
			require.Equal(t, uint64(2), sp.Offset)
			require.Equal(t, before, lineageRotations(b1), "following a token is not a rotation")
		})
	}
}

// A server that isn't a primary never gets our scripts loaded (a demoted
// server keeps its script cache): the gate refuses.
func TestRedisLineage_GateRefusesReplica(t *testing.T) {
	_, rPort := sentinelSetupPorts(t)
	node := testNode(t)
	s, err := NewRedisShard(node, testSingleRedisConf(rPort)) // a replica of the Sentinel setup
	require.NoError(t, err)
	defer s.Close()
	hello, err := s.client.Do(context.Background(), s.client.B().Hello().Build()).AsMap()
	require.NoError(t, err)
	kind := parseHelloReply(helloFields(hello))
	if kind.primary || !kind.gateCapable {
		t.Skip("the replica is not a gate-capable server")
	}
	l := s.lineageFor("lineage_test")
	err = l.open(context.Background(), l.keyForSlot(0), false, "", "")
	require.ErrorIs(t, err, errLineageGate)
	require.Contains(t, err.Error(), "not a primary")
}

// A slot migrated in from another server carries that server's token (its
// token key moves with it). The gate adopts it under this server's token,
// keeping its streams, instead of resetting every slot of the server.
func TestRedisLineage_MigratedSlotAdopted(t *testing.T) {
	for _, tt := range lineageRedisTests {
		if !tt.Gate || !tt.UseCluster {
			continue
		}
		for _, served := range []bool{true, false} {
			name := tt.Name + "/source_served"
			if !served {
				name = tt.Name + "/source_gone"
			}
			t.Run(name, func(t *testing.T) {
				b := newLineageTestBroker(t, tt, false)
				s := b.shards[0].shard
				ctx := context.Background()
				ch := "lineage_migrated_" + randString(6)
				other := "lineage_migrated_other_" + randString(6)
				before := lineagePublish(t, b, ch, 2)
				otherBefore := lineagePublish(t, b, other, 1)

				// Emulate the migration: the slot's token key and the meta carry a
				// foreign token - one another primary still serves (its marker is
				// loaded there), or one nobody serves any more.
				foreign := "gforeign" + randString(6)
				metaKey := string(b.historyMetaKey(s, ch))
				tokenKey := b.lin(s).tokenKey(metaKey)
				if served {
					loadMarkerOnOtherPrimaries(t, s, metaKey, foreign)
				}
				require.NoError(t, s.client.Do(ctx, s.client.B().Hset().Key(tokenKey).FieldValue().FieldValue("t", foreign).Build()).Error())
				require.NoError(t, s.client.Do(ctx, s.client.B().Hset().Key(metaKey).FieldValue().FieldValue("i", foreign).Build()).Error())

				after := lineagePublish(t, b, ch, 1)
				if !served {
					require.NotEqual(t, before.Epoch, after.Epoch, "a slot whose lineage nobody serves restarts")
					require.Equal(t, uint64(1), after.Offset)
					return
				}
				require.Equal(t, before.Epoch, after.Epoch, "a migrated slot keeps its streams")
				require.Equal(t, uint64(3), after.Offset)
				value, err := s.client.Do(ctx, s.client.B().Hget().Key(tokenKey).Field("t").Build()).ToString()
				require.NoError(t, err)
				tok, anc := parseTokenValue(value)
				require.NotEqual(t, foreign, tok)
				require.Equal(t, foreign, anc, "the foreign token is the ancestor")

				otherAfter := lineagePublish(t, b, other, 1)
				if redisKeySlot(string(b.historyMetaKey(s, other))) != redisKeySlot(metaKey) {
					require.Equal(t, otherBefore.Epoch, otherAfter.Epoch, "other slots of the server are untouched")
				}
			})
		}
	}
}

// loadMarkerOnOtherPrimaries loads the marker script of token on every
// cluster node except the one serving key: the lineage of token is served
// elsewhere.
func loadMarkerOnOtherPrimaries(t *testing.T, s *RedisShard, key, token string) {
	t.Helper()
	ctx := context.Background()
	slot := int64(redisKeySlot(key))
	raw, err := s.client.Do(ctx, s.client.B().ClusterSlots().Build()).ToArray()
	require.NoError(t, err)
	owner := ""
	for _, r := range raw {
		e, _ := r.ToArray()
		lo, _ := e[0].AsInt64()
		hi, _ := e[1].AsInt64()
		if slot >= lo && slot <= hi {
			m, _ := e[2].ToArray()
			host, _ := m[0].ToString()
			port, _ := m[1].AsInt64()
			owner = net.JoinHostPort(host, strconv.FormatInt(port, 10))
		}
	}
	require.NotEmpty(t, owner)
	loaded := 0
	for addr, c := range s.client.Nodes() {
		if addr == owner {
			continue
		}
		require.NoError(t, c.Do(ctx, c.B().ScriptLoad().Script(lineageMarkerSource(token)).Build()).Error())
		loaded++
	}
	require.Positive(t, loaded)
}

// Without DetectLostWrites the broker works as it did before the
// option existed: it creates no lineage key, stamps no meta, opens no gate,
// watches no offsets, and a new script cache (a restart, a failover) keeps the
// epoch. Only the startup report talks to the server (to tell whether the
// option would work there), without touching the detection state.
func TestRedisLineage_OffByDefault(t *testing.T) {
	node := testNode(t)
	b := NewTestRedisBroker(t, node, getUniquePrefix(), true, 6379)
	addCleanup(t, func() { _ = node.Shutdown(context.Background()); stopRedisBroker(b) })
	s := b.shards[0].shard
	ch := "lineage_off_" + randString(6)

	before := lineagePublish(t, b, ch, 2)
	ctx := context.Background()
	exists, err := s.client.Do(ctx, s.client.B().Exists().Key(b.lin(s).anyTokenKey()).Build()).AsInt64()
	require.NoError(t, err)
	require.Zero(t, exists, "no lineage key")
	stamp := s.client.Do(ctx, s.client.B().Hget().Key(string(b.historyMetaKey(s, ch))).Field(lineageStampGate).Build())
	require.True(t, rueidis.IsRedisNil(stamp.Error()), "no stamp in the meta")

	l := b.lin(s)
	l.kindMu.Lock()
	asked := l.kindDone
	l.kindMu.Unlock()
	require.False(t, asked, "the detection state is untouched")
	require.False(t, l.gateMode())
	require.Nil(t, b.watermarks)

	flushScripts(t, s)
	after := lineagePublish(t, b, ch, 1)
	require.Equal(t, before.Epoch, after.Epoch, "no detection: the epoch is kept")
	require.Equal(t, before.Offset+1, after.Offset)
}

// At start each broker logs one line with the state of the options, the
// detection in use and whether the server supports each detection - also with
// the options off. The CI Redis (7+, default user) supports both.
func TestRedisLineage_StartupReport(t *testing.T) {
	for _, detect := range []bool{false, true} {
		t.Run(fmt.Sprintf("detect=%v", detect), func(t *testing.T) {
			var mu sync.Mutex
			var report *LogEntry
			node, err := New(Config{LogLevel: LogLevelInfo, LogHandler: func(e LogEntry) {
				if e.Message == "redis potential lost writes detection" {
					mu.Lock()
					report = &e
					mu.Unlock()
				}
			}})
			require.NoError(t, err)
			s, err := NewRedisShard(node, testSingleRedisConf(6379))
			require.NoError(t, err)
			b, err := NewRedisBroker(node, RedisBrokerConfig{
				Name:             "reported",
				Prefix:           getUniquePrefix(),
				Shards:           []*RedisShard{s},
				DetectLostWrites: detect,
			})
			require.NoError(t, err)
			node.SetBroker(b)
			require.NoError(t, node.Run())
			addCleanup(t, func() { _ = node.Shutdown(context.Background()); stopRedisBroker(b) })

			require.Eventually(t, func() bool {
				mu.Lock()
				defer mu.Unlock()
				return report != nil
			}, 10*time.Second, 20*time.Millisecond)
			mu.Lock()
			defer mu.Unlock()
			require.Equal(t, LogLevelInfo, report.Level)
			f := report.Fields
			require.Equal(t, "broker", f["broker"])
			require.Equal(t, "reported", f["broker_name"])
			require.Equal(t, detect, f["detect_lost_writes"])
			require.Equal(t, false, f["detect_lost_writes_with_info"])
			if detect {
				require.Equal(t, "script_cache", f["detection"])
			} else {
				require.Equal(t, "off", f["detection"])
			}
			require.Equal(t, "supported", f["script_cache"])
			require.Equal(t, "supported", f["info"])
			require.NotEmpty(t, f["server"])
		})
	}
}

// Closing the brokers right after start stops their startup reports and waits
// for them: no report runs past Close, so none holds a shard connection while
// the shard closes. A report cut short logs nothing.
func TestRedisLineage_CloseStopsStartupReport(t *testing.T) {
	var mu sync.Mutex
	closed := false
	var late []string
	node, err := New(Config{LogLevel: LogLevelInfo, LogHandler: func(e LogEntry) {
		if e.Message != "redis potential lost writes detection" {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if closed {
			late = append(late, fmt.Sprint(e.Fields["broker"], "/", e.Fields["broker_name"]))
		}
	}})
	require.NoError(t, err)
	s, err := NewRedisShard(node, testSingleRedisConf(6379))
	require.NoError(t, err)
	prefix := getUniquePrefix()
	b, err := NewRedisBroker(node, RedisBrokerConfig{
		Name: "closing", Prefix: prefix, Shards: []*RedisShard{s}, DetectLostWrites: true,
	})
	require.NoError(t, err)
	mb, err := NewRedisMapBroker(node, RedisMapBrokerConfig{
		Name: "closing", Prefix: prefix, Shards: []*RedisShard{s}, DetectLostWrites: true,
	})
	require.NoError(t, err)
	node.SetBroker(b)
	node.SetMapBroker(mb)
	require.NoError(t, node.Run())

	require.NoError(t, b.Close(context.Background()))
	require.NoError(t, mb.Close(context.Background()))
	mu.Lock()
	closed = true
	mu.Unlock()

	// After Close a report doesn't start, and one with its context cancelled
	// (what Close does to a running one) logs nothing.
	l := b.lin(s)
	b.reports.start(func(ctx context.Context) {
		l.reportEnvironment(ctx, node, "broker", "after_close", true, false)
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	l.reportEnvironment(ctx, node, "broker", "cancelled", true, false)

	_ = node.Shutdown(context.Background())
	s.Close()
	mu.Lock()
	defer mu.Unlock()
	require.Empty(t, late, "no report after Close")
}

func TestSupportText(t *testing.T) {
	require.Equal(t, "supported", supportText(nil))
	require.Equal(t, "not supported: a; b", supportText([]string{"a", "b"}))
}

// An ACL user limited to the keys of the prefix can use the brokers, with
// detection off (the scripts get the same keys as before the lineage existed)
// and on (the lineage key starts with the prefix, in Redis Cluster too).
func TestRedisLineage_ACLUserLimitedToPrefix(t *testing.T) {
	for _, tt := range lineageRedisTests {
		if !tt.Gate {
			continue // Dragonfly: no ACL key patterns assumed.
		}
		for _, detect := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/detect=%v", tt.Name, detect), func(t *testing.T) {
				testLineageACLUserLimitedToPrefix(t, tt, detect)
			})
		}
	}
}

func testLineageACLUserLimitedToPrefix(t *testing.T, tt lineageRedisTest, detect bool) {
	var conf RedisShardConfig
	if tt.UseCluster {
		var addrs []string
		for i := 0; i < 3; i++ {
			addrs = append(addrs, net.JoinHostPort("127.0.0.1", strconv.Itoa(tt.Port+i)))
		}
		conf = RedisShardConfig{ClusterAddresses: addrs, IOTimeout: 10 * time.Second}
	} else {
		conf = testSingleRedisConf(tt.Port)
	}
	prefix := getUniquePrefix()
	user, password := "acl_"+randString(8), randString(16)

	adminNode := testNode(t)
	admin, err := NewRedisShard(adminNode, conf)
	require.NoError(t, err)
	ctx := context.Background()
	for _, c := range lineagePrimaries(t, admin) {
		require.NoError(t, c.Do(ctx, c.B().AclSetuser().Username(user).Rule(
			"on", ">"+password, "~"+prefix+"*", "~", "&*", "+@all").Build()).Error())
	}
	addCleanup(t, func() {
		for _, c := range lineagePrimaries(t, admin) {
			_ = c.Do(ctx, c.B().AclDeluser().Username(user).Build()).Error()
		}
		admin.Close()
	})

	// "~" allows the empty key: outside Redis Cluster the map broker passes
	// "" for keys it doesn't use, as it did before the lineage existed.
	conf.AuthCredentialsFn = nil
	conf.User, conf.Password = user, password
	node := testNode(t)
	node.config.Map.GetMapChannelOptions = func(string) MapChannelOptions {
		return MapChannelOptions{Mode: MapModeRecoverable, StreamSize: 100, StreamTTL: time.Minute, MetaTTL: time.Hour, KeyTTL: time.Minute}
	}
	s, err := NewRedisShard(node, conf)
	require.NoError(t, err)
	b, err := NewRedisBroker(node, RedisBrokerConfig{
		Prefix:           prefix,
		Shards:           []*RedisShard{s},
		DetectLostWrites: detect,
	})
	require.NoError(t, err)
	closeReplaced(node.broker)
	node.SetBroker(b)
	require.NoError(t, node.Run())
	addCleanup(t, func() {
		_ = node.Shutdown(context.Background())
		stopRedisBroker(b)
	})

	ch := "acl_" + randString(6)
	sp := lineagePublish(t, b, ch, 2)
	require.Equal(t, uint64(2), sp.Offset)
	pubs, hsp, err := b.History(context.Background(), ch, HistoryOptions{Filter: HistoryFilter{Limit: -1}})
	require.NoError(t, err)
	require.Len(t, pubs, 2)
	require.Equal(t, sp, hsp)

	mapConf := RedisMapBrokerConfig{
		Prefix:           prefix,
		Shards:           []*RedisShard{s},
		DetectLostWrites: detect,
	}
	if tt.UseCluster {
		mapConf.NumShardedPubSubPartitions = 16
	}
	mb, err := NewRedisMapBroker(node, mapConf)
	require.NoError(t, err)
	addCleanup(t, func() { _ = mb.Close(context.Background()) })
	_, err = mb.Publish(ctx, ch, "k", MapPublishOptions{Data: []byte("v")})
	require.NoError(t, err)
	state, err := mb.ReadState(ctx, ch, MapReadStateOptions{Limit: 100})
	require.NoError(t, err)
	require.Len(t, state.Publications, 1)
	stream, err := mb.ReadStream(ctx, ch, MapReadStreamOptions{Filter: StreamFilter{Limit: -1}})
	require.NoError(t, err)
	require.Equal(t, state.Position, stream.Position)
}

// A server's first lineage (no lineage key yet) is no detection: nothing
// that could have lost writes happened, so it isn't counted and logged as one.
func TestRedisLineage_FirstUseIsNotADetection(t *testing.T) {
	b := newLineageTestBroker(t, lineageRedisTests[0], false)
	m := b.node.metrics
	before := counterValue(t, m.redisPotentialLostWritesDetections.WithLabelValues(b.config.Name, "restart_or_failover"))
	lineagePublish(t, b, "lineage_first_"+randString(6), 1)
	require.Equal(t, before, counterValue(t, m.redisPotentialLostWritesDetections.WithLabelValues(b.config.Name, "restart_or_failover")))

	// A restart afterwards is one.
	flushScripts(t, b.shards[0].shard)
	lineagePublish(t, b, "lineage_first_"+randString(6), 1)
	require.Equal(t, before+1, counterValue(t, m.redisPotentialLostWritesDetections.WithLabelValues(b.config.Name, "restart_or_failover")))
}

// A shard keeps its own copy of the configured addresses: the client
// shuffles the addresses it gets in place, and shards made from one
// configuration read theirs concurrently (the startup report).
func TestRedisShard_ConfiguredAddressesUntouched(t *testing.T) {
	addrs := []string{"127.0.0.1:7001", "127.0.0.1:7002", "127.0.0.1:7003"}
	conf := RedisShardConfig{ClusterAddresses: addrs, IOTimeout: 10 * time.Second}
	for i := 0; i < 20; i++ {
		s, err := NewRedisShard(nil, conf)
		require.NoError(t, err)
		s.Close()
	}
	require.Equal(t, []string{"127.0.0.1:7001", "127.0.0.1:7002", "127.0.0.1:7003"}, addrs)
}

// In Redis Cluster the startup report checks the script cache on one
// connection to a primary: a keyless SCRIPT LOAD could reach another node than
// the EVALSHA after it, and the report said "EVALSHA failed: NOSCRIPT".
func TestRedisLineage_ReportScriptChecksOnOneNode(t *testing.T) {
	for _, tt := range lineageRedisTests {
		if !tt.UseCluster {
			continue
		}
		t.Run(tt.Name, func(t *testing.T) {
			b := newLineageTestBroker(t, tt, false)
			s := b.shards[0].shard
			ctx := context.Background()
			for i := 0; i < 10; i++ {
				flushScripts(t, s)
				l := s.lineageFor(getUniquePrefix())
				kind, err := l.helloKind(ctx)
				require.NoError(t, err)
				require.Empty(t, l.scriptCacheSupport(ctx, kind, nil))
			}
		})
	}
}

// DetectLostWritesWithInfo turns on detection by itself, in the broker and the
// map broker: it is detection too, with INFO.
func TestRedisLineage_WithInfoAloneTurnsDetectionOn(t *testing.T) {
	node := testNode(t)
	s, err := NewRedisShard(node, testSingleRedisConf(6379))
	require.NoError(t, err)
	addCleanup(t, s.Close)

	b, err := NewRedisBroker(node, RedisBrokerConfig{
		Prefix:                   getUniquePrefix(),
		Shards:                   []*RedisShard{s},
		DetectLostWritesWithInfo: true,
	})
	require.NoError(t, err)
	addCleanup(t, func() { _ = b.Close(context.Background()) })
	require.True(t, b.config.DetectLostWrites)
	require.NotNil(t, b.watermarks)

	e, err := NewRedisMapBroker(node, RedisMapBrokerConfig{
		Prefix:                   getUniquePrefix(),
		Shards:                   []*RedisShard{s},
		DetectLostWritesWithInfo: true,
	})
	require.NoError(t, err)
	addCleanup(t, func() { _ = e.Close(context.Background()) })
	require.True(t, e.conf.DetectLostWrites)
	require.NotNil(t, e.watermarks)
}

// Nodes opening the gate of a server with no lineage at the same time rotate
// its token once. A node writing a new token must have loaded its marker
// first: a node opening the gate in between would find the token without its
// marker, take it for a restart, and rotate again - new epochs for nothing.
func TestRedisLineage_ConcurrentOpenRotatesOnce(t *testing.T) {
	for _, tt := range []lineageRedisTest{{"rd_single", false, 6379, true}, {"rd_cluster", true, 7001, true}} {
		t.Run(tt.Name, func(t *testing.T) {
			for round := 0; round < 20; round++ {
				// A subtest per round: its nodes close when it ends.
				t.Run(strconv.Itoa(round), func(t *testing.T) {
					prefix := getUniquePrefix()
					const numNodes = 6
					brokers := make([]*RedisBroker, numNodes)
					for i := range brokers {
						brokers[i] = newLineageTestBrokerPrefix(t, tt, false, prefix)
					}
					ch := "concurrent_open_" + randString(6)
					start := make(chan struct{})
					errCh := make(chan error, numNodes)
					for _, b := range brokers {
						go func(b *RedisBroker) {
							<-start
							_, err := b.Publish(context.Background(), ch, []byte(`{}`), PublishOptions{HistorySize: 10, HistoryTTL: time.Minute})
							errCh <- err
						}(b)
					}
					close(start)
					for range brokers {
						require.NoError(t, <-errCh)
					}
					rotations := 0
					for _, b := range brokers {
						l := b.lin(b.shards[0].shard)
						l.stats.mu.Lock()
						rotations += l.stats.rotations
						l.stats.mu.Unlock()
					}
					require.Equal(t, 1, rotations, "the first use rotates once, by one node")
				})
			}
		})
	}
}

// A gated script whose digest can't be had (FIPS mode asks the server, here
// refused by an ACL) fails with errLineageGate: an error of the gate,
// not of the script, so a caller may run the script without the gate.
func TestRedisLineage_DigestErrorIsGateError(t *testing.T) {
	admin, err := NewRedisShard(nil, testSingleRedisConf(0))
	require.NoError(t, err)
	defer admin.Close()
	user := "lineage_digest_" + strconv.FormatInt(time.Now().UnixNano(), 36)
	require.NoError(t, admin.client.Do(context.Background(), admin.client.B().Arbitrary("ACL", "SETUSER", user, "on", ">pw", "~*", "&*", "+@all").Build()).Error())
	defer admin.client.Do(context.Background(), admin.client.B().Arbitrary("ACL", "DELUSER", user).Build())

	conf := testSingleRedisConf(0)
	conf.AuthCredentialsFn = nil
	conf.User, conf.Password = user, "pw"
	s, err := NewRedisShard(nil, conf)
	require.NoError(t, err)
	defer s.Close()
	l := s.lineageFor("lineage_digest_" + user)
	script := newLineageScript("digest_test", "return 1", false)
	fips := newLineageScript("digest_test_fips", "return 2", false)
	l.register(script, false)
	l.register(fips, false)
	key := l.keyForSlot(0)
	require.NoError(t, l.exec(context.Background(), script, []string{key}, nil).Error())

	require.NoError(t, admin.client.Do(context.Background(), admin.client.B().Arbitrary("ACL", "SETUSER", user, "-eval").Build()).Error())
	l.scriptsMu.Lock()
	l.loadSHA1 = true
	l.scriptsMu.Unlock()
	err = l.exec(context.Background(), fips, []string{key}, nil).Error()
	require.ErrorIs(t, err, errLineageGate)
	require.Contains(t, err.Error(), "NOPERM")
}
