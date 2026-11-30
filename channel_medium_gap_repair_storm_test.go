//go:build integration

package centrifuge

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/centrifugal/protocol"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

// stormTransport tracks the latest offset delivered to its connection, which
// subscribes to one channel, as an SDK does to resubscribe with recovery.
type stormTransport struct {
	*testTransport
	last atomic.Uint64
	ch   int
	lat  *latencyRecorder

	epochMu sync.Mutex
	epoch   string
}

func (t *stormTransport) getEpoch() string {
	t.epochMu.Lock()
	defer t.epochMu.Unlock()
	return t.epoch
}

// reset moves the connection to the position of a subscription which could not
// recover: an SDK reloads the state then.
func (t *stormTransport) reset(sp StreamPosition) {
	t.epochMu.Lock()
	t.epoch = sp.Epoch
	t.epochMu.Unlock()
	t.last.Store(sp.Offset)
}

// latencyRecorder collects the delivery latency of the publications published
// since the kill, one sample per subscriber and publication.
type latencyRecorder struct {
	since    atomic.Int64 // UnixNano, 0: not recording
	pubTimes [][]atomic.Int64
	mu       sync.Mutex
	samples  []time.Duration
}

const stormMaxOffsets = 1024

func newLatencyRecorder(numChannels int) *latencyRecorder {
	r := &latencyRecorder{pubTimes: make([][]atomic.Int64, numChannels)}
	for i := range r.pubTimes {
		r.pubTimes[i] = make([]atomic.Int64, stormMaxOffsets)
	}
	return r
}

func (r *latencyRecorder) published(ch int, offset uint64, at time.Time) {
	if offset < stormMaxOffsets {
		r.pubTimes[ch][offset].Store(at.UnixNano())
	}
}

// delivered records offsets (from, to] of ch delivered now.
func (r *latencyRecorder) delivered(ch int, from, to uint64) {
	since := r.since.Load()
	if since == 0 {
		return
	}
	now := time.Now().UnixNano()
	var batch []time.Duration
	for o := from + 1; o <= to && o < stormMaxOffsets; o++ {
		at := r.pubTimes[ch][o].Load()
		if at >= since {
			batch = append(batch, time.Duration(now-at))
		}
	}
	if len(batch) > 0 {
		r.mu.Lock()
		r.samples = append(r.samples, batch...)
		r.mu.Unlock()
	}
}

func (r *latencyRecorder) quantiles() (p50, p99, p999, max time.Duration, n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.samples) == 0 {
		return
	}
	s := append([]time.Duration(nil), r.samples...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	q := func(f float64) time.Duration { return s[int(f*float64(len(s)-1))] }
	return q(0.5), q(0.99), q(0.999), s[len(s)-1], len(s)
}

var offsetKey = []byte(`"offset":`)

func (t *stormTransport) observe(m []byte) {
	for {
		i := bytes.Index(m, offsetKey)
		if i < 0 {
			return
		}
		m = m[i+len(offsetKey):]
		var o uint64
		j := 0
		for ; j < len(m) && m[j] >= '0' && m[j] <= '9'; j++ {
			o = o*10 + uint64(m[j]-'0')
		}
		m = m[j:]
		t.advance(o)
	}
}

func (t *stormTransport) advance(o uint64) {
	for {
		cur := t.last.Load()
		if o <= cur {
			return
		}
		if t.last.CompareAndSwap(cur, o) {
			if t.lat != nil {
				t.lat.delivered(t.ch, cur, o)
			}
			return
		}
	}
}

func (t *stormTransport) Write(m []byte) error {
	t.observe(m)
	return nil
}

func (t *stormTransport) WriteMany(ms ...[]byte) error {
	for _, m := range ms {
		t.observe(m)
	}
	return nil
}

func redisCLI(t *testing.T, args ...string) string {
	out, err := exec.Command("redis-cli", append([]string{"-p", "6379"}, args...)...).CombinedOutput()
	require.NoError(t, err, string(out))
	return string(out)
}

func redisCommandsProcessed(t *testing.T) int64 {
	for _, line := range strings.Split(redisCLI(t, "INFO", "stats"), "\n") {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), "total_commands_processed:"); ok {
			n, err := strconv.ParseInt(v, 10, 64)
			require.NoError(t, err)
			return n
		}
	}
	t.Fatal("no total_commands_processed")
	return 0
}

func redisCommandStats(t *testing.T) map[string]int64 {
	stats := map[string]int64{}
	for _, line := range strings.Split(redisCLI(t, "INFO", "commandstats"), "\n") {
		name, rest, ok := strings.Cut(strings.TrimSpace(line), ":calls=")
		if !ok {
			continue
		}
		calls, _, _ := strings.Cut(rest, ",")
		n, _ := strconv.ParseInt(calls, 10, 64)
		stats[strings.TrimPrefix(name, "cmdstat_")] = n
	}
	return stats
}

func diffCommandStats(before, after map[string]int64) string {
	type kv struct {
		k string
		v int64
	}
	var d []kv
	for k, v := range after {
		if v-before[k] > 0 {
			d = append(d, kv{k, v - before[k]})
		}
	}
	sort.Slice(d, func(i, j int) bool { return d[i].v > d[j].v })
	var parts []string
	for _, e := range d {
		parts = append(parts, e.k+"="+strconv.FormatInt(e.v, 10))
	}
	return strings.Join(parts, " ")
}

func sumCounterVec(vec *prometheus.CounterVec, label, value string) float64 {
	ch := make(chan prometheus.Metric, 64)
	go func() { vec.Collect(ch); close(ch) }()
	var sum float64
	for m := range ch {
		var pb dto.Metric
		_ = m.Write(&pb)
		match := label == ""
		for _, l := range pb.GetLabel() {
			if l.GetName() == label && l.GetValue() == value {
				match = true
			}
		}
		if match {
			sum += pb.GetCounter().GetValue()
		}
	}
	return sum
}

type stormResult struct {
	commands                           string
	p50, p99, p999, maxLatency         time.Duration
	samples                            int
	insufficient, resubscribes         int64
	unrecovered                        int64
	disconnects                        int64
	repaired, repairFailed             float64
	repairedPubs                       float64
	publications                       int64
	redisCommands                      int64
	cpu                                time.Duration
	catchUpAfterStop, catchUpAfterKill time.Duration
}

// TestGapRepairStormRedis kills the node's PUB/SUB connection to Redis while
// publications flow to many channels, and measures what it costs subscribers to
// get every publication: insufficient states and the resubscribes with recovery
// they cause (the clients do what an SDK does), Redis commands, process CPU, and
// how long until every subscription has all publications. Run with
// GAP_REPAIR_STORM=1 and -tags integration, local Redis on 6379.
func TestGapRepairStormRedis(t *testing.T) {
	if os.Getenv("GAP_REPAIR_STORM") == "" {
		t.Skip("set GAP_REPAIR_STORM=1")
	}
	numChannels := envInt("GAP_REPAIR_STORM_CHANNELS", 1000)
	subsPerCh := envInt("GAP_REPAIR_STORM_SUBS", 10)
	rate := envInt("GAP_REPAIR_STORM_RATE", 5000)
	rounds := envInt("GAP_REPAIR_STORM_ROUNDS", 1)
	mode := os.Getenv("GAP_REPAIR_STORM_MODE") // loss (default), trimmed, flush, tail
	shared := os.Getenv("GAP_REPAIR_STORM_SHARED") != ""
	if mode == "" {
		mode = "loss"
	}
	for round := 0; round < rounds; round++ {
		for _, repair := range []bool{false, true} {
			r := runGapRepairStorm(t, mode, repair, shared, numChannels, subsPerCh, rate)
			t.Logf("mode=%s shared=%v repair=%-5v channels=%d subs/ch=%d rate=%d/s catch_up_after_kill=%v\n"+
				"    disconnects=%d insufficient=%d resubscribes=%d unrecovered=%d | repairs ok=%.0f failed=%.0f repaired_pubs=%.0f\n"+
				"    delivery latency of pubs since kill (%d samples): p50=%v p99=%v p99.9=%v max=%v\n"+
				"    publications=%d redis_cmds=%d cpu=%v\n"+
				"    redis commands: %s",
				mode, shared, repair, numChannels, subsPerCh, rate, r.catchUpAfterKill.Round(time.Millisecond),
				r.disconnects, r.insufficient, r.resubscribes, r.unrecovered, r.repaired, r.repairFailed, r.repairedPubs,
				r.samples, r.p50.Round(time.Millisecond), r.p99.Round(time.Millisecond), r.p999.Round(time.Millisecond), r.maxLatency.Round(time.Millisecond),
				r.publications, r.redisCommands, r.cpu.Round(time.Millisecond), r.commands)
		}
	}
}

func envInt(name string, def int) int {
	if v := os.Getenv(name); v != "" {
		n, err := strconv.Atoi(v)
		if err == nil {
			return n
		}
	}
	return def
}

func runGapRepairStorm(t *testing.T, mode string, repair, shared bool, numChannels, subsPerCh, rate int) stormResult {
	var opts func(string) ChannelMediumOptions
	if repair || shared {
		opts = func(string) ChannelMediumOptions {
			return ChannelMediumOptions{GapRepair: repair, SharedPositionSync: shared}
		}
	}
	config := Config{
		LogLevel:                LogLevelError,
		LogHandler:              func(entry LogEntry) {},
		GetChannelMediumOptions: opts,
	}
	if mode == "tail" {
		// Only position checks find a lost last publication: run them soon.
		config.ClientPresenceUpdateInterval = time.Second
		config.ClientChannelPositionCheckDelay = 2 * time.Second
	}
	node, err := New(config)
	require.NoError(t, err)

	var insufficient, resubscribes, disconnects, unrecovered atomic.Int64
	historySize := 1000
	if mode == "trimmed" {
		// History can't fill a gap: only the latest publication stays.
		historySize = 1
	}
	chEpochs := make([]atomic.Value, numChannels)
	lat := newLatencyRecorder(numChannels)
	epochs := make([]string, numChannels)
	channels := make([]string, numChannels)
	transports := map[*Client]*stormTransport{}
	var transportsMu sync.Mutex
	chIndex := map[string]int{}

	resubscribe := func(c *Client, ch string) {
		transportsMu.Lock()
		tr := transports[c]
		transportsMu.Unlock()
		for attempt := 0; attempt < 100; attempt++ {
			rw := testReplyWriterWrapper()
			err := c.handleSubscribe(&protocol.SubscribeRequest{
				Channel: ch, Recover: true, Offset: tr.last.Load(), Epoch: tr.getEpoch(),
			}, &protocol.Command{Id: 2}, time.Now(), rw.rw)
			if err == nil && len(rw.replies) > 0 && rw.replies[0].Error == nil {
				res := rw.replies[0].Subscribe
				for _, p := range res.Publications {
					tr.advance(p.Offset)
				}
				if res.Recovered {
					tr.advance(res.Offset)
				} else {
					unrecovered.Add(1)
					tr.reset(StreamPosition{Offset: res.Offset, Epoch: res.Epoch})
				}
				resubscribes.Add(1)
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Errorf("resubscribe to %s failed", ch)
	}

	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{EnableRecovery: true}}, nil)
		})
		client.OnDisconnect(func(e DisconnectEvent) { disconnects.Add(1) })
		client.OnUnsubscribe(func(e UnsubscribeEvent) {
			if e.Code == UnsubscribeCodeInsufficient {
				insufficient.Add(1)
				go resubscribe(client, e.Channel)
			}
		})
	})
	prefix := getUniquePrefix()
	NewTestRedisBroker(t, node, prefix, true, 6379)
	defer func() { _ = node.Shutdown(context.Background()) }()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clientsByCh := make([][]*Client, numChannels)
	for i := range channels {
		channels[i] = "storm" + strconv.Itoa(i)
		chIndex[channels[i]] = i
		// The stream must exist for the epoch the subscribers get.
		res, err := node.Publish(channels[i], []byte(`{}`), WithHistory(historySize, time.Minute))
		require.NoError(t, err)
		epochs[i] = res.Epoch
		chEpochs[i].Store(res.Epoch)
		for j := 0; j < subsPerCh; j++ {
			tr := &stormTransport{testTransport: newTestTransport(func() {}), ch: i, lat: lat}
			// The clients don't answer pings: no pings, or the first ones are
			// disconnected for a missing pong while the run goes on.
			tr.setPing(-1, -1)
			client := newTestConnectedClientWithTransport(t, ctx, node, tr, "u")
			transportsMu.Lock()
			transports[client] = tr
			transportsMu.Unlock()
			sub := subscribeClientV2(t, client, channels[i])
			tr.reset(StreamPosition{Offset: sub.Offset, Epoch: sub.Epoch})
			clientsByCh[i] = append(clientsByCh[i], client)
		}
	}

	tops := make([]atomic.Uint64, numChannels)
	for i := range tops {
		tops[i].Store(1)
	}
	var published atomic.Int64
	stop := make(chan struct{})
	var pubWg sync.WaitGroup
	const numPublishers = 8
	for w := 0; w < numPublishers; w++ {
		pubWg.Add(1)
		go func(w int) {
			defer pubWg.Done()
			start := time.Now()
			perWorker := float64(rate) / numPublishers
			sent := 0
			for k := 0; ; {
				select {
				case <-stop:
					return
				default:
				}
				due := int(time.Since(start).Seconds() * perWorker)
				if sent >= due {
					time.Sleep(time.Millisecond)
					continue
				}
				ci := (w + k*numPublishers) % numChannels
				k++
				at := time.Now()
				res, err := node.Publish(channels[ci], []byte(`{"v":1}`), WithHistory(historySize, time.Minute))
				if err != nil {
					continue
				}
				lat.published(ci, res.Offset, at)
				published.Add(1)
				sent++
				// One publisher per channel: its latest result is the top, in
				// whatever epoch (a reset starts offsets again).
				chEpochs[ci].Store(res.Epoch)
				tops[ci].Store(res.Offset)
			}
		}(w)
	}

	time.Sleep(2 * time.Second) // warm up
	require.Zero(t, insufficient.Load(), "no loss before the kill")
	if mode == "tail" {
		// Publishing stops before the kill: then each channel gets one
		// publication while PUB/SUB is down, and nothing after it.
		close(stop)
		pubWg.Wait()
		time.Sleep(500 * time.Millisecond)
	}
	pubBefore := published.Load()
	cmdsBefore := redisCommandsProcessed(t)
	statsBefore := redisCommandStats(t)
	cpuBefore := processCPUNanos()
	repairedBefore := sumCounterVec(node.metrics.gapRepairCount, "result", gapRepairRepaired)
	// The metrics registry is shared by the nodes of all runs.
	totalBefore := sumCounterVec(node.metrics.gapRepairCount, "", "")
	repairedPubsBefore := sumCounterVec(node.metrics.gapRepairPublications, "", "")

	killAt := time.Now()
	lat.since.Store(killAt.UnixNano())
	redisCLI(t, "CLIENT", "KILL", "TYPE", "pubsub")
	if mode == "tail" {
		var next atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < 64; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					ci := int(next.Add(1) - 1)
					if ci >= numChannels {
						return
					}
					at := time.Now()
					res, err := node.Publish(channels[ci], []byte(`{"v":1}`), WithHistory(historySize, time.Minute))
					if err != nil {
						continue
					}
					lat.published(ci, res.Offset, at)
					published.Add(1)
					chEpochs[ci].Store(res.Epoch)
					tops[ci].Store(res.Offset)
				}
			}()
		}
		wg.Wait()
	}
	if mode == "flush" {
		// A failover which lost the streams: only this test's keys go.
		redisCLI(t, "EVAL", `local ks = redis.call('KEYS', ARGV[1]) for i = 1, #ks, 5000 do redis.call('DEL', unpack(ks, i, math.min(i + 4999, #ks))) end return #ks`, "0", prefix+"*")
	}
	if mode != "tail" {
		time.Sleep(3 * time.Second)
		close(stop)
		pubWg.Wait()
	}
	stoppedAt := time.Now()

	caughtUp := func() bool {
		for i, clients := range clientsByCh {
			top := tops[i].Load()
			epoch, _ := chEpochs[i].Load().(string)
			for _, c := range clients {
				transportsMu.Lock()
				tr := transports[c]
				transportsMu.Unlock()
				if tr.getEpoch() != epoch || tr.last.Load() < top {
					return false
				}
			}
		}
		return true
	}
	deadline := time.Now().Add(60 * time.Second)
	for !caughtUp() {
		if time.Now().After(deadline) {
			t.Fatal("subscribers did not catch up")
		}
		time.Sleep(5 * time.Millisecond)
	}
	doneAt := time.Now()
	// Resubscribes still in flight would count after.
	time.Sleep(200 * time.Millisecond)

	p50, p99, p999, maxLat, n := lat.quantiles()
	return stormResult{
		commands:         diffCommandStats(statsBefore, redisCommandStats(t)),
		p50:              p50,
		p99:              p99,
		p999:             p999,
		maxLatency:       maxLat,
		samples:          n,
		insufficient:     insufficient.Load(),
		unrecovered:      unrecovered.Load(),
		disconnects:      disconnects.Load(),
		resubscribes:     resubscribes.Load(),
		repaired:         sumCounterVec(node.metrics.gapRepairCount, "result", gapRepairRepaired) - repairedBefore,
		repairFailed:     sumCounterVec(node.metrics.gapRepairCount, "", "") - totalBefore - (sumCounterVec(node.metrics.gapRepairCount, "result", gapRepairRepaired) - repairedBefore),
		repairedPubs:     sumCounterVec(node.metrics.gapRepairPublications, "", "") - repairedPubsBefore,
		publications:     published.Load() - pubBefore,
		redisCommands:    redisCommandsProcessed(t) - cmdsBefore,
		cpu:              time.Duration(processCPUNanos() - cpuBefore),
		catchUpAfterStop: doneAt.Sub(stoppedAt),
		catchUpAfterKill: doneAt.Sub(killAt),
	}
}
