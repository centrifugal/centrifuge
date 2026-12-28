//go:build integration

package centrifuge

import (
	"context"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/centrifugal/protocol"
	"github.com/redis/rueidis"
	"github.com/stretchr/testify/require"
)

// TestInsufficientStateSpreadBench loses a publication of each channel and
// measures the load while all subscribers resubscribe and recover, and what it
// does to a channel which lost nothing. Start a Redis of its own for it:
//
//	INSUFFICIENT_STATE_SPREAD_BENCH=0s _PORT=16399 _CLIENTS=20000 _CHANNELS=1
func TestInsufficientStateSpreadBench(t *testing.T) {
	const env = "INSUFFICIENT_STATE_SPREAD_BENCH"
	maxDelay, err := time.ParseDuration(os.Getenv(env))
	if err != nil {
		t.Skip("set " + env + " to the max delay, 0s: off")
	}
	port := envInt(env+"_PORT", 16399)
	numClients, numChannels := envInt(env+"_CLIENTS", 20000), envInt(env+"_CHANNELS", 1)

	node, err := New(Config{GetInsufficientStateMaxDelay: constDelay(maxDelay)})
	require.NoError(t, err)
	defer func() { _ = node.Shutdown(context.Background()) }()
	broker := NewTestRedisBroker(t, node, getUniquePrefix(), true, port)

	// A broker which only writes history: what it publishes is lost for the node.
	shard, err := NewRedisShard(node, testSingleRedisConf(port))
	require.NoError(t, err)
	defer shard.Close()
	silent, err := NewRedisBroker(node, RedisBrokerConfig{Shards: []*RedisShard{shard}, Prefix: broker.config.Prefix, SkipPubSub: true})
	require.NoError(t, err)

	var mu sync.Mutex
	var took []time.Duration
	var done, notRecovered atomic.Int64
	transports := sync.Map{}
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{EnableRecovery: true}}, nil)
		})
		client.OnUnsubscribe(func(e UnsubscribeEvent) {
			if e.Code != UnsubscribeCodeInsufficient {
				return
			}
			go func() { // as an SDK does
				v, _ := transports.Load(client)
				tr := v.(*stormTransport)
				start := time.Now()
				rw := testReplyWriterWrapper()
				err := client.handleSubscribe(&protocol.SubscribeRequest{
					Channel: e.Channel, Recover: true, Offset: tr.last.Load(), Epoch: tr.getEpoch(),
				}, &protocol.Command{Id: 2}, time.Now(), rw.rw)
				if err != nil || rw.replies[0].Error != nil || !rw.replies[0].Subscribe.Recovered {
					notRecovered.Add(1)
				}
				mu.Lock()
				took = append(took, time.Since(start))
				mu.Unlock()
				done.Add(1)
			}()
		})
	})
	subscribe := func(ch string) *stormTransport {
		tr := &stormTransport{testTransport: newTestTransport(func() {})}
		tr.setPing(-1, -1)
		client := newTestConnectedClientWithTransport(t, context.Background(), node, tr, "u")
		transports.Store(client, tr)
		sub := subscribeClientV2(t, client, ch)
		tr.reset(StreamPosition{Offset: sub.Offset, Epoch: sub.Epoch})
		return tr
	}
	history := WithHistory(1000, time.Minute)
	for i := 0; i < numChannels; i++ {
		_, err := node.Publish("ch"+strconv.Itoa(i), []byte(`{}`), history)
		require.NoError(t, err)
	}
	for i := 0; i < numClients; i++ {
		subscribe("ch" + strconv.Itoa(i%numChannels))
	}

	// A channel which loses nothing, published to every 2ms.
	_, err = node.Publish("healthy", []byte(`{}`), history)
	require.NoError(t, err)
	healthy := subscribe("healthy")
	lat := newLatencyRecorder(1)
	healthy.lat = lat
	stop := make(chan struct{})
	var wg sync.WaitGroup
	lat.since.Store(1)
	wg.Go(func() {
		for tick := time.NewTicker(2 * time.Millisecond); ; {
			select {
			case <-stop:
				return
			case <-tick.C:
				at := time.Now()
				offset := healthy.last.Load() + 1
				lat.pubTimes[0][offset%stormMaxOffsets].Store(at.UnixNano())
				if _, err := node.Publish("healthy", []byte(`{}`), history); err != nil {
					return
				}
				for healthy.last.Load() < offset {
					if time.Since(at) > 10*time.Second {
						return
					}
					time.Sleep(20 * time.Microsecond)
				}
				d := time.Since(at)
				lat.mu.Lock()
				lat.samples = append(lat.samples, d)
				lat.mu.Unlock()
			}
		}
	})
	time.Sleep(500 * time.Millisecond)
	lat.mu.Lock()
	lat.samples = nil
	lat.mu.Unlock()

	info, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{"127.0.0.1:" + strconv.Itoa(port)}, DisableCache: true})
	require.NoError(t, err)
	defer info.Close()
	cpuBefore := processCPUNanos()
	start := time.Now()
	const numPublishers = 128
	for w := 0; w < numPublishers; w++ {
		wg.Go(func() {
			for i := w; i < numChannels; i += numPublishers {
				ch := "ch" + strconv.Itoa(i)
				if _, err := silent.Publish(context.Background(), ch, []byte(`{}`), PublishOptions{HistorySize: 1000, HistoryTTL: time.Minute}); err != nil {
					t.Error(err)
				}
				if _, err := node.Publish(ch, []byte(`{}`), history); err != nil {
					t.Error(err)
				}
			}
		})
	}
	// Resubscribes per 100ms.
	peak, last := int64(0), int64(0)
	for done.Load() < int64(numClients) {
		require.Less(t, time.Since(start), maxDelay+30*time.Second)
		time.Sleep(100 * time.Millisecond)
		n := done.Load()
		peak, last = max(peak, n-last), n
	}
	all := time.Since(start)
	cpu := time.Duration(processCPUNanos() - cpuBefore)
	close(stop)
	wg.Wait()
	sort.Slice(took, func(i, j int) bool { return took[i] < took[j] })
	p50, p99, _, maxLat, n := lat.quantiles()
	r := func(d time.Duration) time.Duration { return d.Round(10 * time.Microsecond) }
	t.Logf("max_delay=%v clients=%d channels=%d: all recovered in %v (not recovered: %d), peak %d resubscribes per 100ms, node cpu %v\n"+
		"    a resubscribe took p50=%v p99=%v max=%v\n"+
		"    healthy channel latency (%d) p50=%v p99=%v max=%v",
		maxDelay, numClients, numChannels, all.Round(10*time.Millisecond), notRecovered.Load(), peak, cpu.Round(10*time.Millisecond),
		r(took[len(took)/2]), r(took[len(took)*99/100]), r(took[len(took)-1]), n, r(p50), r(p99), r(maxLat))
	require.Zero(t, notRecovered.Load())
}
