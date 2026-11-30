package centrifuge

import (
	"context"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/centrifugal/protocol"
	"github.com/stretchr/testify/require"
)

// devNullTransport writes every frame to /dev/null with one write(2), as a
// WebSocket connection writes a frame, so the connection writers do real work
// instead of being a free consumer.
type devNullTransport struct {
	*testTransport
	fd     int
	msgs   atomic.Int64
	frames atomic.Int64 // write calls
}

func (t *devNullTransport) Write(message []byte) error {
	_, _ = syscall.Write(t.fd, message)
	t.msgs.Add(1)
	t.frames.Add(1)
	return nil
}

// WriteMany encodes the messages into one frame and writes it once, as the
// WebSocket transport does.
func (t *devNullTransport) WriteMany(messages ...[]byte) error {
	protoType := t.Protocol().toProto()
	encoder := protocol.GetDataEncoder(protoType)
	for i := range messages {
		_ = encoder.Encode(messages[i])
	}
	_, _ = syscall.Write(t.fd, encoder.FinishNoCopy())
	protocol.PutDataEncoder(protoType, encoder)
	t.msgs.Add(int64(len(messages)))
	t.frames.Add(1)
	return nil
}

func processCPUNanos() int64 {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return ru.Utime.Nano() + ru.Stime.Nano()
}

// BenchmarkGapRepairFanout measures what gap repair costs a busy node with no
// gaps: many channels with positioned subscribers, publications coming from
// parallel broker workers at a fixed rate below the node's capacity, each worker
// owning its channels (a channel's publications come in order). A saturating
// load would measure the connection writers' backlog instead: batching, queue
// growth and slow-consumer disconnects swing from run to run.
//
// off is the default (no medium), medium is a medium without repair, gap_repair
// a medium with it. One iteration publishes for GAP_REPAIR_BENCH_SECONDS (5) at
// GAP_REPAIR_BENCH_RATE publications/s (20000), run with -benchtime=1x. The
// headline is cpu-ns/msg, the process CPU per delivered message; frames/msg is
// write syscalls per message, the writers' batching factor.
func BenchmarkGapRepairFanout(b *testing.B) {
	const (
		numChannels = 1000
		subsPerCh   = 10
		numWorkers  = 8
	)
	rate := envIntBench("GAP_REPAIR_BENCH_RATE", 20000)
	duration := time.Duration(envIntBench("GAP_REPAIR_BENCH_SECONDS", 5)) * time.Second
	variants := []struct {
		name string
		opts func(string) ChannelMediumOptions
	}{
		{"off", nil},
		{"medium", func(string) ChannelMediumOptions { return ChannelMediumOptions{SharedPositionSync: true} }},
		{"gap_repair", func(string) ChannelMediumOptions { return ChannelMediumOptions{GapRepair: true} }},
	}
	for _, v := range variants {
		b.Run(v.name, func(b *testing.B) {
			node, err := New(Config{
				LogLevel:                LogLevelError,
				LogHandler:              func(entry LogEntry) {},
				GetChannelMediumOptions: v.opts,
			})
			require.NoError(b, err)
			var disconnects atomic.Int64
			node.OnConnect(func(client *Client) {
				client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
					cb(SubscribeReply{Options: SubscribeOptions{EnableRecovery: true}}, nil)
				})
				client.OnDisconnect(func(e DisconnectEvent) { disconnects.Add(1) })
			})
			require.NoError(b, node.Run())
			defer func() { _ = node.Shutdown(context.Background()) }()

			devNull, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
			require.NoError(b, err)
			defer func() { _ = devNull.Close() }()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			channels := make([]string, numChannels)
			epochs := make([]string, numChannels)
			var transports []*devNullTransport
			for i := range channels {
				channels[i] = "ch" + strconv.Itoa(i)
				for j := 0; j < subsPerCh; j++ {
					tr := &devNullTransport{testTransport: newTestTransport(func() {}), fd: int(devNull.Fd())}
					// The clients don't answer pings: no pings, or the first ones are
					// disconnected for a missing pong while the run goes on.
					tr.setPing(-1, -1)
					client := newTestConnectedClientWithTransport(b, ctx, node, tr, "u")
					res := subscribeClientV2(b, client, channels[i])
					epochs[i] = res.Epoch
					transports = append(transports, tr)
				}
			}
			data := []byte(`{"input":"some fairly typical payload of around a hundred bytes, for a realistic encode"}`)
			counts := func() (msgs, frames int64) {
				for _, tr := range transports {
					msgs += tr.msgs.Load()
					frames += tr.frames.Load()
				}
				return msgs, frames
			}
			msgsBefore, framesBefore := counts()

			b.ResetTimer()
			cpuStart := processCPUNanos()
			var published atomic.Int64
			var wg sync.WaitGroup
			for w := 0; w < numWorkers; w++ {
				wg.Add(1)
				go func(w int) {
					defer wg.Done()
					offsets := make([]uint64, numChannels)
					owned := (numChannels-w-1)/numWorkers + 1
					perWorker := float64(rate) / numWorkers
					start := time.Now()
					sent := 0
					for k := 0; ; {
						elapsed := time.Since(start)
						if elapsed >= duration {
							return
						}
						if sent >= int(elapsed.Seconds()*perWorker) {
							time.Sleep(200 * time.Microsecond)
							continue
						}
						ci := w + (k%owned)*numWorkers
						k++
						offsets[ci]++
						pub := &Publication{Offset: offsets[ci], Data: data, Time: time.Now().UnixMilli()}
						_ = node.HandlePublication(channels[ci], pub, StreamPosition{Offset: offsets[ci], Epoch: epochs[ci]}, false, nil)
						sent++
						published.Add(1)
					}
				}(w)
			}
			wg.Wait()
			want := published.Load() * subsPerCh
			deadline := time.Now().Add(30 * time.Second)
			for {
				msgs, _ := counts()
				if msgs-msgsBefore >= want {
					break
				}
				if time.Now().After(deadline) || disconnects.Load() > 0 {
					b.Fatalf("delivered %d of %d, disconnects %d", msgs-msgsBefore, want, disconnects.Load())
				}
				time.Sleep(time.Millisecond)
			}
			cpu := processCPUNanos() - cpuStart
			b.StopTimer()
			require.Zero(b, disconnects.Load())
			msgs, frames := counts()
			b.ReportMetric(float64(cpu)/float64(want), "cpu-ns/msg")
			b.ReportMetric(float64(frames-framesBefore)/float64(msgs-msgsBefore), "frames/msg")
			b.ReportMetric(float64(published.Load())/duration.Seconds(), "pubs/s")
		})
	}
}

func envIntBench(name string, def int) int {
	if v := os.Getenv(name); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}
