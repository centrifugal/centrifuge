package centrifuge

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

func newPublicationWriteLagTestNode(t *testing.T, enabled bool, connectReply ConnectReply) *Node {
	t.Helper()
	n, err := New(Config{
		LogLevel:   LogLevelError,
		LogHandler: func(LogEntry) {},
		Metrics: MetricsConfig{
			MetricsNamespace:                   "test_publication_write_lag",
			RegistererGatherer:                 prometheus.NewRegistry(),
			EnablePublicationWriteLagHistogram: enabled,
			GetChannelNamespaceLabel: func(channel string) string {
				return "ns"
			},
		},
	})
	require.NoError(t, err)
	n.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		return connectReply, nil
	})
	n.OnConnect(func(c *Client) {
		c.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) { cb(SubscribeReply{}, nil) })
	})
	require.NoError(t, n.Run())
	t.Cleanup(func() { _ = n.Shutdown(context.Background()) })
	return n
}

func publicationWriteLagHistogram(t *testing.T, n *Node) *dto.Histogram {
	t.Helper()
	obs, err := n.metrics.publicationWriteLagHistogram.GetMetricWithLabelValues(transportWebsocket, "ns")
	require.NoError(t, err)
	var out dto.Metric
	require.NoError(t, obs.(prometheus.Metric).Write(&out))
	return out.GetHistogram()
}

// TestPublicationWriteLag checks that a broadcast publication is observed once per
// connection after it is written, with the lag counted from Publication.Time,
// for both the single message (Write) and the batched (WriteMany) write paths.
func TestPublicationWriteLag(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name         string
		connectReply ConnectReply
		// waitEach waits for each publication to be written before the next one
		// is broadcast, so the writer finds one message in the queue each time.
		waitEach bool
	}{
		{"single", ConnectReply{}, true},
		{"batched", ConnectReply{WriteDelay: 10 * time.Millisecond, MaxMessagesInFrame: -1}, false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			n := newPublicationWriteLagTestNode(t, true, tc.connectReply)
			const ch = "lag"
			const numPubs = 3

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			transport := newTestTransport(func() {})
			sink := make(chan []byte, 100)
			transport.setSink(sink)
			c := newTestConnectedClientWithTransport(t, ctx, n, transport, "u1")
			subscribeClientV2(t, c, ch)

			waitWritten := func() {
				t.Helper()
				select {
				case <-sink:
				case <-time.After(5 * time.Second):
					t.Fatal("publication not written")
				}
			}

			lag := 200 * time.Millisecond
			for i := 0; i < numPubs; i++ {
				pub := &Publication{Data: []byte(`{}`), Time: time.Now().Add(-lag).UnixMilli()}
				require.NoError(t, n.hub.broadcastPublication(ch, StreamPosition{}, pub, nil, nil, ChannelBatchConfig{}))
				if tc.waitEach {
					waitWritten()
				}
			}
			if !tc.waitEach {
				for i := 0; i < numPubs; i++ {
					waitWritten()
				}
			}
			require.Eventually(t, func() bool {
				return publicationWriteLagHistogram(t, n).GetSampleCount() == numPubs
			}, 5*time.Second, 10*time.Millisecond)
			require.GreaterOrEqual(t, publicationWriteLagHistogram(t, n).GetSampleSum(), numPubs*lag.Seconds())
		})
	}
}

// TestPublicationWriteLagNotObserved checks the publications the write lag must
// leave out: ones without time, and ones skipped by TransportWriteHandler.
func TestPublicationWriteLagNotObserved(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name         string
		connectReply ConnectReply
	}{
		{"single", ConnectReply{}},
		{"batched", ConnectReply{WriteDelay: 10 * time.Millisecond, MaxMessagesInFrame: -1}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			n := newPublicationWriteLagTestNode(t, true, tc.connectReply)
			n.OnTransportWrite(func(c *Client, e TransportWriteEvent) bool {
				return !bytes.Contains(e.Data, []byte(`{"skip":true}`))
			})
			const ch = "lag"

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			transport := newTestTransport(func() {})
			sink := make(chan []byte, 100)
			transport.setSink(sink)
			c := newTestConnectedClientWithTransport(t, ctx, n, transport, "u1")
			subscribeClientV2(t, c, ch)

			// The last publication is a marker with a lag of an hour. A client's
			// publications are written and observed in order, so once the marker is
			// in the histogram sum, every publication before it has been handled.
			const markerLag = time.Hour
			pubs := []*Publication{
				{Data: []byte(`{"no_time":true}`)},
				{Data: []byte(`{"skip":true}`), Time: time.Now().UnixMilli()},
				{Data: []byte(`{"marker":true}`), Time: time.Now().Add(-markerLag).UnixMilli()},
			}
			for _, pub := range pubs {
				require.NoError(t, n.hub.broadcastPublication(ch, StreamPosition{}, pub, nil, nil, ChannelBatchConfig{}))
			}
			require.Eventually(t, func() bool {
				return publicationWriteLagHistogram(t, n).GetSampleSum() >= markerLag.Seconds()
			}, 5*time.Second, 10*time.Millisecond)
			// Only the marker is observed.
			require.Equal(t, uint64(1), publicationWriteLagHistogram(t, n).GetSampleCount())
		})
	}
}

func TestPublicationWriteLagDisabled(t *testing.T) {
	t.Parallel()
	n := newPublicationWriteLagTestNode(t, false, ConnectReply{})
	require.Nil(t, n.metrics.publicationWriteLagHistogram)
	require.False(t, n.metrics.publicationWriteLagEnabled())

	const ch = "lag"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transport := newTestTransport(func() {})
	sink := make(chan []byte, 100)
	transport.setSink(sink)
	c := newTestConnectedClientWithTransport(t, ctx, n, transport, "u1")
	subscribeClientV2(t, c, ch)

	pub := &Publication{Data: []byte(`{}`), Time: time.Now().UnixMilli()}
	require.NoError(t, n.hub.broadcastPublication(ch, StreamPosition{}, pub, nil, nil, ChannelBatchConfig{}))
	select {
	case <-sink:
	case <-time.After(5 * time.Second):
		t.Fatal("publication not written")
	}
}

func TestObservePublicationWriteLagNegative(t *testing.T) {
	t.Parallel()
	m, err := newMetricsRegistry(MetricsConfig{
		MetricsNamespace:                   "test_publication_write_lag_negative",
		RegistererGatherer:                 prometheus.NewRegistry(),
		EnablePublicationWriteLagHistogram: true,
	})
	require.NoError(t, err)
	// The publishing node's clock is ahead.
	m.observePublicationWriteLag(transportWebsocket, "ch", 2000, 1000, nil)
	obs, err := m.publicationWriteLagHistogram.GetMetricWithLabelValues(transportWebsocket, "")
	require.NoError(t, err)
	var out dto.Metric
	require.NoError(t, obs.(prometheus.Metric).Write(&out))
	require.Equal(t, uint64(1), out.GetHistogram().GetSampleCount())
	require.Zero(t, out.GetHistogram().GetSampleSum())
}

// TestPublicationWriteLagClientLabels checks that the write lag is labeled with
// the client labels of the connection the publication is written to.
func TestPublicationWriteLagClientLabels(t *testing.T) {
	t.Parallel()
	n, err := New(Config{
		LogLevel:   LogLevelError,
		LogHandler: func(LogEntry) {},
		Metrics: MetricsConfig{
			MetricsNamespace:                   "test_publication_write_lag_client_labels",
			RegistererGatherer:                 prometheus.NewRegistry(),
			EnablePublicationWriteLagHistogram: true,
			ClientLabels:                       []string{"tier"},
		},
	})
	require.NoError(t, err)
	n.OnConnecting(func(ctx context.Context, e ConnectEvent) (ConnectReply, error) {
		return ConnectReply{Labels: map[string]string{"tier": "pro"}}, nil
	})
	n.OnConnect(func(c *Client) {
		c.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) { cb(SubscribeReply{}, nil) })
	})
	require.NoError(t, n.Run())
	t.Cleanup(func() { _ = n.Shutdown(context.Background()) })

	const ch = "lag"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transport := newTestTransport(func() {})
	c := newTestConnectedClientWithTransport(t, ctx, n, transport, "u1")
	subscribeClientV2(t, c, ch)

	pub := &Publication{Data: []byte(`{}`), Time: time.Now().UnixMilli()}
	require.NoError(t, n.hub.broadcastPublication(ch, StreamPosition{}, pub, nil, nil, ChannelBatchConfig{}))

	obs, err := n.metrics.publicationWriteLagHistogram.GetMetricWithLabelValues(transportWebsocket, "", "pro")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		var out dto.Metric
		require.NoError(t, obs.(prometheus.Metric).Write(&out))
		return out.GetHistogram().GetSampleCount() == 1
	}, 5*time.Second, 10*time.Millisecond)
}
