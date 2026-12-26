package centrifuge

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/centrifugal/centrifuge/internal/memstream"

	"github.com/centrifugal/protocol"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

const defaultParallelism = 128

func getBenchParallelism() int {
	parallelism := os.Getenv("PARALLELISM")
	if parallelism == "" {
		return defaultParallelism
	}
	p, err := strconv.Atoi(parallelism)
	if err != nil {
		panic(err)
	}
	return p
}

func testMemoryBroker() *MemoryBroker {
	n, err := New(Config{
		LogLevel:   LogLevelDebug,
		LogHandler: func(entry LogEntry) {},
	})
	if err != nil {
		panic(err)
	}
	e, _ := NewMemoryBroker(n, MemoryBrokerConfig{})
	n.SetBroker(e)
	err = n.Run()
	if err != nil {
		panic(err)
	}
	return e
}

func newTestPublication() *Publication {
	return &Publication{Data: []byte("{}")}
}

func testPublicationData() []byte {
	return []byte("{}")
}

func TestMemoryBrokerPublishHistory(t *testing.T) {
	t.Parallel()
	e := testMemoryBroker()
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	require.NotEqual(t, nil, e.historyHub)

	_, err := e.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{})
	require.NoError(t, err)

	pub := newTestPublication()

	// test adding history.
	_, err = e.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{HistorySize: 4, HistoryTTL: time.Second})
	require.NoError(t, err)
	pubs, _, err := e.History(context.Background(), "channel", HistoryOptions{
		Filter: HistoryFilter{
			Limit: -1,
			Since: nil,
		},
	})
	require.NoError(t, err)
	require.Equal(t, 1, len(pubs))
	require.Equal(t, pubs[0].Data, pub.Data)

	// test history limit.
	_, err = e.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{HistorySize: 4, HistoryTTL: time.Second})
	require.NoError(t, err)
	_, err = e.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{HistorySize: 4, HistoryTTL: time.Second})
	require.NoError(t, err)
	_, err = e.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{HistorySize: 4, HistoryTTL: time.Second})
	require.NoError(t, err)
	pubs, _, err = e.History(context.Background(), "channel", HistoryOptions{
		Filter: HistoryFilter{
			Limit: 2,
			Since: nil,
		},
	})
	require.NoError(t, err)
	require.Equal(t, 2, len(pubs))

	// test history limit greater than history size
	_, err = e.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{HistorySize: 1, HistoryTTL: time.Second})
	require.NoError(t, err)
	_, err = e.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{HistorySize: 1, HistoryTTL: time.Second})
	require.NoError(t, err)
	_, err = e.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{HistorySize: 1, HistoryTTL: time.Second})
	require.NoError(t, err)
	pubs, _, err = e.History(context.Background(), "channel", HistoryOptions{
		Filter: HistoryFilter{
			Limit: 2,
			Since: nil,
		},
	})
	require.NoError(t, err)
	require.Equal(t, 1, len(pubs))
}

func TestMemoryBrokerResultCacheExpires(t *testing.T) {
	t.Parallel()
	e := testMemoryBroker()
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	// Test publish with history and with idempotency key.
	_, err := e.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{
		IdempotencyKey:      "test",
		IdempotentResultTTL: time.Second,
	})
	require.NoError(t, err)

	e.resultCacheMu.Lock()
	require.Len(t, e.resultCache, 1)
	e.resultCacheMu.Unlock()
	// Wait for the expire-cache goroutine to clean the entry. Its tick can
	// stretch past 2s under -race; require.Eventually keeps polling.
	require.Eventually(t, func() bool {
		e.resultCacheMu.Lock()
		defer e.resultCacheMu.Unlock()
		return len(e.resultCache) == 0
	}, 10*time.Second, 50*time.Millisecond, "result cache should expire after TTL")
}

// TestMemoryBrokerResultCacheHeapCompaction verifies that publishing many times
// with the same idempotency key does not cause the expire heap to grow without
// bound. After expiry the heap must be no larger than the cache itself.
func TestMemoryBrokerResultCacheHeapCompaction(t *testing.T) {
	t.Parallel()
	e := testMemoryBroker()
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	const repeats = 300 // well above the 2*mapSize+100 compaction threshold
	for i := 0; i < repeats; i++ {
		_, err := e.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{
			IdempotencyKey:      "key",
			IdempotentResultTTL: 10 * time.Second,
		})
		require.NoError(t, err)
	}

	// Wait for the cleanup goroutine to run at least once and compact.
	require.Eventually(t, func() bool {
		e.resultCacheMu.Lock()
		defer e.resultCacheMu.Unlock()
		return e.resultExpireQueue.Len() <= len(e.resultCache)
	}, 10*time.Second, 50*time.Millisecond, "heap should be compacted to map size")
}

func TestMemoryBrokerPublishIdempotent(t *testing.T) {
	t.Parallel()
	e := testMemoryBroker()
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	numPubs := 0

	e.eventHandler = &testBrokerEventHandler{
		HandlePublicationFunc: func(ch string, pub *Publication, sp StreamPosition, delta bool, prevPub *Publication) error {
			numPubs++
			return nil
		},
	}

	// Test publish with idempotency key.
	_, err := e.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{
		IdempotencyKey: "test",
	})
	require.NoError(t, err)

	// Publish with same key.
	_, err = e.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{
		IdempotencyKey: "test",
	})
	require.NoError(t, err)

	require.Equal(t, 1, numPubs)
}

func TestMemoryBrokerPublishIdempotentDifferentChannels(t *testing.T) {
	t.Parallel()
	e := testMemoryBroker()
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	numPubs := 0

	e.eventHandler = &testBrokerEventHandler{
		HandlePublicationFunc: func(ch string, pub *Publication, sp StreamPosition, delta bool, prevPub *Publication) error {
			numPubs++
			return nil
		},
	}

	// Channel "news" with key "sport_1" and channel "news_sport" with key "1"
	// are different publications, though both join to "news_sport_1".
	_, err := e.Publish(context.Background(), "news", testPublicationData(), PublishOptions{
		IdempotencyKey: "sport_1",
	})
	require.NoError(t, err)

	res, err := e.Publish(context.Background(), "news_sport", testPublicationData(), PublishOptions{
		IdempotencyKey: "1",
	})
	require.NoError(t, err)
	require.False(t, res.Suppressed)

	require.Equal(t, 2, numPubs)
}

func TestMemoryBrokerPublishIdempotentWithHistory(t *testing.T) {
	t.Parallel()
	e := testMemoryBroker()
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	numPubs := 0

	e.eventHandler = &testBrokerEventHandler{
		HandlePublicationFunc: func(ch string, pub *Publication, sp StreamPosition, delta bool, prevPub *Publication) error {
			numPubs++
			return nil
		},
	}

	// Test publish with history and with idempotency key.
	sp1, err := e.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{
		HistorySize:    4,
		HistoryTTL:     time.Second,
		IdempotencyKey: "test",
	})
	require.NoError(t, err)
	pubs, _, err := e.History(context.Background(), "channel", HistoryOptions{
		Filter: HistoryFilter{
			Limit: -1,
			Since: nil,
		},
	})
	require.NoError(t, err)
	require.Equal(t, 1, len(pubs))

	// Publish with same key.
	sp2, err := e.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{
		HistorySize:    4,
		HistoryTTL:     time.Second,
		IdempotencyKey: "test",
	})
	require.NoError(t, err)
	pubs, _, err = e.History(context.Background(), "channel", HistoryOptions{
		Filter: HistoryFilter{
			Limit: -1,
			Since: nil,
		},
	})
	require.NoError(t, err)
	require.Equal(t, 1, len(pubs))

	// Make sure stream positions match.
	require.Equal(t, sp1.StreamPosition, sp2.StreamPosition)
	require.True(t, sp2.Suppressed)
	require.Equal(t, SuppressReasonIdempotency, sp2.SuppressReason)

	// Repeated without history, it still returns the remembered position.
	sp3, err := e.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{
		IdempotencyKey: "test",
	})
	require.NoError(t, err)
	require.Equal(t, sp2, sp3)
	require.Equal(t, 1, numPubs)
}

func TestMemoryBrokerPublishSkipOldVersion(t *testing.T) {
	t.Parallel()
	e := testMemoryBroker()
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	numPubs := 0

	e.eventHandler = &testBrokerEventHandler{
		HandlePublicationFunc: func(ch string, pub *Publication, sp StreamPosition, delta bool, prevPub *Publication) error {
			numPubs++
			return nil
		},
	}

	channel1 := uuid.NewString()

	// Test publish with history and with version.
	_, err := e.Publish(context.Background(), channel1, testPublicationData(), PublishOptions{
		HistorySize: 1,
		HistoryTTL:  time.Second,
		Version:     1,
	})
	require.NoError(t, err)
	// Publish with same version.
	_, err = e.Publish(context.Background(), channel1, testPublicationData(), PublishOptions{
		HistorySize: 1,
		HistoryTTL:  time.Second,
		Version:     1,
	})
	require.NoError(t, err)
	require.Equal(t, 1, numPubs)

	numPubs = 0
	channel2 := uuid.NewString()
	// Test publish with history and with version and version epoch.
	_, err = e.Publish(context.Background(), channel2, testPublicationData(), PublishOptions{
		HistorySize:  1,
		HistoryTTL:   time.Second,
		Version:      1,
		VersionEpoch: "xyz",
	})
	require.NoError(t, err)
	// Publish with same version and epoch.
	_, err = e.Publish(context.Background(), channel2, testPublicationData(), PublishOptions{
		HistorySize:  1,
		HistoryTTL:   time.Second,
		Version:      1,
		VersionEpoch: "xyz",
	})
	require.NoError(t, err)
	require.Equal(t, 1, numPubs)
	// Publish with same version and different epoch.
	_, err = e.Publish(context.Background(), channel2, testPublicationData(), PublishOptions{
		HistorySize:  1,
		HistoryTTL:   time.Second,
		Version:      1,
		VersionEpoch: "aaa",
	})
	require.NoError(t, err)
	require.Equal(t, 2, numPubs)
}

func TestMemoryBrokerPublishWithoutVersionKeepsVersion(t *testing.T) {
	t.Parallel()
	e := testMemoryBroker()
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	channel := uuid.NewString()
	publish := func(data string, version uint64, versionEpoch string) PublishResult {
		res, err := e.Publish(context.Background(), channel, []byte(data), PublishOptions{
			HistorySize:  10,
			HistoryTTL:   time.Minute,
			Version:      version,
			VersionEpoch: versionEpoch,
		})
		require.NoError(t, err)
		return res
	}

	require.False(t, publish("v2", 2, "xyz").Suppressed)
	require.False(t, publish("no version", 0, "").Suppressed)

	res := publish("v1", 1, "xyz")
	require.True(t, res.Suppressed, "version 1 is published after version 2 and a publication without a version")
	require.Equal(t, SuppressReasonVersion, res.SuppressReason)
	require.False(t, publish("v3", 3, "xyz").Suppressed)
	require.True(t, publish("v3 again", 3, "xyz").Suppressed)

	pubs, _, err := e.History(context.Background(), channel, HistoryOptions{Filter: HistoryFilter{Limit: -1}})
	require.NoError(t, err)
	var data []string
	for _, pub := range pubs {
		data = append(data, string(pub.Data))
	}
	require.Equal(t, []string{"v2", "no version", "v3"}, data)
}

func TestMemoryBrokerSubscribeUnsubscribe(t *testing.T) {
	t.Parallel()
	e := testMemoryBroker()
	defer func() { _ = e.node.Shutdown(context.Background()) }()
	require.NoError(t, e.Subscribe("channel"))
	require.NoError(t, e.Unsubscribe("channel"))
}

// testNumStreams returns the number of streams in all shards.
func (h *historyHub) testNumStreams() int {
	n := 0
	for _, s := range h.shards {
		s.RLock()
		n += len(s.streams)
		s.RUnlock()
	}
	return n
}

// testStreamGetAll reads the whole stream of ch under its shard lock.
func (h *historyHub) testStreamGetAll(ch string) ([]memstream.Item, uint64, error) {
	s := h.shard(ch)
	s.RLock()
	defer s.RUnlock()
	return s.streams[ch].Get(0, false, -1, false)
}

// testRemoveScheduled reports whether any shard has a stream removal scheduled.
func (h *historyHub) testRemoveScheduled() bool {
	for _, s := range h.shards {
		s.RLock()
		scheduled := s.nextRemoveCheck != 0
		s.RUnlock()
		if scheduled {
			return true
		}
	}
	return false
}

func TestMemoryHistoryHub(t *testing.T) {
	t.Parallel()
	h := newHistoryHub(0, make(chan struct{}))
	h.runCleanups()
	require.Equal(t, 0, h.testNumStreams())
	ch1 := "channel1"
	ch2 := "channel2"
	pub := newTestPublication()
	_, _, _, _ = h.add(ch1, pub, PublishOptions{HistorySize: 1, HistoryTTL: time.Second})
	_, _, _, _ = h.add(ch1, pub, PublishOptions{HistorySize: 1, HistoryTTL: time.Second})
	_, _, _, _ = h.add(ch2, pub, PublishOptions{HistorySize: 2, HistoryTTL: time.Second})
	_, _, _, _ = h.add(ch2, pub, PublishOptions{HistorySize: 2, HistoryTTL: time.Second})

	hist, _, err := h.get(ch1, HistoryOptions{
		Filter: HistoryFilter{
			Limit: -1,
		},
	})
	require.Equal(t, nil, err)
	require.Equal(t, 1, len(hist))
	hist, _, err = h.get(ch2, HistoryOptions{
		Filter: HistoryFilter{
			Limit: -1,
		},
	})
	require.Equal(t, nil, err)
	require.Equal(t, 2, len(hist))
	time.Sleep(2 * time.Second)

	// test that stream data cleaned up by periodic task
	require.Equal(t, 2, h.testNumStreams())
	items, top, err := h.testStreamGetAll(ch1)
	require.NoError(t, err)
	require.Nil(t, items)
	require.NotZero(t, top)
	items, top, err = h.testStreamGetAll(ch2)
	require.NoError(t, err)
	require.Nil(t, items)
	require.NotZero(t, top)
	hist, _, err = h.get(ch1, HistoryOptions{
		Filter: HistoryFilter{
			Limit: -1,
		},
	})
	require.Equal(t, nil, err)
	require.Equal(t, 0, len(hist))

	// test history messages limit
	_, _, _, _ = h.add(ch1, pub, PublishOptions{HistorySize: 10, HistoryTTL: time.Second})
	_, _, _, _ = h.add(ch1, pub, PublishOptions{HistorySize: 10, HistoryTTL: time.Second})
	_, _, _, _ = h.add(ch1, pub, PublishOptions{HistorySize: 10, HistoryTTL: time.Second})
	_, _, _, _ = h.add(ch1, pub, PublishOptions{HistorySize: 10, HistoryTTL: time.Second})
	hist, _, err = h.get(ch1, HistoryOptions{
		Filter: HistoryFilter{
			Limit: -1,
		},
	})
	require.Equal(t, nil, err)
	require.Equal(t, 4, len(hist))
	hist, _, err = h.get(ch1, HistoryOptions{
		Filter: HistoryFilter{
			Limit: 1,
		},
	})
	require.Equal(t, nil, err)
	require.Equal(t, 1, len(hist))

	// test history limit greater than history size
	_, _, _, _ = h.add(ch1, pub, PublishOptions{HistorySize: 1, HistoryTTL: time.Second})
	_, _, _, _ = h.add(ch1, pub, PublishOptions{HistorySize: 1, HistoryTTL: time.Second})
	hist, _, err = h.get(ch1, HistoryOptions{
		Filter: HistoryFilter{
			Limit: 2,
		},
	})
	require.Equal(t, nil, err)
	require.Equal(t, 1, len(hist))
}

func TestMemoryHistoryHubMetaTTL(t *testing.T) {
	t.Parallel()
	h := newHistoryHub(1*time.Second, make(chan struct{}))
	h.runCleanups()

	ch1 := "channel1"
	ch2 := "channel2"
	pub := newTestPublication()
	require.False(t, h.testRemoveScheduled())
	_, _, _, _ = h.add(ch1, pub, PublishOptions{HistorySize: 1, HistoryTTL: time.Second})
	_, _, _, _ = h.add(ch1, pub, PublishOptions{HistorySize: 1, HistoryTTL: time.Second})
	_, _, _, _ = h.add(ch2, pub, PublishOptions{HistorySize: 2, HistoryTTL: time.Second})
	_, _, _, _ = h.add(ch2, pub, PublishOptions{HistorySize: 2, HistoryTTL: time.Second})
	require.True(t, h.testRemoveScheduled())
	require.Equal(t, 2, h.testNumStreams())
	pubs, _, err := h.get(ch1, HistoryOptions{
		Filter: HistoryFilter{Limit: -1},
	})
	require.NoError(t, err)
	require.Len(t, pubs, 1)
	pubs, _, err = h.get(ch2, HistoryOptions{
		Filter: HistoryFilter{Limit: -1},
	})
	require.NoError(t, err)
	require.Len(t, pubs, 2)

	// Stream cleaned up by the periodic task. Its interval can stretch well past
	// the TTL under load (e.g. the full -race suite), so poll rather than asserting
	// once after a fixed sleep.
	require.Eventually(t, func() bool {
		return h.testNumStreams() == 0 && !h.testRemoveScheduled()
	}, 10*time.Second, 50*time.Millisecond, "history streams should be cleaned up by the periodic task after TTL")
}

func TestMemoryHistoryHubMetaTTLPerChannel(t *testing.T) {
	t.Parallel()
	h := newHistoryHub(300*time.Second, make(chan struct{}))
	h.runCleanups()

	ch1 := "channel1"
	ch2 := "channel2"
	pub := newTestPublication()
	require.False(t, h.testRemoveScheduled())
	_, _, _, _ = h.add(ch1, pub, PublishOptions{HistorySize: 1, HistoryTTL: time.Second, HistoryMetaTTL: time.Second})
	_, _, _, _ = h.add(ch1, pub, PublishOptions{HistorySize: 1, HistoryTTL: time.Second, HistoryMetaTTL: time.Second})
	_, _, _, _ = h.add(ch2, pub, PublishOptions{HistorySize: 2, HistoryTTL: time.Second, HistoryMetaTTL: time.Second})
	_, _, _, _ = h.add(ch2, pub, PublishOptions{HistorySize: 2, HistoryTTL: time.Second, HistoryMetaTTL: time.Second})
	require.True(t, h.testRemoveScheduled())
	require.Equal(t, 2, h.testNumStreams())
	pubs, _, err := h.get(ch1, HistoryOptions{
		Filter:  HistoryFilter{Limit: -1},
		MetaTTL: time.Second,
	})
	require.NoError(t, err)
	require.Len(t, pubs, 1)
	pubs, _, err = h.get(ch2, HistoryOptions{
		Filter:  HistoryFilter{Limit: -1},
		MetaTTL: time.Second,
	})
	require.NoError(t, err)
	require.Len(t, pubs, 2)

	// Stream cleaned up by the periodic task. Its interval can stretch well past
	// the TTL under load (e.g. the full -race suite), so poll rather than asserting
	// once after a fixed sleep.
	require.Eventually(t, func() bool {
		return h.testNumStreams() == 0 && !h.testRemoveScheduled()
	}, 10*time.Second, 50*time.Millisecond, "history streams should be cleaned up by the periodic task after TTL")
}

func TestMemoryBrokerRecover(t *testing.T) {
	t.Parallel()
	e := testMemoryBroker()
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	for i := 0; i < 5; i++ {
		_, err := e.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{HistorySize: 10, HistoryTTL: 2 * time.Second})
		require.NoError(t, err)
	}

	_, streamTop, err := e.History(context.Background(), "channel", HistoryOptions{
		Filter: HistoryFilter{
			Limit: 0,
			Since: nil,
		},
	})
	require.NoError(t, err)

	pubs, _, err := e.History(context.Background(), "channel", HistoryOptions{
		Filter: HistoryFilter{
			Limit: -1,
			Since: &StreamPosition{Offset: 2, Epoch: streamTop.Epoch},
		},
	})
	require.NoError(t, err)
	require.Equal(t, 3, len(pubs))
	require.Equal(t, uint64(3), pubs[0].Offset)
	require.Equal(t, uint64(4), pubs[1].Offset)
	require.Equal(t, uint64(5), pubs[2].Offset)

	for i := 0; i < 10; i++ {
		_, err := e.Publish(context.Background(), "channel", testPublicationData(), PublishOptions{HistorySize: 10, HistoryTTL: 2 * time.Second})
		require.NoError(t, err)
	}

	pubs, _, err = e.History(context.Background(), "channel", HistoryOptions{
		Filter: HistoryFilter{
			Limit: -1,
			Since: &StreamPosition{Offset: 0, Epoch: streamTop.Epoch},
		},
	})
	require.NoError(t, err)
	require.Equal(t, 10, len(pubs))

	pubs, _, err = e.History(context.Background(), "channel", HistoryOptions{
		Filter: HistoryFilter{
			Limit: -1,
			Since: &StreamPosition{Offset: 100, Epoch: streamTop.Epoch},
		},
	})
	require.NoError(t, err)
	require.Equal(t, 0, len(pubs))

	require.NoError(t, e.RemoveHistory(context.Background(), "channel"))
	pubs, _, err = e.History(context.Background(), "channel", HistoryOptions{
		Filter: HistoryFilter{
			Limit: -1,
			Since: &StreamPosition{Offset: 2, Epoch: streamTop.Epoch},
		},
	})
	require.NoError(t, err)
	require.Equal(t, 0, len(pubs))
}

func BenchmarkMemoryPublish_1Ch(b *testing.B) {
	e := testMemoryBroker()
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	rawData := protocol.Raw(`{"bench": true}`)
	b.SetParallelism(getBenchParallelism())
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, err := e.Publish(context.Background(), "channel", rawData, PublishOptions{})
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkMemoryPublish_History_1Ch(b *testing.B) {
	e := testMemoryBroker()
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	rawData := protocol.Raw(`{"bench": true}`)
	chOpts := PublishOptions{HistorySize: 100, HistoryTTL: 60 * time.Second}
	b.SetParallelism(getBenchParallelism())
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			var err error
			streamTop, err := e.Publish(context.Background(), "channel", rawData, chOpts)
			if err != nil {
				b.Fatal(err)
			}
			if streamTop.Offset == 0 {
				b.Fatal("zero offset")
			}
		}
	})
}

func BenchmarkMemoryHistory_1Ch(b *testing.B) {
	e := testMemoryBroker()
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	rawData := protocol.Raw("{}")
	for i := 0; i < 4; i++ {
		_, _ = e.Publish(context.Background(), "channel", rawData, PublishOptions{HistorySize: 4, HistoryTTL: 300 * time.Second})
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _, err := e.History(context.Background(), "channel", HistoryOptions{
				Filter: HistoryFilter{
					Limit: -1,
					Since: nil,
				},
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkMemoryRecover_1Ch(b *testing.B) {
	e := testMemoryBroker()
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	rawData := protocol.Raw("{}")
	numMessages := 1000
	numMissing := 5
	for i := 1; i <= numMessages; i++ {
		_, _ = e.Publish(context.Background(), "channel", rawData, PublishOptions{HistorySize: numMessages, HistoryTTL: 300 * time.Second})
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			pubs, _, err := e.History(context.Background(), "channel", HistoryOptions{
				Filter: HistoryFilter{
					Limit: -1,
					Since: &StreamPosition{Offset: uint64(numMessages - numMissing), Epoch: ""},
				},
			})
			if err != nil {
				b.Fatal(err)
			}
			if len(pubs) != numMissing {
				b.Fail()
			}
		}
	})
}

type recoverTest struct {
	Name              string
	HistorySize       int
	HistoryTTLSeconds int
	NumPublications   int
	SinceOffset       uint64
	NumRecovered      int
	Sleep             int
	Limit             int
	Recovered         bool
	RecoveryMode      RecoveryMode
}

var clientRecoverTests = []recoverTest{
	{"empty_stream", 10, 60, 0, 0, 0, 0, 0, true, RecoveryModeStream},
	{"from_position", 10, 60, 10, 8, 2, 0, 0, true, RecoveryModeStream},
	{"from_position_limited", 10, 60, 10, 5, 0, 0, 2, false, RecoveryModeStream},
	{"from_position_with_server_limit", 10, 60, 10, 5, 0, 0, 1, false, RecoveryModeStream},
	{"from_position_that_already_gone", 10, 60, 20, 8, 0, 0, 0, false, RecoveryModeStream},
	{"from_position_that_not_exist_yet", 10, 60, 20, 108, 0, 0, 0, false, RecoveryModeStream},
	{"same_position_no_pubs_expected", 10, 60, 7, 7, 0, 0, 0, true, RecoveryModeStream},
	{"empty_position_recover_expected", 10, 60, 4, 0, 4, 0, 0, true, RecoveryModeStream},
	{"from_position_in_expired_stream", 10, 1, 10, 8, 0, 3, 0, false, RecoveryModeStream},
	{"from_same_position_in_expired_stream", 10, 1, 1, 1, 0, 3, 0, true, RecoveryModeStream},
	{"from_same_position_in_expired_stream", 10, 1, 1, 1, 0, 3, 0, true, RecoveryModeStream},

	{"cache_empty_stream", 10, 60, 0, 0, 0, 0, 0, false, RecoveryModeCache},
	{"cache_from_position", 10, 60, 10, 8, 1, 0, 0, true, RecoveryModeCache},
	{"cache_from_position_limited", 10, 60, 10, 5, 1, 0, 2, true, RecoveryModeCache},
	{"cache_from_position_with_server_limit", 10, 60, 10, 5, 1, 0, 1, true, RecoveryModeCache},
	{"cache_from_position_that_already_gone", 10, 60, 20, 8, 1, 0, 0, true, RecoveryModeCache},
	{"cache_from_position_that_not_exist_yet", 10, 60, 20, 108, 1, 0, 0, true, RecoveryModeCache},
	{"cache_same_position_no_pubs_expected", 10, 60, 7, 7, 0, 0, 0, true, RecoveryModeCache},
	{"cache_empty_position_recover_expected", 10, 60, 4, 0, 1, 0, 0, true, RecoveryModeCache},
	{"cache_from_position_in_expired_stream", 10, 1, 10, 8, 0, 3, 0, false, RecoveryModeCache},
	{"cache_from_same_position_in_expired_stream", 10, 1, 1, 1, 0, 3, 0, true, RecoveryModeCache},
	{"cache_from_same_position_in_expired_stream", 10, 1, 1, 1, 0, 3, 0, true, RecoveryModeCache},
}

type recoverTestChannel struct {
	ChannelPrefix string
}

var recoverTestChannels = []recoverTestChannel{
	{"test_recovery_memory_offset_"},
}

func TestClientSubscribeRecover(t *testing.T) {
	t.Parallel()
	for _, tt := range clientRecoverTests {
		t.Run(tt.Name, func(t *testing.T) {
			t.Parallel()
			node := defaultNodeNoHandlers()
			node.config.RecoveryMaxPublicationLimit = tt.Limit
			node.config.Metrics.EnableRecoveredPublicationsHistogram = true

			node.OnCacheEmpty(func(event CacheEmptyEvent) (CacheEmptyReply, error) {
				return CacheEmptyReply{}, nil
			})

			node.OnConnect(func(client *Client) {
				client.OnSubscribe(func(event SubscribeEvent, cb SubscribeCallback) {
					opts := SubscribeOptions{EnableRecovery: true, RecoveryMode: tt.RecoveryMode}
					cb(SubscribeReply{Options: opts}, nil)
				})
			})

			for _, recoverTestChannel := range recoverTestChannels {
				channel := recoverTestChannel.ChannelPrefix + tt.Name

				client := newTestClient(t, node, "42")

				for i := 1; i <= tt.NumPublications; i++ {
					_, _ = node.Publish(channel, []byte(`{"n": `+strconv.Itoa(i)+`}`), WithHistory(tt.HistorySize, time.Duration(tt.HistoryTTLSeconds)*time.Second))
				}

				time.Sleep(time.Duration(tt.Sleep) * time.Second)

				// If the scenario expects history to be expired by now
				// (Sleep > HistoryTTL), wait for the broker's periodic
				// cleanup tick to actually clear it. Under -race the 1s
				// cleanup tick can stretch past the configured Sleep,
				// leaving stale state and causing flaky asserts.
				if tt.HistoryTTLSeconds > 0 && tt.Sleep > tt.HistoryTTLSeconds {
					require.Eventually(t, func() bool {
						pubs, _, err := node.broker.History(context.Background(), channel, HistoryOptions{
							Filter: HistoryFilter{Limit: -1},
						})
						return err == nil && len(pubs) == 0
					}, 10*time.Second, 50*time.Millisecond, "expected history to be expired")
				}

				connectClientV2(t, client)

				_, streamTop, err := node.broker.History(context.Background(), channel, HistoryOptions{
					Filter: HistoryFilter{
						Limit: 0,
						Since: nil,
					},
				})
				require.NoError(t, err)

				subscribeCmd := &protocol.SubscribeRequest{
					Channel: channel,
					Recover: true,
					Epoch:   streamTop.Epoch,
					Offset:  tt.SinceOffset,
				}

				rwWrapper := testReplyWriterWrapper()

				disconnect := client.handleSubscribe(subscribeCmd, &protocol.Command{}, time.Now(), rwWrapper.rw)
				require.Nil(t, disconnect)
				require.Nil(t, rwWrapper.replies[0].Error)
				res := extractSubscribeResult(rwWrapper.replies)
				require.Equal(t, tt.Recovered, res.Recovered)
				require.Equal(t, tt.NumRecovered, len(res.Publications))
				if len(res.Publications) > 1 {
					require.True(t, res.Publications[0].Offset < res.Publications[1].Offset)
				}
			}
			_ = node.Shutdown(context.Background())
		})
	}
}

// SubscribeOptions.RecoveryMaxPublicationLimit overrides
// Config.RecoveryMaxPublicationLimit for one subscription, raising or lowering
// it: 8 publications missed here.
func TestClientSubscribeRecover_SubscriptionLimit(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		configLimit  int
		subLimit     int
		recovered    bool
		numRecovered int
	}{
		{"config limit", 3, 0, false, 0},
		{"subscription limit raises it", 3, 10, true, 8},
		{"subscription limit of the missed number", 3, 8, true, 8},
		{"subscription limit lowers it", 0, 5, false, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			node := defaultNodeNoHandlers()
			defer func() { _ = node.Shutdown(context.Background()) }()
			node.config.RecoveryMaxPublicationLimit = tt.configLimit
			node.OnConnect(func(c *Client) {
				c.OnSubscribe(func(_ SubscribeEvent, cb SubscribeCallback) {
					cb(SubscribeReply{Options: SubscribeOptions{EnableRecovery: true, RecoveryMaxPublicationLimit: tt.subLimit}}, nil)
				})
			})
			const ch = "recover_subscription_limit"
			for i := 1; i <= 10; i++ {
				_, err := node.Publish(ch, []byte(`{"n":`+strconv.Itoa(i)+`}`), WithHistory(10, time.Minute))
				require.NoError(t, err)
			}
			_, top, err := node.broker.History(context.Background(), ch, HistoryOptions{})
			require.NoError(t, err)

			client := newTestClientV2(t, node, "u")
			connectClientV2(t, client)
			rw := testReplyWriterWrapper()
			require.Nil(t, client.handleSubscribe(&protocol.SubscribeRequest{Channel: ch, Recover: true, Epoch: top.Epoch, Offset: 2}, &protocol.Command{Id: 1}, time.Now(), rw.rw))
			require.Nil(t, rw.replies[0].Error)
			res := extractSubscribeResult(rw.replies)
			require.Equal(t, tt.recovered, res.Recovered)
			require.Len(t, res.Publications, tt.numRecovered)
		})
	}
}

// In cache recovery with a tags filter, the subscription's limit bounds how
// far back the newest publication passing the filter is looked for.
func TestClientSubscribeCacheRecovery_SubscriptionLimit(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name     string
		subLimit int
		found    bool
	}{
		{"config limit", 0, false},
		{"subscription limit", 4, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			node := defaultNodeNoHandlers()
			defer func() { _ = node.Shutdown(context.Background()) }()
			node.config.RecoveryMaxPublicationLimit = 2
			node.OnConnect(func(c *Client) {
				c.OnSubscribe(func(_ SubscribeEvent, cb SubscribeCallback) {
					cb(SubscribeReply{Options: SubscribeOptions{
						EnableRecovery:              true,
						RecoveryMode:                RecoveryModeCache,
						ServerTagsFilter:            &FilterNode{Key: "team", Cmp: "eq", Val: "eng"},
						RecoveryMaxPublicationLimit: tt.subLimit,
					}}, nil)
				})
			})
			const ch = "cache_recovery_subscription_limit"
			// The newest publication passing the filter is the 4th newest.
			for i, team := range []string{"eng", "sales", "sales", "sales"} {
				_, err := node.Publish(ch, []byte(`{"n":`+strconv.Itoa(i)+`}`), WithHistory(10, time.Minute), WithTags(map[string]string{"team": team}))
				require.NoError(t, err)
			}

			client := newTestClientV2(t, node, "u")
			connectClientV2(t, client)
			rw := testReplyWriterWrapper()
			require.Nil(t, client.handleSubscribe(&protocol.SubscribeRequest{Channel: ch, Recover: true}, &protocol.Command{Id: 1}, time.Now(), rw.rw))
			require.Nil(t, rw.replies[0].Error)
			res := extractSubscribeResult(rw.replies)
			if !tt.found {
				require.Empty(t, res.Publications)
				return
			}
			require.Len(t, res.Publications, 1)
			require.Equal(t, "eng", res.Publications[0].Tags["team"])
		})
	}
}

const historyIterationChannel = "test"

type historyIterationTest struct {
	NumMessages int
	IterateBy   int
}

func (it *historyIterationTest) prepareHistoryIteration(t testing.TB, node *Node) StreamPosition {
	numMessages := it.NumMessages

	channel := historyIterationChannel

	historyResult, err := node.History(channel)
	require.NoError(t, err)
	startPosition := historyResult.StreamPosition

	for i := 1; i <= numMessages; i++ {
		_, err := node.Publish(channel, []byte(`{}`), WithHistory(numMessages, time.Hour))
		require.NoError(t, err)
	}

	historyResult, err = node.History(channel, WithLimit(NoLimit))
	require.NoError(t, err)
	require.Equal(t, numMessages, len(historyResult.Publications))
	return startPosition
}

func (it *historyIterationTest) testHistoryIteration(t testing.TB, node *Node, startPosition StreamPosition) {
	var (
		n         int
		offset    = startPosition.Offset
		epoch     = startPosition.Epoch
		iterateBy = it.IterateBy
	)
	for {
		res, err := node.History(
			historyIterationChannel,
			WithSince(&StreamPosition{Offset: offset, Epoch: epoch}),
			WithLimit(iterateBy),
		)
		if err != nil {
			t.Fatal(err)
		}
		offset += uint64(iterateBy)
		if len(res.Publications) == 0 {
			break
		}
		n += len(res.Publications)
	}
	if n != it.NumMessages {
		t.Fatal("num messages mismatch")
	}
}

func (it *historyIterationTest) testHistoryIterationReverse(t testing.TB, node *Node, startPosition StreamPosition) {
	var (
		n         int
		epoch     = startPosition.Epoch
		iterateBy = it.IterateBy
	)
	var since *StreamPosition
outer:
	for {
		res, err := node.History(
			historyIterationChannel,
			WithSince(since),
			WithLimit(iterateBy),
			WithReverse(true),
		)
		if err != nil {
			t.Fatal(err)
		}
		var checkOffset uint64
	loop:
		for _, pub := range res.Publications {
			n += 1
			if pub.Offset == startPosition.Offset+1 {
				break outer
			}
			if checkOffset == 0 {
				checkOffset = pub.Offset
				continue loop
			}
			if pub.Offset > checkOffset {
				t.Fatal("incorrect order")
			}
			checkOffset = pub.Offset
		}
		if len(res.Publications) == 0 || len(res.Publications) < iterateBy {
			break
		}
		earliestPub := res.Publications[len(res.Publications)-1]
		since = &StreamPosition{Offset: earliestPub.Offset, Epoch: epoch}
	}
	if n != it.NumMessages {
		t.Fatalf("num messages mismatch, expected %d, got %d", it.NumMessages, n)
	}
}

// testBrokerHistoryReverseSince reads from the broker: Node rejects a reverse
// read since offset 0.
func testBrokerHistoryReverseSince(t *testing.T, broker Broker) {
	t.Helper()
	ctx := context.Background()
	ch := "reverse_since_" + strconv.FormatInt(time.Now().UnixNano(), 10)
	var epoch string
	for range 5 {
		res, err := broker.Publish(ctx, ch, []byte("{}"), PublishOptions{HistorySize: 10, HistoryTTL: time.Minute})
		require.NoError(t, err)
		epoch = res.Epoch
	}
	for since, want := range [][]uint64{
		nil, nil, {1}, {2, 1}, {3, 2, 1}, {4, 3, 2, 1},
		// Above the top.
		{5, 4, 3, 2, 1}, {5, 4, 3, 2, 1}, {5, 4, 3, 2, 1},
	} {
		pubs, sp, err := broker.History(ctx, ch, HistoryOptions{
			Filter: HistoryFilter{Since: &StreamPosition{Offset: uint64(since), Epoch: epoch}, Limit: -1, Reverse: true},
		})
		require.NoError(t, err)
		require.Equal(t, StreamPosition{Offset: 5, Epoch: epoch}, sp)
		var got []uint64
		for _, pub := range pubs {
			got = append(got, pub.Offset)
		}
		require.Equal(t, want, got, "since %d", since)
	}
}

func TestMemoryBrokerHistoryReverseSince(t *testing.T) {
	t.Parallel()
	e := testMemoryBroker()
	defer func() { _ = e.node.Shutdown(context.Background()) }()
	testBrokerHistoryReverseSince(t, e)
}

func TestMemoryBrokerHistoryIteration(t *testing.T) {
	t.Parallel()
	e := testMemoryBroker()
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	it := historyIterationTest{10000, 100}
	startPosition := it.prepareHistoryIteration(t, e.node)
	it.testHistoryIteration(t, e.node, startPosition)
}

func TestMemoryBrokerHistoryIterationReverse(t *testing.T) {
	t.Parallel()
	e := testMemoryBroker()
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	it := historyIterationTest{10000, 100}
	startPosition := it.prepareHistoryIteration(t, e.node)
	it.testHistoryIterationReverse(t, e.node, startPosition)
}

func BenchmarkMemoryBrokerHistoryIteration(b *testing.B) {
	e := testMemoryBroker()
	defer func() { _ = e.node.Shutdown(context.Background()) }()

	it := historyIterationTest{10000, 100}
	startPosition := it.prepareHistoryIteration(b, e.node)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		it.testHistoryIteration(b, e.node, startPosition)
	}
}

func TestMemoryHistoryHubPrevPub(t *testing.T) {
	t.Parallel()
	h := newHistoryHub(0, make(chan struct{}))
	h.runCleanups()
	require.Equal(t, 0, h.testNumStreams())
	defer h.close()
	ch1 := "channel1"
	pub := newTestPublication()
	_, prevPub, _, _ := h.add(ch1, pub, PublishOptions{HistorySize: 1, HistoryTTL: time.Second, UseDelta: true})
	require.Nil(t, prevPub)
	_, prevPub, _, _ = h.add(ch1, pub, PublishOptions{HistorySize: 1, HistoryTTL: time.Second, UseDelta: true})
	require.NotNil(t, prevPub)
}

// TestMemoryBroker_Publish_StreamWithCustomIdempotentTTL covers the
// IdempotentResultTTL != 0 branch in the HistorySize > 0 path of Publish.
func TestMemoryBroker_Publish_StreamWithCustomIdempotentTTL(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	broker, ok := node.broker.(*MemoryBroker)
	require.True(t, ok)

	res, err := broker.Publish(context.Background(), "test_idemp_stream", []byte(`{"x":1}`), PublishOptions{
		HistorySize:         10,
		HistoryTTL:          time.Minute,
		IdempotencyKey:      "abc",
		IdempotentResultTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	require.False(t, res.Suppressed)
	require.Greater(t, res.Offset, uint64(0))

	// Second publish with same idempotency key is suppressed and returns the
	// cached position.
	res2, err := broker.Publish(context.Background(), "test_idemp_stream", []byte(`{"x":2}`), PublishOptions{
		HistorySize:         10,
		HistoryTTL:          time.Minute,
		IdempotencyKey:      "abc",
		IdempotentResultTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	require.True(t, res2.Suppressed)
	require.Equal(t, SuppressReasonIdempotency, res2.SuppressReason)
	require.Equal(t, res.Offset, res2.Offset)
}

// TestMemoryBroker_Publish_StreamlessWithCustomIdempotentTTL covers the
// IdempotentResultTTL != 0 branch in the no-stream path of Publish.
func TestMemoryBroker_Publish_StreamlessWithCustomIdempotentTTL(t *testing.T) {
	t.Parallel()
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()
	broker, ok := node.broker.(*MemoryBroker)
	require.True(t, ok)

	_, err := broker.Publish(context.Background(), "test_idemp_streamless", []byte(`{"x":1}`), PublishOptions{
		IdempotencyKey:      "k",
		IdempotentResultTTL: 30 * time.Second,
	})
	require.NoError(t, err)

	res2, err := broker.Publish(context.Background(), "test_idemp_streamless", []byte(`{"x":2}`), PublishOptions{
		IdempotencyKey:      "k",
		IdempotentResultTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	require.True(t, res2.Suppressed)
}
