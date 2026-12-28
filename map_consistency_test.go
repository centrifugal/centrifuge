package centrifuge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/centrifugal/protocol"
	"github.com/stretchr/testify/require"
)

// Convergence of map subscriptions: with no writes in flight, a subscriber
// which folds what it received has the same entries as a new read of the state.

// hookMapBroker runs afterReadState between a state read and its use.
type hookMapBroker struct {
	*MemoryMapBroker
	afterReadState func(opts MapReadStateOptions)
	failReadState  bool
}

func (b *hookMapBroker) ReadState(ctx context.Context, ch string, opts MapReadStateOptions) (MapStateResult, error) {
	if b.failReadState {
		return MapStateResult{}, errors.New("read failed")
	}
	res, err := b.MemoryMapBroker.ReadState(ctx, ch, opts)
	if b.afterReadState != nil && opts.Limit != 0 {
		b.afterReadState(opts)
	}
	return res, err
}

type mapReplica struct {
	entries map[string]string
}

func (r *mapReplica) apply(key, data string, removed bool) {
	if removed {
		delete(r.entries, key)
	} else {
		r.entries[key] = data
	}
}

// pushes applies publications from the sink until it is quiet.
func (r *mapReplica) pushes(sink chan []byte, quiet time.Duration) {
	for {
		select {
		case frame := <-sink:
			for _, line := range bytes.Split(frame, []byte("\n")) {
				var msg struct {
					Push struct {
						Pub *struct {
							Key     string          `json:"key"`
							Data    json.RawMessage `json:"data"`
							Removed bool            `json:"removed"`
						} `json:"pub"`
					} `json:"push"`
				}
				if json.Unmarshal(line, &msg) == nil && msg.Push.Pub != nil {
					r.apply(msg.Push.Pub.Key, string(msg.Push.Pub.Data), msg.Push.Pub.Removed)
				}
			}
		case <-time.After(quiet):
			return
		}
	}
}

func (r *mapReplica) keys() []string {
	keys := make([]string, 0, len(r.entries))
	for k := range r.entries {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

type mapConvergenceClient struct {
	client  *Client
	sink    chan []byte
	replica *mapReplica
}

// subscribe does the whole subscribe flow as an SDK does.
func newMapConvergenceClient(t *testing.T, node *Node, channel string, tf *protocol.FilterNode, betweenPages func()) *mapConvergenceClient {
	transport := newTestTransport(func() {})
	transport.sink = make(chan []byte, 10000)
	transport.setProtocolVersion(ProtocolVersion2)
	client, _ := newClient(t, SetCredentials(context.Background(), &Credentials{UserID: "user"}), node, transport)
	connectClientV2(t, client)
	c := &mapConvergenceClient{client: client, sink: transport.sink, replica: &mapReplica{entries: map[string]string{}}}
	req := &protocol.SubscribeRequest{Channel: channel, Type: int32(SubscriptionTypeMap), Phase: MapPhaseState, Limit: 100, Tf: tf}
	for {
		res := subscribeMapClient(t, client, req)
		for _, pub := range res.State {
			c.replica.apply(pub.Key, string(pub.Data), false)
		}
		for _, pub := range res.Publications {
			c.replica.apply(pub.Key, string(pub.Data), pub.Removed)
		}
		if res.Phase == MapPhaseLive {
			return c
		}
		next := &protocol.SubscribeRequest{Channel: channel, Type: req.Type, Phase: MapPhaseState, Limit: 100, Cursor: res.Cursor, Epoch: res.Epoch, Offset: res.Offset}
		if res.Phase == MapPhaseStream || res.Cursor == "" {
			next.Phase = MapPhaseStream
		}
		req = next
		if betweenPages != nil {
			betweenPages()
		}
	}
}

func newConvergenceNode(t *testing.T, positioned bool) (*Node, *hookMapBroker) {
	node, memory := newTestNodeWithMapBroker(t)
	if positioned {
		setTestMapChannelOptionsConverging(node)
	}
	broker := &hookMapBroker{MemoryMapBroker: memory}
	node.SetMapBroker(broker)
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(e SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{Type: SubscriptionTypeMap, AllowTagsFilter: true}}, nil)
		})
	})
	return node, broker
}

func stateKeys(t *testing.T, b *MemoryMapBroker, ch string, match func(*Publication) bool) []string {
	res, err := b.ReadState(context.Background(), ch, MapReadStateOptions{Limit: -1})
	require.NoError(t, err)
	r := &mapReplica{entries: map[string]string{}}
	for _, pub := range res.Publications {
		if match == nil || match(pub) {
			r.apply(pub.Key, string(pub.Data), false)
		}
	}
	return r.keys()
}

func testRemovalDuringSubscribe(t *testing.T, positioned bool) {
	node, broker := newConvergenceNode(t, positioned)
	ctx := context.Background()
	for _, key := range []string{"a", "b"} {
		_, err := broker.Publish(ctx, "test", key, MapPublishOptions{Data: []byte(`1`)})
		require.NoError(t, err)
	}
	broker.afterReadState = func(MapReadStateOptions) {
		broker.afterReadState = nil
		_, err := broker.Remove(ctx, "test", "b", MapRemoveOptions{})
		require.NoError(t, err)
	}
	c := newMapConvergenceClient(t, node, "test", nil, nil)
	c.replica.pushes(c.sink, 300*time.Millisecond)
	require.Equal(t, stateKeys(t, broker.MemoryMapBroker, "test", nil), c.replica.keys())
}

func TestMapConvergence_RemovalDuringSubscribe_Positioned(t *testing.T) {
	testRemovalDuringSubscribe(t, true)
}

func TestMapConvergence_RemovalDuringSubscribe_Ephemeral(t *testing.T) {
	testRemovalDuringSubscribe(t, false)
}

// 1000 entries in 10 pages, 20 ms between pages, 50 removals and 50 new keys a second.
func testChurnDuringPagination(t *testing.T, positioned bool) {
	node, broker := newConvergenceNode(t, positioned)
	ctx := context.Background()
	for i := 0; i < 1000; i++ {
		_, err := broker.Publish(ctx, "test", fmt.Sprintf("k%04d", i), MapPublishOptions{Data: []byte(`1`)})
		require.NoError(t, err)
	}
	n := 0
	c := newMapConvergenceClient(t, node, "test", nil, func() {
		time.Sleep(20 * time.Millisecond)
		_, err := broker.Remove(ctx, "test", fmt.Sprintf("k%04d", rand.Intn(1000)), MapRemoveOptions{})
		require.NoError(t, err)
		n++
		_, err = broker.Publish(ctx, "test", fmt.Sprintf("new%04d", n), MapPublishOptions{Data: []byte(`1`)})
		require.NoError(t, err)
	})
	c.replica.pushes(c.sink, 300*time.Millisecond)
	want := stateKeys(t, broker.MemoryMapBroker, "test", nil)
	have := map[string]bool{}
	for _, k := range c.replica.keys() {
		have[k] = true
	}
	missing := 0
	for _, k := range want {
		if !have[k] {
			missing++
		}
		delete(have, k)
	}
	require.Zero(t, missing+len(have), "%d writes during the load: %d entries missing, %d removed entries still shown", 2*n, missing, len(have))
}

func TestMapConvergence_ChurnDuringPagination_Positioned(t *testing.T) {
	testChurnDuringPagination(t, true)
}

func TestMapConvergence_ChurnDuringPagination_Ephemeral(t *testing.T) {
	testChurnDuringPagination(t, false)
}

// The tags of a key change, so that it doesn't match the filter any more.
func TestMapConvergence_TagsChange(t *testing.T) {
	node, broker := newConvergenceNode(t, true)
	ctx := context.Background()
	publish := func(status string) {
		_, err := broker.Publish(ctx, "test", "ticket", MapPublishOptions{Data: []byte(`"` + status + `"`), Tags: map[string]string{"status": status}})
		require.NoError(t, err)
	}
	publish("open")
	c := newMapConvergenceClient(t, node, "test", &protocol.FilterNode{Key: "status", Cmp: "eq", Val: "open"}, nil)
	require.Equal(t, []string{"ticket"}, c.replica.keys())
	match := func(p *Publication) bool { return p.Tags["status"] == "open" }

	publish("closed")
	c.replica.pushes(c.sink, 300*time.Millisecond)
	afterChange := c.replica.keys()
	_, err := broker.Remove(ctx, "test", "ticket", MapRemoveOptions{})
	require.NoError(t, err)
	c.replica.pushes(c.sink, 300*time.Millisecond)
	require.Equal(t, stateKeys(t, broker.MemoryMapBroker, "test", match), c.replica.keys(), "after the removal; after the tags change: %v", afterChange)
}

// A late write of an old version after the key was removed.
func TestMapConvergence_OldVersionAfterRemoval(t *testing.T) {
	_, broker := newConvergenceNode(t, true)
	ctx := context.Background()
	_, err := broker.Publish(ctx, "test", "k", MapPublishOptions{Data: []byte(`5`), Version: 5})
	require.NoError(t, err)
	res, err := broker.Publish(ctx, "test", "k", MapPublishOptions{Data: []byte(`4`), Version: 4})
	require.NoError(t, err)
	require.True(t, res.Suppressed, "suppressed while the key exists")
	_, err = broker.Remove(ctx, "test", "k", MapRemoveOptions{Version: 5})
	require.NoError(t, err)
	_, err = broker.Publish(ctx, "test", "k", MapPublishOptions{Data: []byte(`4`), Version: 4})
	require.NoError(t, err)
	require.Empty(t, stateKeys(t, broker.MemoryMapBroker, "test", nil), "the removed key is back")
}

// A load of an ephemeral map which doesn't go live leaves nothing behind.
func TestMapConvergence_EphemeralLoadAbandoned(t *testing.T) {
	end := map[string]func(c *Client){
		"unsubscribe": func(c *Client) { c.Unsubscribe("test") },
		"disconnect":  func(c *Client) { _ = c.close(DisconnectForceNoReconnect) },
		"cleanup":     func(c *Client) { c.cleanupMapSubscribing("test") },
		"error":       nil,
	}
	for name, f := range end {
		t.Run(name, func(t *testing.T) {
			node, broker := newConvergenceNode(t, false)
			ctx := context.Background()
			for i := 0; i < 10; i++ {
				_, err := broker.Publish(ctx, "test", fmt.Sprint(i), MapPublishOptions{Data: []byte(`1`)})
				require.NoError(t, err)
			}
			client := newTestConnectedClientV2(t, node, "user")
			res := subscribeMapClient(t, client, &protocol.SubscribeRequest{Channel: "test", Type: int32(SubscriptionTypeMap), Phase: MapPhaseState, Limit: 5})
			require.NotEmpty(t, res.Cursor)
			require.Equal(t, 1, node.hub.NumSubscribers("test"), "joined while loading")
			_, err := broker.Publish(ctx, "test", "0", MapPublishOptions{Data: []byte(`2`)})
			require.NoError(t, err)
			require.Positive(t, client.pubSubSync.Held())
			if f == nil {
				broker.failReadState = true
				subscribeMapClientExpectError(t, client, &protocol.SubscribeRequest{Channel: "test", Type: int32(SubscriptionTypeMap), Phase: MapPhaseState, Limit: 5, Cursor: res.Cursor})
			} else {
				f(client)
			}
			require.Eventually(t, func() bool {
				return node.hub.NumSubscribers("test") == 0 && client.pubSubSync.Held() == 0 && !client.pubSubSync.Buffering()
			}, 5*time.Second, 5*time.Millisecond)
		})
	}
}

// Many updates of few keys during a load fit into the queue: only the last ones
// are kept.
func TestMapConvergence_EphemeralManyUpdatesDuringLoad(t *testing.T) {
	node, broker := newConvergenceNode(t, false)
	node.config.ClientQueueMaxSize = 20000
	ctx := context.Background()
	for i := 0; i < 300; i++ {
		_, err := broker.Publish(ctx, "test", fmt.Sprintf("k%03d", i), MapPublishOptions{Data: []byte(`0`)})
		require.NoError(t, err)
	}
	c := newMapConvergenceClient(t, node, "test", nil, func() {
		for i := 1; i <= 2000; i++ {
			_, err := broker.Publish(ctx, "test", fmt.Sprintf("k%03d", i%20), MapPublishOptions{Data: []byte(fmt.Sprint(i))})
			require.NoError(t, err)
		}
	})
	c.replica.pushes(c.sink, 300*time.Millisecond)
	require.Contains(t, c.client.channels, "test", "no resubscribe needed")
	require.Equal(t, stateKeys(t, broker.MemoryMapBroker, "test", nil), c.replica.keys())
	require.Equal(t, "2000", c.replica.entries["k000"])
	require.Equal(t, "1999", c.replica.entries["k019"])
}

// Every way a change of tags gets to a subscriber.
func TestMapConvergence_TagsChangePaths(t *testing.T) {
	open, closed := map[string]string{"status": "open"}, map[string]string{"status": "closed"}
	isOpen := &protocol.FilterNode{Key: "status", Cmp: "eq", Val: "open"}
	notClosed := &protocol.FilterNode{Key: "status", Cmp: "neq", Val: "closed"}
	publish := func(t *testing.T, b MapBroker, key string, tags map[string]string) {
		_, err := b.Publish(context.Background(), "test", key, MapPublishOptions{Data: []byte(`"` + tags["status"] + `"`), Tags: tags})
		require.NoError(t, err)
	}
	for _, positioned := range []bool{true, false} {
		t.Run(fmt.Sprintf("live positioned=%v", positioned), func(t *testing.T) {
			node, broker := newConvergenceNode(t, positioned)
			publish(t, broker, "a", open)
			publish(t, broker, "b", open)
			publish(t, broker, "untagged", nil)
			c := newMapConvergenceClient(t, node, "test", isOpen, nil)
			n := newMapConvergenceClient(t, node, "test", notClosed, nil)
			all := newMapConvergenceClient(t, node, "test", nil, nil)
			drainSink(all.sink)
			require.Equal(t, []string{"a", "b"}, c.replica.keys())
			require.Equal(t, []string{"a", "b", "untagged"}, n.replica.keys())
			publish(t, broker, "a", closed)
			publish(t, broker, "untagged", closed)
			publish(t, broker, "never", closed)
			for _, frame := range drainSinkFor(c.sink, 200*time.Millisecond) {
				require.NotContains(t, string(frame), "closed", "nothing of the new entry")
				require.NotContains(t, string(frame), "never")
				c.sink <- frame
			}
			for _, frame := range drainSinkFor(all.sink, 200*time.Millisecond) {
				require.NotContains(t, string(frame), "prev_tags")
				require.NotContains(t, string(frame), "tags_changed")
				require.NotContains(t, string(frame), "removed", "one publication for others")
			}
			c.replica.pushes(c.sink, 100*time.Millisecond)
			n.replica.pushes(n.sink, 100*time.Millisecond)
			require.Equal(t, []string{"b"}, c.replica.keys())
			require.Equal(t, []string{"b"}, n.replica.keys())
			publish(t, broker, "a", open)
			c.replica.pushes(c.sink, 100*time.Millisecond)
			require.Equal(t, []string{"a", "b"}, c.replica.keys(), "back again")
			_, err := broker.Remove(context.Background(), "test", "a", MapRemoveOptions{Tags: closed})
			require.NoError(t, err)
			c.replica.pushes(c.sink, 100*time.Millisecond)
			require.Equal(t, []string{"b"}, c.replica.keys(), "a removal with its own tags")
		})
	}
	t.Run("while loading", func(t *testing.T) {
		// changes: few are merged at go-live, many go through stream pages.
		for _, changes := range []int{3, 350} {
			node, broker := newConvergenceNode(t, true)
			node.config.Map.GetMapChannelOptions = func(string) MapChannelOptions {
				return MapChannelOptions{Mode: MapModeRecoverable, KeyTTL: time.Minute, StreamSize: 1000, MinPageSize: 1}
			}
			for i := 0; i < 400; i++ {
				publish(t, broker, fmt.Sprintf("k%03d", i), open)
			}
			first := true
			c := newMapConvergenceClient(t, node, "test", isOpen, func() {
				if !first {
					return
				}
				first = false
				for i := 0; i < changes; i++ {
					publish(t, broker, fmt.Sprintf("k%03d", i), closed)
				}
			})
			c.replica.pushes(c.sink, 100*time.Millisecond)
			require.Len(t, c.replica.entries, 400-changes)
			require.Equal(t, stateKeys(t, broker.MemoryMapBroker, "test", func(p *Publication) bool { return p.Tags["status"] == "open" }), c.replica.keys())
		}
	})
	t.Run("recovery", func(t *testing.T) {
		node, broker := newConvergenceNode(t, true)
		publish(t, broker, "a", open)
		publish(t, broker, "b", open)
		pos, err := broker.ReadStream(context.Background(), "test", MapReadStreamOptions{})
		require.NoError(t, err)
		publish(t, broker, "a", closed)
		publish(t, broker, "c", closed)
		client := newTestConnectedClientV2(t, node, "user")
		res := subscribeMapClient(t, client, &protocol.SubscribeRequest{
			Channel: "test", Type: int32(SubscriptionTypeMap), Phase: MapPhaseLive, Recover: true,
			Offset: pos.Position.Offset, Epoch: pos.Position.Epoch, Tf: isOpen,
		})
		require.True(t, res.Recovered)
		require.Equal(t, uint64(4), res.Offset)
		require.Len(t, res.Publications, 1)
		require.True(t, res.Publications[0].Removed)
		require.Equal(t, "a", res.Publications[0].Key)
		require.Empty(t, res.Publications[0].Data)
		require.Equal(t, open, res.Publications[0].Tags)
		require.False(t, res.Publications[0].TagsChanged)
	})
}

func drainSinkFor(sink chan []byte, d time.Duration) (frames [][]byte) {
	for {
		select {
		case f := <-sink:
			frames = append(frames, f)
		case <-time.After(d):
			return frames
		}
	}
}

func TestMemoryMapBroker_PrevTagsAndRemovedVersions(t *testing.T) {
	node, broker := newTestNodeWithMapBroker(t)
	setTestMapChannelOptionsConverging(node)
	testMapBrokerPrevTags(t, broker, "tags")
	testMapBrokerRemovedVersions(t, broker, "versions")
}

func testMapBrokerPrevTags(t *testing.T, broker MapBroker, ch string) {
	ctx := context.Background()
	a, ab := map[string]string{"a": "1"}, map[string]string{"a": "1", "b": "", "long": strings.Repeat("значение", 40)}
	steps := []struct{ tags, prev map[string]string }{
		{nil, nil}, {nil, nil}, {a, map[string]string{}}, {a, nil}, {ab, a}, {ab, nil}, {a, ab}, {nil, a},
	}
	for i, s := range steps {
		_, err := broker.Publish(ctx, ch, "k", MapPublishOptions{Data: []byte(fmt.Sprint(i)), Tags: s.tags, UseDelta: i%2 == 0})
		require.NoError(t, err)
	}
	res, err := broker.ReadStream(ctx, ch, MapReadStreamOptions{Filter: StreamFilter{Limit: -1}})
	require.NoError(t, err)
	require.Len(t, res.Publications, len(steps))
	for i, s := range steps {
		pub := res.Publications[i]
		require.Equal(t, s.prev == nil, pub.PrevTags == nil, "step %d: %v", i, pub.PrevTags)
		if len(s.prev) > 0 {
			require.Equal(t, s.prev, pub.PrevTags, "step %d", i)
		}
		require.Equal(t, len(s.tags), len(pub.Tags), "step %d", i)
		require.Equal(t, fmt.Sprint(i), string(pub.Data))
	}
	state, err := broker.ReadState(ctx, ch, MapReadStateOptions{Limit: -1})
	require.NoError(t, err)
	require.Len(t, state.Publications, 1)

	// Removals: with the tags of the entry, and with their own.
	for i, s := range []struct{ entry, removal, tags, prev map[string]string }{
		{a, nil, a, nil}, {a, a, a, nil}, {a, ab, ab, a}, {nil, a, a, map[string]string{}},
	} {
		_, err := broker.Publish(ctx, ch, "r", MapPublishOptions{Data: []byte(`1`), Tags: s.entry})
		require.NoError(t, err)
		_, err = broker.Remove(ctx, ch, "r", MapRemoveOptions{Tags: s.removal})
		require.NoError(t, err)
		res, err := broker.ReadStream(ctx, ch, MapReadStreamOptions{Filter: StreamFilter{Limit: 1, Reverse: true}})
		require.NoError(t, err)
		require.Len(t, res.Publications, 1)
		pub := res.Publications[0]
		require.True(t, pub.Removed)
		require.Equal(t, s.tags, pub.Tags, "removal %d", i)
		require.Equal(t, s.prev == nil, pub.PrevTags == nil, "removal %d", i)
		if len(s.prev) > 0 {
			require.Equal(t, s.prev, pub.PrevTags, "removal %d", i)
		}
	}
}

func testMapBrokerRemovedVersions(t *testing.T, broker MapBroker, ch string) {
	ctx := context.Background()
	publish := func(key string, version uint64, epoch string) SuppressReason {
		res, err := broker.Publish(ctx, ch, key, MapPublishOptions{Data: []byte(`1`), Version: version, VersionEpoch: epoch})
		require.NoError(t, err)
		return res.SuppressReason
	}
	remove := func(key string, version uint64, epoch string) SuppressReason {
		res, err := broker.Remove(ctx, ch, key, MapRemoveOptions{Version: version, VersionEpoch: epoch})
		require.NoError(t, err)
		return res.SuppressReason
	}
	const none, stale = SuppressReasonNone, SuppressReasonVersion

	require.Equal(t, none, publish("a", 5, ""))
	require.Equal(t, stale, remove("a", 4, ""), "a late removal")
	require.Equal(t, none, remove("a", 5, ""), "with the version of the entry")
	require.Equal(t, stale, publish("a", 4, ""))
	require.Equal(t, stale, publish("a", 5, ""))
	require.Equal(t, SuppressReasonKeyNotFound, remove("a", 7, ""), "the removal again, newer")
	require.Equal(t, stale, publish("a", 6, ""))
	require.Equal(t, none, publish("a", 8, ""))
	require.Equal(t, stale, publish("a", 8, ""))

	require.Equal(t, SuppressReasonKeyNotFound, remove("b", 2, ""), "the removal comes first")
	require.Equal(t, stale, publish("b", 1, ""))
	require.Equal(t, none, publish("b", 3, ""))

	require.Equal(t, none, publish("c", 5, "e1"))
	require.Equal(t, none, remove("c", 6, "e1"))
	require.Equal(t, stale, publish("c", 5, "e1"))
	require.Equal(t, none, publish("c", 1, "e2"), "another epoch")

	require.Equal(t, none, publish("d", 5, ""))
	require.Equal(t, none, remove("d", 0, ""), "without a version it is forgotten")
	require.Equal(t, none, publish("d", 1, ""))

	require.Equal(t, none, publish("e", 5, ""))
	require.Equal(t, none, remove("e", 6, ""))
	require.Equal(t, none, publish("e", 0, ""), "without a version it always applies")
	require.Equal(t, stale, publish("e", 6, ""))

	require.NoError(t, broker.Clear(ctx, ch, MapClearOptions{}))
	require.Equal(t, none, publish("a", 1, ""))
}

// Publications the filter drops must not replace a queued removal, nor take the
// queue's limit.
func TestMapConvergence_EphemeralFilteredDuringLoad(t *testing.T) {
	node, broker := newConvergenceNode(t, false)
	node.config.ClientQueueMaxSize = 20000
	open, closed := map[string]string{"status": "open"}, map[string]string{"status": "closed"}
	publish := func(key, data string, tags map[string]string) {
		_, err := broker.Publish(context.Background(), "test", key, MapPublishOptions{Data: []byte(`"` + data + `"`), Tags: tags})
		require.NoError(t, err)
	}
	for i := 0; i < 300; i++ {
		publish(fmt.Sprintf("k%03d", i), "x", open)
	}
	done := false
	c := newMapConvergenceClient(t, node, "test", &protocol.FilterNode{Key: "status", Cmp: "eq", Val: "open"}, func() {
		if done {
			return
		}
		done = true
		publish("k000", "x", closed)
		for i := 0; i < 100; i++ {
			publish("k000", strings.Repeat("y", 1000), closed)
			publish(fmt.Sprintf("other%d", i), strings.Repeat("y", 1000), closed)
		}
	})
	c.replica.pushes(c.sink, 100*time.Millisecond)
	require.Equal(t, 1, node.hub.NumSubscribers("test"))
	require.Equal(t, stateKeys(t, broker.MemoryMapBroker, "test", func(p *Publication) bool { return p.Tags["status"] == "open" }), c.replica.keys())
}

// A load the client abandoned leaves the hub without another request.
func TestMapConvergence_EphemeralLoadExpires(t *testing.T) {
	node, broker := newConvergenceNode(t, false)
	node.config.Map.GetMapChannelOptions = func(string) MapChannelOptions {
		return MapChannelOptions{Mode: MapModeEphemeral, KeyTTL: time.Minute, MinPageSize: 1, SubscribeCatchUpTimeout: 100 * time.Millisecond}
	}
	for i := 0; i < 10; i++ {
		_, err := broker.Publish(context.Background(), "test", fmt.Sprint(i), MapPublishOptions{Data: []byte(`1`)})
		require.NoError(t, err)
	}
	client := newTestConnectedClientV2(t, node, "user")
	req := &protocol.SubscribeRequest{Channel: "test", Type: int32(SubscriptionTypeMap), Phase: MapPhaseState, Limit: 5}
	res := subscribeMapClient(t, client, req)
	require.NotEmpty(t, res.Cursor)
	require.Equal(t, 1, node.hub.NumSubscribers("test"))
	require.Eventually(t, func() bool { return node.hub.NumSubscribers("test") == 0 }, 5*time.Second, 10*time.Millisecond)
	require.False(t, client.pubSubSync.Buffering())
	client.mu.RLock()
	require.Empty(t, client.mapSubscribing)
	client.mu.RUnlock()
	// Too late.
	next := &protocol.SubscribeRequest{Channel: "test", Type: int32(SubscriptionTypeMap), Phase: MapPhaseState, Limit: 5, Cursor: res.Cursor}
	require.Equal(t, DisconnectSlow, client.handleSubscribe(next, &protocol.Command{Id: 2}, time.Now(), testReplyWriterWrapper().rw))
}

// testMapBrokerRemovedVersionsLife: versions of removed keys end with a publication
// of the key and with the epoch of the channel. Options must have KeyTTL 1s, MetaTTL 2s.
func testMapBrokerRemovedVersionsLife(t *testing.T, broker MapBroker, ch string) {
	ctx := context.Background()
	publish := func(key string, version uint64) MapUpdateResult {
		res, err := broker.Publish(ctx, ch, key, MapPublishOptions{Data: []byte(`1`), Version: version})
		require.NoError(t, err)
		return res
	}
	remove := func(key string, version uint64) {
		_, err := broker.Remove(ctx, ch, key, MapRemoveOptions{Version: version})
		require.NoError(t, err)
	}
	publish("k", 5)
	remove("k", 6)
	require.False(t, publish("k", 7).Suppressed)
	require.Eventually(t, func() bool {
		publish("alive", 0)
		res, err := broker.ReadState(ctx, ch, MapReadStateOptions{Limit: -1})
		require.NoError(t, err)
		return len(res.Publications) == 1
	}, 10*time.Second, 100*time.Millisecond)
	require.False(t, publish("k", 1).Suppressed, "the entry of version 7 expired, the removal of version 6 is of no matter")

	for _, first := range []string{"a", "other"} {
		publish("a", 100)
		remove("a", 200)
		epoch := publish("a", 150)
		require.Equal(t, SuppressReasonVersion, epoch.SuppressReason)
		time.Sleep(4 * time.Second)
		if first == "other" {
			require.NotEqual(t, epoch.Position.Epoch, publish("other", 0).Position.Epoch)
		}
		res := publish("a", 1)
		require.False(t, res.Suppressed, "a new epoch, first publication %s", first)
		require.NotEqual(t, epoch.Position.Epoch, res.Position.Epoch)
	}
}

func shortMapOptions(string) MapChannelOptions {
	return MapChannelOptions{Mode: MapModeRecoverable, KeyTTL: time.Second, StreamTTL: time.Second, MetaTTL: 2 * time.Second}
}

func TestMemoryMapBroker_RemovedVersionsLife(t *testing.T) {
	node, broker := newTestNodeWithMapBroker(t)
	node.config.Map.GetMapChannelOptions = shortMapOptions
	testMapBrokerRemovedVersionsLife(t, broker, "versions")
}

// A publication which creates the channel and is suppressed must not leave a channel
// which never expires.
func TestMemoryMapBroker_SuppressedCreatesExpiringChannel(t *testing.T) {
	position := &StreamPosition{Offset: 1, Epoch: "other"}
	for _, initial := range []time.Duration{0, 5 * time.Minute} {
		for name, opts := range map[string]MapPublishOptions{
			"if exists": {Data: []byte(`1`), KeyMode: KeyModeIfExists},
			"position":  {Data: []byte(`1`), ExpectedPosition: position},
		} {
			t.Run(name+"/initial "+initial.String(), func(t *testing.T) {
				node, err := New(Config{Map: MapConfig{GetMapChannelOptions: func(string) MapChannelOptions {
					return MapChannelOptions{Mode: MapModeRecoverable, KeyTTL: time.Minute, MetaTTL: 20 * time.Minute, MetaTTLInitial: initial}
				}}})
				require.NoError(t, err)
				broker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
				require.NoError(t, err)
				res, err := broker.Publish(context.Background(), "ch", "k", opts)
				require.NoError(t, err)
				require.True(t, res.Suppressed)
				want := 20 * time.Minute
				if initial > 0 {
					want = initial
				}
				broker.mapHub.Lock()
				defer broker.mapHub.Unlock()
				if _, ok := broker.mapHub.channels["ch"]; !ok {
					return
				}
				require.InDelta(t, time.Now().Add(want).UnixMilli(), broker.mapHub.removes["ch"], 10_000)
			})
		}
	}
}

// The version of a removal is kept for removedVersionTTL within the epoch, so by
// default the epoch lives not less.
func TestMapDefaultMetaTTLKeepsRemovedVersions(t *testing.T) {
	for _, tt := range []struct{ streamTTL, keyTTL, metaTTL, want time.Duration }{
		{0, time.Minute, 0, time.Hour},
		{0, 2 * time.Hour, 0, 2 * time.Hour},
		{10 * time.Minute, time.Minute, 0, 100 * time.Minute},
		{time.Minute, time.Minute, 5 * time.Minute, 5 * time.Minute},
	} {
		opts, err := ResolveAndValidateMapChannelOptions(func(string) MapChannelOptions {
			return MapChannelOptions{Mode: MapModeRecoverable, StreamTTL: tt.streamTTL, KeyTTL: tt.keyTTL, MetaTTL: tt.metaTTL}
		}, "ch")
		require.NoError(t, err)
		require.Equal(t, tt.want, opts.MetaTTL)
	}
}

// testMapBrokerRemovalProlongsMeta: with a meta TTL of 2 seconds.
func testMapBrokerRemovalProlongsMeta(t *testing.T, broker MapBroker, ch string) {
	ctx := context.Background()
	_, err := broker.Publish(ctx, ch, "other", MapPublishOptions{Data: []byte(`1`)})
	require.NoError(t, err)
	time.Sleep(1300 * time.Millisecond)
	res, err := broker.Remove(ctx, ch, "k", MapRemoveOptions{Version: 7})
	require.NoError(t, err)
	require.Equal(t, SuppressReasonKeyNotFound, res.SuppressReason)
	time.Sleep(1300 * time.Millisecond)
	res, err = broker.Publish(ctx, ch, "k", MapPublishOptions{Data: []byte(`1`), Version: 5})
	require.NoError(t, err)
	require.Equal(t, SuppressReasonVersion, res.SuppressReason)
}

func TestMemoryMapBroker_RemovalProlongsMeta(t *testing.T) {
	node, broker := newTestNodeWithMapBroker(t)
	node.config.Map.GetMapChannelOptions = shortMapOptions
	testMapBrokerRemovalProlongsMeta(t, broker, "prolong")
}

// newMapBrokerFunc returns a broker with the options, which gives h the publications.
type newMapBrokerFunc func(t *testing.T, options func(string) MapChannelOptions, h BrokerEventHandler) MapBroker

func newMemoryMapBrokerWithHandler(t *testing.T, options func(string) MapChannelOptions, h BrokerEventHandler) MapBroker {
	node, err := New(Config{Map: MapConfig{GetMapChannelOptions: options}})
	require.NoError(t, err)
	broker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	require.NoError(t, broker.RegisterEventHandler(h))
	t.Cleanup(func() { _ = broker.Close(context.Background()) })
	return broker
}

// randomChannel generates a unique channel name for testing to avoid cross-test pollution.
func randomChannel(prefix string) string {
	return fmt.Sprintf("%s_%d_%d", prefix, time.Now().UnixNano(), rand.Intn(100000))
}

func fixedMapOptions(opts MapChannelOptions) func(string) MapChannelOptions {
	return func(string) MapChannelOptions { return opts }
}

// The key modes work in every mode of a map.
func testMapBrokerKeyModes(t *testing.T, newBroker newMapBrokerFunc) {
	ctx := context.Background()
	for _, opts := range []MapChannelOptions{
		{Mode: MapModeEphemeral, KeyTTL: 2 * time.Second},
		{Mode: MapModeRecoverable, KeyTTL: 2 * time.Second},
		{Mode: MapModePersistent},
	} {
		t.Run(fmt.Sprintf("mode_%d", opts.Mode), func(t *testing.T) {
			ch := randomChannel("key_modes")
			var published atomic.Int32
			broker := newBroker(t, fixedMapOptions(opts), &testBrokerEventHandler{
				HandlePublicationFunc: func(_ string, pub *Publication, _ StreamPosition, _ bool, _ *Publication) error {
					if !pub.Removed {
						published.Add(1)
					}
					return nil
				},
			})
			if s, ok := broker.(interface{ Subscribe(...string) error }); ok {
				require.NoError(t, s.Subscribe(ch))
			}
			publish := func(data string, mode KeyMode, refresh bool) MapUpdateResult {
				res, err := broker.Publish(ctx, ch, "slot", MapPublishOptions{Data: []byte(data), KeyMode: mode, RefreshTTLOnSuppress: refresh})
				require.NoError(t, err)
				return res
			}
			value := func() string {
				res, err := broker.ReadState(ctx, ch, MapReadStateOptions{Limit: -1})
				require.NoError(t, err)
				if len(res.Publications) == 0 {
					return ""
				}
				return string(res.Publications[0].Data)
			}
			require.Equal(t, SuppressReasonKeyNotFound, publish("nobody", KeyModeIfExists, false).SuppressReason)
			require.Empty(t, value())
			require.False(t, publish("alice", KeyModeIfNew, false).Suppressed)
			require.Equal(t, SuppressReasonKeyExists, publish("bob", KeyModeIfNew, false).SuppressReason)
			require.Equal(t, "alice", value())
			// Kept alive for longer than the TTL of the key.
			for range 4 {
				time.Sleep(time.Second)
				require.Equal(t, SuppressReasonKeyExists, publish("bob", KeyModeIfNew, true).SuppressReason)
			}
			require.Equal(t, "alice", value())
			require.False(t, publish("carol", KeyModeIfExists, false).Suppressed)
			require.Equal(t, "carol", value())
			require.Eventually(t, func() bool { return published.Load() == 2 }, 5*time.Second, 10*time.Millisecond)
		})
	}
}

func TestMemoryMapBroker_KeyModes(t *testing.T) {
	testMapBrokerKeyModes(t, newMemoryMapBrokerWithHandler)
}

// The removal of the last key is published when the meta TTL is the TTL of the key.
func testMapBrokerLastKeyExpires(t *testing.T, newBroker newMapBrokerFunc) {
	ch := randomChannel("last_key")
	removed := make(chan string, 10)
	broker := newBroker(t, fixedMapOptions(MapChannelOptions{
		Mode: MapModeRecoverable, KeyTTL: 2 * time.Second, StreamTTL: 2 * time.Second, MetaTTL: 2 * time.Second,
	}), &testBrokerEventHandler{
		HandlePublicationFunc: func(_ string, pub *Publication, _ StreamPosition, _ bool, _ *Publication) error {
			if pub.Removed {
				removed <- pub.Key
			}
			return nil
		},
	})
	if s, ok := broker.(interface{ Subscribe(...string) error }); ok {
		require.NoError(t, s.Subscribe(ch))
	}
	_, err := broker.Publish(context.Background(), ch, "k", MapPublishOptions{Data: []byte(`1`)})
	require.NoError(t, err)
	// Position checks of subscribers keep the epoch.
	deadline := time.After(8 * time.Second)
	for {
		select {
		case key := <-removed:
			require.Equal(t, "k", key)
			return
		case <-time.After(300 * time.Millisecond):
			_, err = broker.ReadStream(context.Background(), ch, MapReadStreamOptions{})
			require.NoError(t, err)
		case <-deadline:
			require.Fail(t, "no removal")
		}
	}
}

func TestMemoryMapBroker_LastKeyExpires(t *testing.T) {
	testMapBrokerLastKeyExpires(t, newMemoryMapBrokerWithHandler)
}

// The same without position checks, which prolong the meta. The channels go after
// their last key.
func TestMemoryMapBroker_LastKeyExpiresWithoutReads(t *testing.T) {
	const numChannels = 12
	var removed atomic.Int32
	broker := newMemoryMapBrokerWithHandler(t, fixedMapOptions(MapChannelOptions{
		Mode: MapModeRecoverable, KeyTTL: 2 * time.Second, StreamTTL: 2 * time.Second, MetaTTL: 2 * time.Second,
	}), &testBrokerEventHandler{
		HandlePublicationFunc: func(_ string, pub *Publication, _ StreamPosition, _ bool, _ *Publication) error {
			if pub.Removed {
				removed.Add(1)
			}
			return nil
		},
	}).(*MemoryMapBroker)
	for i := range numChannels {
		_, err := broker.Publish(context.Background(), "ch"+strconv.Itoa(i), "k", MapPublishOptions{Data: []byte(`1`)})
		require.NoError(t, err)
		time.Sleep(70 * time.Millisecond) // Different moments between the checks, once a second.
	}
	require.Eventually(t, func() bool {
		broker.mapHub.RLock()
		defer broker.mapHub.RUnlock()
		return len(broker.mapHub.channels) == 0 && len(broker.mapHub.removes) == 0
	}, 15*time.Second, 20*time.Millisecond)
	require.Eventually(t, func() bool { return removed.Load() == numChannels }, time.Second, 10*time.Millisecond,
		"every removal is published")
}

// A map which becomes persistent keeps what is published to it from then on.
// Before that it has a state, or was only read.
func testMapBrokerBecomesPersistent(t *testing.T, newBroker newMapBrokerFunc, state bool) {
	ctx := context.Background()
	ch := randomChannel("becomes_persistent")
	var persistent atomic.Bool
	broker := newBroker(t, func(string) MapChannelOptions {
		if persistent.Load() {
			return MapChannelOptions{Mode: MapModePersistent}
		}
		return MapChannelOptions{Mode: MapModeRecoverable, KeyTTL: 2 * time.Second, StreamTTL: 2 * time.Second, MetaTTL: 3 * time.Second}
	}, &testBrokerEventHandler{})
	publish := func(key string) StreamPosition {
		res, err := broker.Publish(ctx, ch, key, MapPublishOptions{Data: []byte(`1`)})
		require.NoError(t, err)
		return res.Position
	}
	if state {
		publish("again")
	} else {
		_, err := broker.ReadState(ctx, ch, MapReadStateOptions{Limit: -1})
		require.NoError(t, err)
	}
	persistent.Store(true)
	publish("new")
	epoch := publish("again").Epoch
	time.Sleep(6 * time.Second)
	res, err := broker.ReadState(ctx, ch, MapReadStateOptions{Limit: -1})
	require.NoError(t, err)
	require.Len(t, res.Publications, 2)
	require.Equal(t, epoch, res.Position.Epoch)
}

func TestMemoryMapBroker_BecomesPersistent(t *testing.T) {
	testMapBrokerBecomesPersistent(t, newMemoryMapBrokerWithHandler, true)
	testMapBrokerBecomesPersistent(t, newMemoryMapBrokerWithHandler, false)
}

// The first change after the switch to persistent is a removal: the meta TTL set
// before it is dropped too.
func TestMemoryMapBroker_BecomesPersistentByRemoval(t *testing.T) {
	ctx := context.Background()
	opts := MapChannelOptions{Mode: MapModeRecoverable, KeyTTL: time.Minute}
	broker := newMemoryMapBrokerWithHandler(t, func(string) MapChannelOptions { return opts }, &testBrokerEventHandler{}).(*MemoryMapBroker)
	_, err := broker.Publish(ctx, "ch", "k", MapPublishOptions{Data: []byte(`1`)})
	require.NoError(t, err)
	_, ok := mapRemoveIn(broker, "ch")
	require.True(t, ok)
	opts = MapChannelOptions{Mode: MapModePersistent}
	res, err := broker.Remove(ctx, "ch", "k", MapRemoveOptions{})
	require.NoError(t, err)
	require.False(t, res.Suppressed)
	_, ok = mapRemoveIn(broker, "ch")
	require.False(t, ok)
}

// An ephemeral channel has no meta TTL, it goes with its last key.
func TestMemoryMapBroker_EphemeralChannelsFreed(t *testing.T) {
	ctx := context.Background()
	mode := MapModeEphemeral
	broker := newMemoryMapBrokerWithHandler(t, func(string) MapChannelOptions {
		return MapChannelOptions{Mode: mode, KeyTTL: time.Second}
	}, &testBrokerEventHandler{}).(*MemoryMapBroker)
	channels := func() int {
		broker.mapHub.RLock()
		defer broker.mapHub.RUnlock()
		return len(broker.mapHub.channels)
	}
	publish := func(ch string, opts MapPublishOptions) {
		opts.Data = []byte(`1`)
		_, err := broker.Publish(ctx, ch, "k", opts)
		require.NoError(t, err)
	}
	_, err := broker.ReadState(ctx, "read", MapReadStateOptions{Limit: -1})
	require.NoError(t, err)
	_, err = broker.ReadStream(ctx, "read", MapReadStreamOptions{})
	require.NoError(t, err)
	publish("suppressed", MapPublishOptions{KeyMode: KeyModeIfExists})
	require.Zero(t, channels())
	publish("removed", MapPublishOptions{})
	publish("expired", MapPublishOptions{})
	require.Equal(t, 2, channels())
	_, err = broker.Remove(ctx, "removed", "k", MapRemoveOptions{})
	require.NoError(t, err)
	require.Equal(t, 1, channels())
	require.Eventually(t, func() bool { return channels() == 0 }, 5*time.Second, 10*time.Millisecond)

	// With a stream from now on.
	publish("switched", MapPublishOptions{})
	mode = MapModeRecoverable
	publish("switched", MapPublishOptions{})
	res, err := broker.ReadStream(ctx, "switched", MapReadStreamOptions{Filter: StreamFilter{Limit: -1}})
	require.NoError(t, err)
	require.Len(t, res.Publications, 1)
	require.NotEmpty(t, res.Position.Epoch)
}

// A removal with a version before the first publication makes a channel which is
// not left forever.
func TestMemoryMapBroker_RemovalMetaTTLInitial(t *testing.T) {
	broker := newMemoryMapBrokerWithHandler(t, fixedMapOptions(MapChannelOptions{
		Mode: MapModePersistent, MetaTTLInitial: time.Minute,
	}), &testBrokerEventHandler{}).(*MemoryMapBroker)
	_, err := broker.Remove(context.Background(), "ch", "k", MapRemoveOptions{Version: 1})
	require.NoError(t, err)
	broker.mapHub.RLock()
	defer broker.mapHub.RUnlock()
	require.Contains(t, broker.mapHub.channels, "ch")
	require.Contains(t, broker.mapHub.removes, "ch")
}

// The first subscribe after an ephemeral map gets a stream: its state comes with the
// epoch of the stream.
func TestMemoryMapBroker_EphemeralBecomesRecoverable(t *testing.T) {
	for _, mode := range []MapMode{MapModeRecoverable, MapModePersistent} {
		var changed atomic.Bool
		opts := MapChannelOptions{Mode: mode}
		if mode == MapModeRecoverable {
			opts.KeyTTL = time.Minute
		}
		node, err := New(Config{Map: MapConfig{GetMapChannelOptions: func(string) MapChannelOptions {
			if changed.Load() {
				return opts
			}
			return MapChannelOptions{Mode: MapModeEphemeral, KeyTTL: time.Minute}
		}}})
		require.NoError(t, err)
		require.NoError(t, node.Run())
		defer func() { _ = node.Shutdown(context.Background()) }()
		node.OnConnect(func(client *Client) {
			client.OnSubscribe(func(_ SubscribeEvent, cb SubscribeCallback) {
				cb(SubscribeReply{Options: SubscribeOptions{Type: SubscriptionTypeMap}}, nil)
			})
		})
		_, err = node.MapPublish(context.Background(), "ch", "k", MapPublishOptions{Data: []byte(`1`)})
		require.NoError(t, err)
		changed.Store(true)

		result := subscribeMapClient(t, newTestConnectedClientV2(t, node, "user"), &protocol.SubscribeRequest{
			Channel: "ch", Type: int32(SubscriptionTypeMap), Phase: MapPhaseState, Limit: 100,
		})
		require.Equal(t, MapPhaseLive, result.Phase)
		require.Len(t, result.State, 1)
		stream, err := node.mapBroker.ReadStream(context.Background(), "ch", MapReadStreamOptions{})
		require.NoError(t, err)
		require.Equal(t, stream.Position.Epoch, result.Epoch)
	}
}

// The load expires after its next request found it, and before that request takes
// the pagination lock: the client gets DisconnectSlow as for any other catch-up
// timeout, not ErrorPermissionDenied, which clients treat as permanent.
func TestMapConvergence_EphemeralLoadExpiresDuringRequest(t *testing.T) {
	for _, phase := range []int32{MapPhaseState, MapPhaseLive} {
		t.Run(fmt.Sprintf("phase_%d", phase), func(t *testing.T) {
			node, broker := newConvergenceNode(t, false)
			var expire atomic.Pointer[func()]
			node.config.Map.GetMapChannelOptions = func(string) MapChannelOptions {
				// A continuation resolves the options between the two.
				if f := expire.Swap(nil); f != nil {
					(*f)()
				}
				return MapChannelOptions{Mode: MapModeEphemeral, KeyTTL: time.Minute, MinPageSize: 1, SubscribeCatchUpTimeout: time.Hour}
			}
			for i := 0; i < 10; i++ {
				_, err := broker.Publish(context.Background(), "test", fmt.Sprint(i), MapPublishOptions{Data: []byte(`1`)})
				require.NoError(t, err)
			}
			client := newTestConnectedClientV2(t, node, "user")
			res := subscribeMapClient(t, client, &protocol.SubscribeRequest{
				Channel: "test", Type: int32(SubscriptionTypeMap), Phase: MapPhaseState, Limit: 5,
			})
			require.NotEmpty(t, res.Cursor)
			client.mu.RLock()
			state := client.mapSubscribing["test"]
			client.mu.RUnlock()
			require.NotNil(t, state)

			f := func() { client.expireStreamlessMap("test", state) }
			expire.Store(&f)
			next := &protocol.SubscribeRequest{Channel: "test", Type: int32(SubscriptionTypeMap), Phase: phase, Limit: 5}
			if phase == MapPhaseState {
				next.Cursor = res.Cursor
			}
			rwWrapper := testReplyWriterWrapper()
			err := client.handleMapSubscribe(next, SubscribeReply{Options: state.options}, nil, &protocol.Command{Id: 2}, time.Now(), rwWrapper.rw)
			require.Nil(t, expire.Load())
			require.Equal(t, DisconnectSlow, err)
			require.Empty(t, rwWrapper.replies)
			require.Equal(t, 0, node.hub.NumSubscribers("test"))
			require.False(t, client.pubSubSync.Buffering())
		})
	}
}
