//go:build integration

package centrifuge

import (
	"context"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/rueidis"
	"github.com/stretchr/testify/require"
)

func TestNewRedisShard(t *testing.T) {
	testCases := []struct {
		name            string
		config          RedisShardConfig
		expectedCluster bool
	}{
		{
			name: "redis standalone",
			config: RedisShardConfig{
				Address: "redis://127.0.0.1:6379",
			},
		},
		{
			name: "redis cluster",
			config: RedisShardConfig{
				Address: "redis://127.0.0.1:7001",
			},
			expectedCluster: true,
		},
		{
			name: "valkey standalone",
			config: RedisShardConfig{
				Address: "redis://127.0.0.1:16379",
			},
		},
		{
			name: "valkey cluster",
			config: RedisShardConfig{
				Address: "redis://127.0.0.1:17000",
			},
			expectedCluster: true,
		},
		{
			name: "dragonfly standalone",
			config: RedisShardConfig{
				Address: "redis://127.0.0.1:36379",
			},
		},
		{
			name: "dragonfly cluster emulated",
			config: RedisShardConfig{
				Address: "redis://127.0.0.1:37000",
			},
			expectedCluster: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			s, err := NewRedisShard(&Node{}, tc.config)
			require.NoError(t, err)
			require.Equal(t, tc.expectedCluster, s.isCluster)
		})
	}
}

// testTCPProxy forwards TCP connections to a real Redis, so a test can build
// a working shard and then take Redis "down" from the client's perspective by
// stopping the proxy: established connections break and new dials to the
// proxy port are refused — the same errors a crashed Redis produces.
type testTCPProxy struct {
	ln       net.Listener
	upstream string
	mu       sync.Mutex
	conns    []net.Conn
}

func startTestTCPProxy(tb testing.TB, upstream string) *testTCPProxy {
	tb.Helper()
	return startTestTCPProxyAt(tb, "127.0.0.1:0", upstream)
}

func startTestTCPProxyAt(tb testing.TB, addr string, upstream string) *testTCPProxy {
	tb.Helper()
	ln, err := net.Listen("tcp", addr)
	require.NoError(tb, err)
	p := &testTCPProxy{ln: ln, upstream: upstream}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			up, err := net.Dial("tcp", upstream)
			if err != nil {
				_ = c.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, c, up)
			p.mu.Unlock()
			go func() { _, _ = io.Copy(up, c); _ = up.Close(); _ = c.Close() }()
			go func() { _, _ = io.Copy(c, up); _ = c.Close(); _ = up.Close() }()
		}
	}()
	return p
}

func (p *testTCPProxy) addr() string { return p.ln.Addr().String() }

// stop kills the proxy: no new connections, all existing ones broken.
func (p *testTCPProxy) stop() {
	_ = p.ln.Close()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = nil
}

// RefreshAfter returned from AuthCredentialsFn must re-authenticate established
// connections (send AUTH with fresh credentials) without reconnecting. Relies on the
// default user being nopass, so AUTH succeeds with any password.
func TestRedisShardAuthCredentialsRefreshAfter(t *testing.T) {
	var numCalls atomic.Int64
	shard, err := NewRedisShard(nil, RedisShardConfig{
		Address: "127.0.0.1:6379",
		AuthCredentialsFn: func(_ RedisAuthCredentialsContext) (RedisAuthCredentials, error) {
			n := numCalls.Add(1)
			return RedisAuthCredentials{
				Username:     "default",
				Password:     "token-" + strconv.FormatInt(n, 10),
				RefreshAfter: time.Now().Add(50 * time.Millisecond),
			}, nil
		},
	})
	require.NoError(t, err)
	defer shard.Close()

	clientID := func() int64 {
		id, err := shard.client.Do(context.Background(), shard.client.B().ClientId().Build()).AsInt64()
		require.NoError(t, err)
		return id
	}
	idBefore := clientID()
	initialCalls := numCalls.Load()
	require.Positive(t, initialCalls)
	require.Eventually(t, func() bool {
		return numCalls.Load() >= initialCalls+2
	}, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, idBefore, clientID())
}

// TestRedisShardReadFailsFastDuringOutage pins that Redis commands issued
// without a context deadline fail within the IOTimeout envelope when Redis is
// unreachable — for read-only commands too.
//
// Centrifuge never passes per-request deadlines; every call is expected to
// fail within roughly IOTimeout when Redis is down. Writes and Lua scripts
// always behaved that way. Read-only commands did not: rueidis retries them
// on network errors until the context is done, and with context.Background()
// that means never — a presence-style read issued during an outage hung
// (retrying roughly once per second) until Redis came back. DisableRetry
// makes reads fail like writes. This test fails without it: the GET below
// keeps retrying against the dead address and does not return.
func TestRedisShardReadFailsFastDuringOutage(t *testing.T) {
	proxy := startTestTCPProxy(t, "127.0.0.1:6379")
	addCleanup(t, proxy.stop)

	node := testNode(t)
	addCleanup(t, func() { _ = node.Shutdown(context.Background()) })
	s, err := NewRedisShard(node, RedisShardConfig{
		Address:        proxy.addr(),
		IOTimeout:      time.Second,
		ConnectTimeout: time.Second,
	})
	require.NoError(t, err)
	addCleanup(t, s.Close)

	// Sanity: reads work through the proxy (rueidis.Nil for a missing key
	// is a server reply, i.e. success at the transport level).
	resp := s.client.Do(context.Background(), s.client.B().Get().Key("centrifuge-retry-test").Build())
	if err := resp.Error(); err != nil {
		require.True(t, rueidis.IsRedisNil(err), "unexpected error before outage: %v", err)
	}

	// Redis goes away.
	proxy.stop()

	// A read-only command with no context deadline must return an error
	// within the IOTimeout envelope instead of retrying forever.
	done := make(chan error, 1)
	go func() {
		done <- s.client.Do(context.Background(), s.client.B().Get().Key("centrifuge-retry-test").Build()).Error()
	}()
	select {
	case err := <-done:
		require.Error(t, err, "read against dead Redis must fail, not succeed")
		require.False(t, rueidis.IsRedisNil(err), "expected a network error, got a server reply")
	case <-time.After(5 * time.Second):
		t.Fatal("read-only command did not return within 5s during Redis outage — client-level retries are hiding the failure")
	}
}

// TestNewRedisShardStartupWaitTimeoutWaitsForRedis: Redis which becomes
// reachable during StartupWaitTimeout is connected to.
func TestNewRedisShardStartupWaitTimeoutWaitsForRedis(t *testing.T) {
	addr := unusedTCPAddr(t)
	type result struct {
		shard *RedisShard
		err   error
	}
	done := make(chan result, 1)
	go func() {
		shard, err := NewRedisShard(nil, RedisShardConfig{
			Address:            addr,
			StartupWaitTimeout: 30 * time.Second,
		})
		done <- result{shard: shard, err: err}
	}()

	select {
	case res := <-done:
		t.Fatalf("NewRedisShard returned while Redis is unreachable: %v", res.err)
	case <-time.After(300 * time.Millisecond):
	}
	proxy := startTestTCPProxyAt(t, addr, "127.0.0.1:6379")
	addCleanup(t, proxy.stop)

	res := <-done
	require.NoError(t, res.err)
	addCleanup(t, res.shard.Close)
	require.NoError(t, res.shard.client.Do(context.Background(), res.shard.client.B().Ping().Build()).Error())
}

// TestNewRedisShardStartupWaitTimeoutDoesNotWaitOnRedisError: a database
// Redis does not have is a configuration error, returned without waiting for
// the timeout.
func TestNewRedisShardStartupWaitTimeoutDoesNotWaitOnRedisError(t *testing.T) {
	started := time.Now()
	_, err := NewRedisShard(nil, RedisShardConfig{
		Address:            "127.0.0.1:6379",
		DB:                 1 << 20,
		StartupWaitTimeout: 30 * time.Second,
	})
	require.Error(t, err)
	require.Less(t, time.Since(started), 5*time.Second)
}

// TestRedisShardCloseClosesReplicaClient: Close closes the replica client
// along with the main one.
func TestRedisShardCloseClosesReplicaClient(t *testing.T) {
	shard, err := NewRedisShard(nil, RedisShardConfig{
		SentinelAddresses:    []string{"127.0.0.1:26379"},
		SentinelMasterName:   "mymaster",
		ReplicaClientEnabled: true,
		// Sentinel learns about replicas from the master some time after it
		// starts: wait for them instead of failing right away.
		StartupWaitTimeout: 10 * time.Second,
	})
	require.NoError(t, err)
	addCleanup(t, shard.Close)
	require.NotNil(t, shard.replicaClient)
	ping := func(client rueidis.Client) error {
		return client.Do(context.Background(), client.B().Ping().Build()).Error()
	}
	require.NoError(t, ping(shard.replicaClient))

	shard.Close()

	require.ErrorIs(t, ping(shard.client), rueidis.ErrClosing)
	require.ErrorIs(t, ping(shard.replicaClient), rueidis.ErrClosing)
}

// TestNewRedisShardClosesClientOnError: NewRedisShard which fails after it
// connected leaves no connection behind.
func TestNewRedisShardClosesClientOnError(t *testing.T) {
	clientName := "centrifuge-test-closes-client-on-error"
	_, err := NewRedisShard(nil, RedisShardConfig{
		Address:    "redis://127.0.0.1:6379?replica_client_enabled=true",
		ClientName: clientName,
	})
	require.ErrorContains(t, err, "replica client may be enabled only in cluster and sentinel mode")

	shard, err := NewRedisShard(nil, RedisShardConfig{Address: "127.0.0.1:6379"})
	require.NoError(t, err)
	addCleanup(t, shard.Close)
	require.Eventually(t, func() bool {
		clients, err := shard.client.Do(context.Background(), shard.client.B().ClientList().Build()).ToString()
		require.NoError(t, err)
		return !strings.Contains(clients, "name="+clientName)
	}, 5*time.Second, 10*time.Millisecond)
}
