package centrifuge

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// pingBlockingWriter blocks the first write of a WebSocket ping frame.
type pingBlockingWriter struct {
	http.ResponseWriter
	once    sync.Once
	started chan struct{}
	release chan struct{}
}

func (w *pingBlockingWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *pingBlockingWriter) Write(p []byte) (int, error) {
	const finalPingFrame = 0x89
	if len(p) > 0 && p[0] == finalPingFrame {
		w.once.Do(func() {
			close(w.started)
			<-w.release
		})
	}
	return w.ResponseWriter.Write(p)
}

// Go's HTTP/2 server recycles the response writer once the handler returned, and
// using it after that panics. A frame ping runs in a goroutine of its own, so
// the handler must not return while one is in progress.
func TestWebsocketHandler_HTTP2WaitsForFramePing(t *testing.T) {
	node := defaultTestNode()
	defer func() { _ = node.Shutdown(context.Background()) }()

	handler := NewWebsocketHandler(node, WebsocketConfig{
		PingPongConfig: PingPongConfig{PingInterval: 10 * time.Millisecond, PongTimeout: 10 * time.Second},
	})

	started, release, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(returned)
		// Go accepts Extended CONNECT requests only with GODEBUG=http2xconnect=1
		// set at process start, and its client can't send them. For the handler
		// this request is the same: the stream is open in both directions.
		r.Method = http.MethodConnect
		r.Header.Set(":protocol", "websocket")
		r.Header.Set("Sec-WebSocket-Version", "13")
		handler.ServeHTTP(&pingBlockingWriter{ResponseWriter: w, started: started, release: release}, r)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	releaseOnce := sync.OnceFunc(func() { close(release) })
	defer releaseOnce()

	body, bodyWriter := io.Pipe()
	defer func() { _ = bodyWriter.Close() }()
	req, err := http.NewRequest(http.MethodPost, server.URL+"/?cf_ws_frame_ping_pong=true", body)
	require.NoError(t, err)
	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, 2, resp.ProtoMajor)
	require.Equal(t, http.StatusOK, resp.StatusCode)

	waitWithTimeout(t, started)
	require.NoError(t, bodyWriter.Close()) // Ends the connection.
	require.Never(t, func() bool {
		select {
		case <-returned:
			return true
		default:
			return false
		}
	}, 100*time.Millisecond, 5*time.Millisecond, "handler returned while a ping was in progress")

	releaseOnce()
	waitWithTimeout(t, returned)
}
