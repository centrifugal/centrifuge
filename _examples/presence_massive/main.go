// Massive presence demo: 100k members in one channel with Redis presence,
// read page by page from the backend.
//
// A channel's presence is usually read by the application backend (in
// Centrifugo: the server API presence method), not by clients. For a big
// channel one reply with everything is too large, so the backend reads it in
// pages: Node.Presence with a Limit, continued with the returned
// Cursor until it is empty. This example exposes that as
// GET /api/presence?cursor=...&limit=...&order=... and shows it in a browser:
//
//   - a member directory browsed page by page, unordered or ordered by join
//     time (ordered presence, on for the channel here);
//   - a full scan through all pages (pages, duplicates, time);
//   - live presence stats, and joins and leaves over a subscription.
//
// The members are synthetic: a farm adds, refreshes and removes them in the
// Redis presence manager directly, as other nodes' clients would be.
//
// After a restart, the previous run's members stay in Redis until the
// presence TTL (60 seconds) runs out, and then leave: that is how the clients
// of a crashed node look. Until then the channel has more than 100,000
// members.
//
// Run Redis on localhost:6379 (or pass --redis), then:
//
//	go run .
//
// and open http://localhost:3011.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/centrifugal/centrifuge"
)

const (
	channel  = "lobby"
	poolSize = 102400 // client IDs c_0 ... c_102399
	members  = 100000
	churn    = 10 // leaves (and as many joins) per second
	maxLimit = 10000
)

var (
	port      = flag.String("port", "3011", "HTTP server port")
	redisAddr = flag.String("redis", "localhost:6379", "Redis address")
)

func handleLog(e centrifuge.LogEntry) {
	log.Printf("[centrifuge] %s: %v", e.Message, e.Fields)
}

func main() {
	flag.Parse()

	node, err := centrifuge.New(centrifuge.Config{
		LogLevel:   centrifuge.LogLevelInfo,
		LogHandler: handleLog,
	})
	if err != nil {
		log.Fatal(err)
	}

	shard, err := centrifuge.NewRedisShard(node, centrifuge.RedisShardConfig{Address: *redisAddr})
	if err != nil {
		log.Fatal(err)
	}
	presenceManager, err := centrifuge.NewRedisPresenceManager(node, centrifuge.RedisPresenceManagerConfig{
		Prefix: "presence_massive",
		Shards: []*centrifuge.RedisShard{shard},
		// Keeps a per-user count, so presence stats give the number of
		// unique users without reading the whole presence.
		EnableUserMapping: func(string) bool { return true },
		// Keeps each member's join time, so presence can be read ordered by
		// it (oldest or newest first) in exact pages. Costs one more sorted
		// set per channel.
		OrderedPresence: func(ch string) bool { return ch == channel },
	})
	if err != nil {
		log.Fatal(err)
	}
	node.SetPresenceManager(presenceManager)

	node.OnConnecting(func(ctx context.Context, e centrifuge.ConnectEvent) (centrifuge.ConnectReply, error) {
		return centrifuge.ConnectReply{
			Credentials: &centrifuge.Credentials{UserID: "viewer"},
		}, nil
	})

	node.OnConnect(func(client *centrifuge.Client) {
		client.OnSubscribe(func(e centrifuge.SubscribeEvent, cb centrifuge.SubscribeCallback) {
			if e.Channel != channel {
				cb(centrifuge.SubscribeReply{}, centrifuge.ErrorPermissionDenied)
				return
			}
			// The viewer receives joins and leaves; it is not a member
			// itself (no EmitPresence, no EmitJoinLeave).
			cb(centrifuge.SubscribeReply{Options: centrifuge.SubscribeOptions{PushJoinLeave: true}}, nil)
		})
	})

	if err := node.Run(); err != nil {
		log.Fatal(err)
	}

	farmCtx, cancelFarm := context.WithCancel(context.Background())
	defer cancelFarm()
	go runPresenceFarm(farmCtx, presenceManager, presenceFarmConfig{
		Channel:      channel,
		PoolSize:     poolSize,
		InitialCount: members,
		ChurnPerSec:  churn,
		// Below the presence TTL (60 seconds by default), as a real
		// connection's periodic presence update (ClientPresenceUpdateInterval).
		RefreshInterval: 25 * time.Second,
	})

	http.Handle("/", http.FileServer(http.Dir("./static")))
	http.Handle("/connection/websocket", centrifuge.NewWebsocketHandler(node, centrifuge.WebsocketConfig{}))
	http.HandleFunc("/api/presence", presenceHandler(node))
	http.HandleFunc("/api/presence_stats", presenceStatsHandler(node))

	server := &http.Server{Addr: ":" + *port}
	go func() {
		log.Printf("Massive presence demo: http://localhost:%s/", *port)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cancelFarm()
	_ = server.Shutdown(ctx)
	_ = node.Shutdown(ctx)
}

type presenceEntry struct {
	Client   string          `json:"client"`
	User     string          `json:"user"`
	ConnInfo json.RawMessage `json:"conn_info,omitempty"`
	// JoinedAt is the join time (Unix ms) in ordered reads.
	JoinedAt int64 `json:"joined_at,omitempty"`
}

type presencePage struct {
	Entries    []presenceEntry `json:"entries"`
	NextCursor string          `json:"next_cursor"`
	// ReadMs is the time the page took to read, for the demo.
	ReadMs float64 `json:"read_ms"`
}

// presenceHandler returns one page of the channel's presence. Pass an empty
// cursor to start and the returned next_cursor to continue; an empty
// next_cursor means the read is complete. A cursor belongs to the order it
// was read in.
//
// Unordered (no order): as with Redis SCAN, limit is a hint for the page
// size, and a client present during the whole read is returned at least once
// (possibly twice: deduplicate by client ID).
//
// order=joined (oldest first) or order=recent (newest first): ordered by
// join time, pages of exactly limit entries (the last one may be shorter),
// each client present during the whole read returned once.
func presenceHandler(node *centrifuge.Node) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if limit <= 0 || limit > maxLimit {
			limit = 100
		}
		opts := centrifuge.PresenceOptions{
			Cursor: r.URL.Query().Get("cursor"),
			Limit:  limit,
		}
		switch r.URL.Query().Get("order") {
		case "":
		case "joined":
			opts.Ordered = true
		case "recent":
			opts.Ordered, opts.Reverse = true, true
		default:
			http.Error(w, "bad order", http.StatusBadRequest)
			return
		}
		start := time.Now()
		result, err := node.Presence(channel, opts)
		if err != nil {
			if errors.Is(err, centrifuge.ErrorBadRequest) {
				http.Error(w, "bad cursor", http.StatusBadRequest)
				return
			}
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		page := presencePage{
			Entries:    make([]presenceEntry, 0, len(result.Presence)+len(result.Entries)),
			NextCursor: result.Cursor,
			ReadMs:     float64(time.Since(start).Microseconds()) / 1000,
		}
		for _, info := range result.Presence {
			page.Entries = append(page.Entries, presenceEntry{Client: info.ClientID, User: info.UserID, ConnInfo: info.ConnInfo})
		}
		for _, e := range result.Entries {
			page.Entries = append(page.Entries, presenceEntry{Client: e.Info.ClientID, User: e.Info.UserID, ConnInfo: e.Info.ConnInfo, JoinedAt: e.JoinedAt})
		}
		writeJSON(w, page)
	}
}

// presenceStatsHandler returns the channel's presence counts: cheap at any
// size, nothing is read entry by entry.
func presenceStatsHandler(node *centrifuge.Node) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		stats, err := node.PresenceStats(channel)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeJSON(w, map[string]int{"num_clients": stats.NumClients, "num_users": stats.NumUsers})
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
