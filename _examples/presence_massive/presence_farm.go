package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/centrifugal/centrifuge"
)

// presenceFarmConfig describes a synthetic presence load. Members are added,
// refreshed and removed in the presence manager directly, as clients on other
// nodes would be, so one process can hold a channel of 100k members.
//
// After the initial fill, churn removes a random member and adds a random
// non-member from a fixed pool every tick: the population stays at
// InitialCount.
type presenceFarmConfig struct {
	Channel         string
	PoolSize        int // client IDs c_0 ... c_<PoolSize-1>
	InitialCount    int
	ChurnPerSec     int
	RefreshInterval time.Duration
}

const farmWorkers = 64

var (
	firstNames = []string{"Ada", "Alan", "Grace", "Linus", "Margaret", "Dennis", "Barbara", "Ken", "Radia", "Edsger", "Frances", "Donald", "Hedy", "Tim", "Katherine", "Guido", "Sophie", "John", "Anita", "Niklaus"}
	lastNames  = []string{"Lovelace", "Turing", "Hopper", "Torvalds", "Hamilton", "Ritchie", "Liskov", "Thompson", "Perlman", "Dijkstra", "Allen", "Knuth", "Lamarr", "Berners-Lee", "Johnson", "van Rossum", "Wilson", "McCarthy", "Borg", "Wirth"}
	countries  = []string{"US", "GB", "DE", "FR", "NL", "SE", "PL", "ES", "IT", "BR", "IN", "JP", "KR", "CA", "AU", "AR", "UA", "FI", "PT", "SG"}
)

// clientInfo of a pool member. Users have up to two connections (two tabs):
// members idx and idx+1 share a user for idx divisible by 4, so the channel
// has fewer users than connections.
func clientInfo(idx int, since int64) *centrifuge.ClientInfo {
	user := idx
	if idx%4 == 1 {
		user = idx - 1
	}
	connInfo, _ := json.Marshal(map[string]any{
		"name":    firstNames[user%len(firstNames)] + " " + lastNames[(user/len(firstNames))%len(lastNames)],
		"country": countries[(user*7)%len(countries)],
		"since":   since,
	})
	return &centrifuge.ClientInfo{
		ClientID: fmt.Sprintf("c_%d", idx),
		UserID:   fmt.Sprintf("u_%d", user),
		ConnInfo: connInfo,
	}
}

type farmOp struct {
	info   *centrifuge.ClientInfo
	remove bool
}

func runPresenceFarm(ctx context.Context, pm centrifuge.PresenceManager, cfg presenceFarmConfig) {
	// All operations on one member go to the same worker, so its add,
	// refreshes and removal run in order.
	queues := make([]chan farmOp, farmWorkers)
	var wg sync.WaitGroup
	for i := range queues {
		queues[i] = make(chan farmOp, 1024)
		wg.Add(1)
		go func(q chan farmOp) {
			defer wg.Done()
			for op := range q {
				var err error
				if op.remove {
					_, err = pm.RemovePresence(context.Background(), cfg.Channel, op.info, centrifuge.RemovePresenceOptions{EmitLeave: true})
				} else {
					// A join is published only when the member is new: a
					// refresh of a present member publishes nothing.
					_, err = pm.AddPresence(context.Background(), cfg.Channel, op.info, centrifuge.AddPresenceOptions{EmitJoin: true})
				}
				if err != nil && ctx.Err() == nil {
					log.Printf("presence farm: %v", err)
				}
			}
		}(queues[i])
	}
	defer func() {
		for _, q := range queues {
			close(q)
		}
		wg.Wait()
	}()

	var mu sync.Mutex
	since := make([]int64, cfg.PoolSize) // 0: not a member
	send := func(idx int, remove bool) bool {
		mu.Lock()
		info := clientInfo(idx, since[idx])
		mu.Unlock()
		select {
		case queues[idx%farmWorkers] <- farmOp{info: info, remove: remove}:
			return true
		case <-ctx.Done():
			return false
		}
	}

	// Shuffle the pool once: the first InitialCount are members.
	all := rand.Perm(cfg.PoolSize)
	members := append([]int(nil), all[:cfg.InitialCount]...)
	others := append([]int(nil), all[cfg.InitialCount:]...)

	log.Printf("presence farm: adding %d members to %q ...", len(members), cfg.Channel)
	start := time.Now()
	now := time.Now().UnixMilli()
	for i, idx := range members {
		// Spread the join times over the last hour, so the directory shows
		// a range of "online for".
		mu.Lock()
		since[idx] = now - int64(i)*3600_000/int64(len(members))
		mu.Unlock()
		if !send(idx, false) {
			return
		}
	}
	log.Printf("presence farm: %d members queued in %s", len(members), time.Since(start))

	popRandom := func(s *[]int) int {
		i := rand.IntN(len(*s))
		v := (*s)[i]
		(*s)[i] = (*s)[len(*s)-1]
		*s = (*s)[:len(*s)-1]
		return v
	}

	// Refresh: walk the pool once per RefreshInterval, in small steps, and
	// re-add each current member, as a connection's periodic presence
	// update does. Without it the entries expire after the presence TTL.
	const refreshStep = 100 * time.Millisecond
	perStep := cfg.PoolSize/int(cfg.RefreshInterval/refreshStep) + 1
	refreshTick := time.NewTicker(refreshStep)
	defer refreshTick.Stop()
	refreshPos := 0

	churnTick := time.NewTicker(time.Second / time.Duration(cfg.ChurnPerSec))
	defer churnTick.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-refreshTick.C:
			for i := 0; i < perStep; i++ {
				idx := refreshPos
				refreshPos = (refreshPos + 1) % cfg.PoolSize
				mu.Lock()
				member := since[idx] != 0
				mu.Unlock()
				if member && !send(idx, false) {
					return
				}
			}
		case <-churnTick.C:
			if len(members) == 0 || len(others) == 0 {
				continue
			}
			leaving := popRandom(&members)
			joining := popRandom(&others)
			others = append(others, leaving)
			members = append(members, joining)
			// The leave carries the info the member had.
			if !send(leaving, true) {
				return
			}
			mu.Lock()
			since[leaving] = 0
			since[joining] = time.Now().UnixMilli()
			mu.Unlock()
			if !send(joining, false) {
				return
			}
		}
	}
}
