//go:build integration

package centrifuge

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func redisPresencePages(t *testing.T, pm *RedisPresenceManager, ch string, limit int) (map[string]*ClientInfo, int) {
	all := map[string]*ClientInfo{}
	pages := 0
	cursor := ""
	for {
		res, err := pm.Presence(ch, PresenceOptions{Cursor: cursor, Limit: limit})
		require.NoError(t, err)
		pages++
		for id, info := range res.Presence {
			all[id] = info
		}
		if res.Cursor == "" {
			return all, pages
		}
		cursor = res.Cursor
		require.Less(t, pages, 10000)
	}
}

// Pages cover all entries (HSCAN of a hash past listpack size gives several
// pages), leave expired entries out without removing them, and agree with a
// full read.
func TestRedisPresencePages(t *testing.T) {
	t.Parallel()
	for _, c := range redisJoinLeaveCases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			start := time.Now().Unix()
			clock.Store(start)
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"

			// Expired later: added with join/leave, so in hash field TTL mode
			// their expiry is the mark's score (the test clock), not a field TTL.
			const numOld = 20
			for i := 0; i < numOld; i++ {
				id := "old" + strconv.Itoa(i)
				_, err := pm.AddPresence(ch, id, &ClientInfo{ClientID: id, UserID: "u"}, AddPresenceOptions{EmitJoin: true})
				require.NoError(t, err)
			}
			clock.Add(5)
			const numFresh = 1000 // past hash-max-listpack-entries (128 by default, 512 here), so HSCAN pages
			for i := 0; i < numFresh; i++ {
				id := "c" + strconv.Itoa(i)
				_, err := pm.AddPresence(ch, id, &ClientInfo{ClientID: id, UserID: "u" + strconv.Itoa(i%7), ConnInfo: []byte(id)}, AddPresenceOptions{EmitJoin: i%2 == 0})
				require.NoError(t, err)
			}

			all, pages := redisPresencePages(t, pm, ch, 50)
			require.Len(t, all, numOld+numFresh)
			require.Greater(t, pages, 1)
			require.Equal(t, []byte("c7"), all["c7"].ConnInfo)

			clock.Add(6) // the old entries expire, the fresh ones not yet.
			all, _ = redisPresencePages(t, pm, ch, 50)
			require.Len(t, all, numFresh)
			for id := range all {
				require.NotContains(t, id, "old")
			}
			// Without the sweep a full read deletes expired entries; pages
			// only leave them out, so they agree either way.
			full, err := presenceAll(pm, ch)
			require.NoError(t, err)
			require.Len(t, full, numFresh)

			// A limit larger than the channel: one page.
			all, pages = redisPresencePages(t, pm, ch, 10000)
			require.Len(t, all, numFresh)
			require.Equal(t, 1, pages)

			_, err = pm.Presence(ch, PresenceOptions{Cursor: "not-a-cursor", Limit: 10})
			require.ErrorIs(t, err, ErrorBadRequest)

			res, err := pm.Presence("empty", PresenceOptions{Limit: 10})
			require.NoError(t, err)
			require.Empty(t, res.Presence)
			require.Empty(t, res.Cursor)
		})
	}
}

func evalRO(t *testing.T, s *RedisShard, src string, keys, args []string) error {
	t.Helper()
	cmd := s.client.B().EvalRo().Script(src).Numkeys(int64(len(keys))).Key(keys...).Arg(args...).Build()
	return s.client.Do(context.Background(), cmd).Error()
}

// With the sweep every read script is read-only, so ReadFromReplica works
// without hash field TTL: EVAL_RO refuses a script which writes, as a replica
// does. Without the sweep a full read removes expired entries.
func TestRedisPresenceReadsReadOnly(t *testing.T) {
	t.Parallel()
	cases := append([]redisJoinLeaveCase{}, redisSweepCases...)
	cases = append(cases, redisJoinLeaveCase{name: "cluster_no_sweep", cluster: true})
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			clock.Store(time.Now().Unix())
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"
			for i := 0; i < 5; i++ {
				id := "c" + strconv.Itoa(i)
				_, err := pm.AddPresence(ch, id, &ClientInfo{ClientID: id, UserID: "u" + strconv.Itoa(i)}, AddPresenceOptions{EmitJoin: true})
				require.NoError(t, err)
			}
			clock.Add(11) // all expired, none swept.
			s := pm.getShard(ch)

			keys, args, err := pm.presenceScriptKeysArgs(s, ch)
			require.NoError(t, err)
			fullErr := evalRO(t, s, presenceScriptSource, keys, args)
			if !pm.sweepEnabled(s) {
				require.ErrorContains(t, fullErr, "Write commands are not allowed from read-only scripts", "a full read without the sweep removes expired entries")
				return
			}
			require.NoError(t, fullErr)
			keys, args, err = pm.presenceStatsScriptKeysArgs(s, ch)
			require.NoError(t, err)
			require.NoError(t, evalRO(t, s, presenceStatsScriptSource, keys, args))
			keys, args = pm.presencePageScriptKeysArgs(s, ch, PresenceOptions{Limit: 2})
			require.NoError(t, evalRO(t, s, presencePageScriptSource, keys, args))
		})
	}
}
