//go:build integration

package centrifuge

import (
	"context"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// redisOrderedCases are the cases where ordered presence is offered (zset mode
// with the sweep).
func redisOrderedCases(ordered func(string) bool) []redisJoinLeaveCase {
	var cases []redisJoinLeaveCase
	for _, c := range redisSweepCases {
		if c.fieldTTL {
			continue
		}
		c.ordered = ordered
		cases = append(cases, c)
	}
	return cases
}

func allOrdered(string) bool { return true }

// presenceOrderedPages reads all pages of an ordered read.
func presenceOrderedPages(t *testing.T, pm PresenceManager, ch string, limit int, reverse bool) ([]OrderedPresenceEntry, []int) {
	t.Helper()
	var all []OrderedPresenceEntry
	var sizes []int
	cursor := ""
	for {
		res, err := pm.Presence(ch, PresenceOptions{Ordered: true, Reverse: reverse, Limit: limit, Cursor: cursor})
		require.NoError(t, err)
		require.Empty(t, res.Presence)
		all = append(all, res.Entries...)
		sizes = append(sizes, len(res.Entries))
		if res.Cursor == "" {
			return all, sizes
		}
		cursor = res.Cursor
		require.Less(t, len(sizes), 10000)
	}
}

// requireOrdered checks entries are in (join time, client ID) order, newest
// first with reverse, without duplicates.
func requireOrdered(t *testing.T, entries []OrderedPresenceEntry, reverse bool) {
	t.Helper()
	seen := map[string]struct{}{}
	for i, e := range entries {
		_, dup := seen[e.Info.ClientID]
		require.False(t, dup, "duplicate %s", e.Info.ClientID)
		seen[e.Info.ClientID] = struct{}{}
		if i == 0 {
			continue
		}
		p := entries[i-1]
		less := p.JoinedAt < e.JoinedAt || p.JoinedAt == e.JoinedAt && p.Info.ClientID < e.Info.ClientID
		if reverse {
			less = p.JoinedAt > e.JoinedAt || p.JoinedAt == e.JoinedAt && p.Info.ClientID > e.Info.ClientID
		}
		require.True(t, less, "%v before %v", p, e)
	}
}

// Ordered pages: exact sizes, no duplicates, full coverage, in join time order
// both ways; the join times are the ones the adds returned.
func TestRedisPresenceOrderedPages(t *testing.T) {
	t.Parallel()
	for _, c := range redisOrderedCases(allOrdered) {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			clock.Store(time.Now().Unix())
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"
			const num = 300
			joined := map[string]int64{}
			for i := 0; i < num; i++ {
				id := "c" + strconv.Itoa(i)
				res, err := pm.AddPresence(ch, id, &ClientInfo{ClientID: id, UserID: "u" + strconv.Itoa(i%7), ConnInfo: []byte(id)}, AddPresenceOptions{EmitJoin: i%2 == 0})
				require.NoError(t, err)
				require.Positive(t, res.JoinedAt)
				joined[id] = res.JoinedAt
				if i%50 == 0 {
					time.Sleep(2 * time.Millisecond) // several join times
				}
			}

			asc, sizes := presenceOrderedPages(t, pm, ch, 7, false)
			require.Len(t, asc, num)
			requireOrdered(t, asc, false)
			for i, size := range sizes {
				if i < len(sizes)-1 {
					require.Equal(t, 7, size)
				}
			}
			require.Equal(t, num/7+1, len(sizes))
			for _, e := range asc {
				require.Equal(t, joined[e.Info.ClientID], e.JoinedAt)
				require.Equal(t, []byte(e.Info.ClientID), e.Info.ConnInfo)
			}
			require.Less(t, asc[0].JoinedAt, asc[num-1].JoinedAt)

			desc, _ := presenceOrderedPages(t, pm, ch, 7, true)
			requireOrdered(t, desc, true)
			ascIDs := presenceEntryIDs(asc)
			descIDs := presenceEntryIDs(desc)
			reversed := slices.Clone(descIDs)
			slices.Reverse(reversed)
			require.Equal(t, ascIDs, reversed)

			// Limit <= 0: all of it in one result.
			res, err := pm.Presence(ch, PresenceOptions{Ordered: true})
			require.NoError(t, err)
			require.Equal(t, ascIDs, presenceEntryIDs(res.Entries))
			require.Empty(t, res.Cursor)
			res, err = pm.Presence(ch, PresenceOptions{Ordered: true, Reverse: true, Limit: -1})
			require.NoError(t, err)
			require.Equal(t, descIDs, presenceEntryIDs(res.Entries), "reverse")
			// One page with everything: no cursor.
			res, err = pm.Presence(ch, PresenceOptions{Ordered: true, Limit: num})
			require.NoError(t, err)
			require.Len(t, res.Entries, num)
			require.Empty(t, res.Cursor)

			res, err = pm.Presence("empty", PresenceOptions{Ordered: true, Limit: 10})
			require.NoError(t, err)
			require.Empty(t, res.Entries)
			require.Empty(t, res.Cursor)
		})
	}
}

// Pages stay exact while members join and leave between them: a member
// present during the whole pagination is returned exactly once, members which
// left are not returned after leaving, new members come at the end.
func TestRedisPresenceOrderedPagesStable(t *testing.T) {
	t.Parallel()
	for _, c := range redisOrderedCases(allOrdered) {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			clock.Store(time.Now().Unix())
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			var ch string
			add := func(id string) {
				_, err := pm.AddPresence(ch, id, &ClientInfo{ClientID: id, UserID: "u"}, AddPresenceOptions{})
				require.NoError(t, err)
			}
			remove := func(id string) {
				_, err := pm.RemovePresence(ch, &ClientInfo{ClientID: id, UserID: "u"}, RemovePresenceOptions{})
				require.NoError(t, err)
			}
			for _, reverse := range []bool{false, true} {
				ch = "room" + strconv.FormatBool(reverse)
				for i := 0; i < 100; i++ {
					add("c" + strconv.Itoa(i))
				}
				full, err := pm.Presence(ch, PresenceOptions{Ordered: true, Reverse: reverse})
				require.NoError(t, err)
				order := presenceEntryIDs(full.Entries)
				removed := map[string]bool{}
				var got []OrderedPresenceEntry
				cursor := ""
				for page := 0; ; page++ {
					res, err := pm.Presence(ch, PresenceOptions{Ordered: true, Reverse: reverse, Limit: 10, Cursor: cursor})
					require.NoError(t, err)
					got = append(got, res.Entries...)
					for _, e := range res.Entries {
						require.False(t, removed[e.Info.ClientID], "removed %s returned", e.Info.ClientID)
					}
					if res.Cursor == "" {
						break
					}
					cursor = res.Cursor
					// Between pages: one already read leaves, one not yet read
					// leaves, a new one joins; and the member at the position
					// leaves (the cursor is a position, not a member).
					if page < 5 {
						last := res.Entries[len(res.Entries)-1].Info.ClientID
						remove(last)
						remove(res.Entries[0].Info.ClientID)
						ahead := order[len(got)+len(removed)+3]
						remove(ahead)
						removed[ahead] = true
						add("new" + strconv.Itoa(page))
					}
				}
				requireOrdered(t, got, reverse)
				var expected []string
				for _, id := range order {
					if !removed[id] {
						expected = append(expected, id)
					}
				}
				var gotOld []string
				var gotNew int
				for _, id := range presenceEntryIDs(got) {
					if id[0] == 'n' {
						gotNew++
						continue
					}
					gotOld = append(gotOld, id)
				}
				require.Equal(t, expected, gotOld)
				if !reverse {
					require.Equal(t, 5, gotNew, "new members join at the end")
				} else {
					require.Zero(t, gotNew, "newest first: new members are before the position")
				}
			}
		})
	}
}

func redisOrderScore(t *testing.T, pm *RedisPresenceManager, ch string, id string) (int64, bool) {
	t.Helper()
	s := pm.getShard(ch)
	v, err := s.client.Do(context.Background(), s.client.B().Zscore().Key(string(pm.orderKey(s, ch))).Member(id).Build()).AsFloat64()
	if err != nil {
		return 0, false
	}
	return int64(v), true
}

// The join time is kept by refreshes; a removed, or swept, and added again
// client gets a new one; remove and the sweep take members out of the order.
func TestRedisPresenceOrderedJoinTime(t *testing.T) {
	t.Parallel()
	for _, c := range redisOrderedCases(allOrdered) {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			start := time.Now().Unix()
			clock.Store(start)
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"
			c1 := &ClientInfo{ClientID: "c1", UserID: "u1"}
			c2 := &ClientInfo{ClientID: "c2", UserID: "u2"}
			r1, err := pm.AddPresence(ch, "c1", c1, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			require.True(t, r1.Joined)
			require.Positive(t, r1.JoinedAt)
			require.InDelta(t, time.Now().UnixMilli(), r1.JoinedAt, 5000)
			r2, err := pm.AddPresence(ch, "c2", c2, AddPresenceOptions{})
			require.NoError(t, err)

			time.Sleep(3 * time.Millisecond)
			r, err := pm.AddPresence(ch, "c1", c1, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			require.False(t, r.Joined)
			require.Equal(t, r1.JoinedAt, r.JoinedAt, "a refresh keeps the join time")
			score, ok := redisOrderScore(t, pm, ch, "c1")
			require.True(t, ok)
			require.Equal(t, r1.JoinedAt, score)

			// Removed and added again: a new join time.
			_, err = pm.RemovePresence(ch, c1, RemovePresenceOptions{EmitLeave: true})
			require.NoError(t, err)
			_, ok = redisOrderScore(t, pm, ch, "c1")
			require.False(t, ok, "remove takes the member out")
			r, err = pm.AddPresence(ch, "c1", c1, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			require.Greater(t, r.JoinedAt, r1.JoinedAt)
			r1 = r

			// c2 expires and is swept: out of the order; added again, a new time.
			clock.Store(start + 5)
			_, err = pm.AddPresence(ch, "c1", c1, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			_, err = pm.sweepChannel(context.Background(), pm.getShard(ch), ch, start+11)
			require.NoError(t, err)
			_, ok = redisOrderScore(t, pm, ch, "c2")
			require.False(t, ok, "the sweep takes swept members out")
			score, ok = redisOrderScore(t, pm, ch, "c1")
			require.True(t, ok)
			require.Equal(t, r1.JoinedAt, score)
			r, err = pm.AddPresence(ch, "c2", c2, AddPresenceOptions{})
			require.NoError(t, err)
			require.Greater(t, r.JoinedAt, r2.JoinedAt)

			// A score left behind (keys expired as a whole): the add creating
			// the entry overwrites it.
			s := pm.getShard(ch)
			require.NoError(t, s.client.Do(context.Background(), s.client.B().Zadd().Key(string(pm.orderKey(s, ch))).ScoreMember().ScoreMember(1, "c3").Build()).Error())
			r, err = pm.AddPresence(ch, "c3", &ClientInfo{ClientID: "c3", UserID: "u3"}, AddPresenceOptions{})
			require.NoError(t, err)
			require.Greater(t, r.JoinedAt, r2.JoinedAt)
			score, ok = redisOrderScore(t, pm, ch, "c3")
			require.True(t, ok)
			require.Equal(t, r.JoinedAt, score)
		})
	}
}

// Ordered reads leave out expired entries not swept yet and order members
// without an entry; a page which skipped many is short and comes with a
// cursor.
func TestRedisPresenceOrderedSkips(t *testing.T) {
	t.Parallel()
	for _, c := range redisOrderedCases(allOrdered) {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			start := time.Now().Unix()
			clock.Store(start)
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"
			s := pm.getShard(ch)
			for i := 0; i < 50; i++ {
				id := "old" + strconv.Itoa(i)
				_, err := pm.AddPresence(ch, id, &ClientInfo{ClientID: id, UserID: "u"}, AddPresenceOptions{})
				require.NoError(t, err)
			}
			clock.Store(start + 5)
			for i := 0; i < 10; i++ {
				id := "c" + strconv.Itoa(i)
				_, err := pm.AddPresence(ch, id, &ClientInfo{ClientID: id, UserID: "u"}, AddPresenceOptions{})
				require.NoError(t, err)
			}
			// A stray: in the order, without an entry.
			require.NoError(t, s.client.Do(context.Background(), s.client.B().Zadd().Key(string(pm.orderKey(s, ch))).ScoreMember().ScoreMember(1, "stray").Build()).Error())
			clock.Store(start + 11) // the old ones expired, not swept.

			all, sizes := presenceOrderedPages(t, pm, ch, 5, false)
			require.Len(t, all, 10)
			requireOrdered(t, all, false)
			for _, e := range all {
				require.Equal(t, byte('c'), e.Info.ClientID[0])
			}
			require.Greater(t, len(sizes), 2)
			require.Zero(t, sizes[0], "the first page examined 20 skipped members")

			res, err := pm.Presence(ch, PresenceOptions{Ordered: true})
			require.NoError(t, err)
			require.Len(t, res.Entries, 10)
		})
	}
}

// Ordering turned on for a channel with members: they get a join time at
// their next refresh, ordered reads leave them out until then. An ordered
// read of a channel without ordering is a bad request.
func TestRedisPresenceOrderedTurnedOn(t *testing.T) {
	t.Parallel()
	var on atomic.Bool
	for _, c := range redisOrderedCases(func(string) bool { return on.Load() })[:1] {
		var clock atomic.Int64
		clock.Store(time.Now().Unix())
		pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
		const ch = "room"
		c1 := &ClientInfo{ClientID: "c1", UserID: "u1"}
		c2 := &ClientInfo{ClientID: "c2", UserID: "u2"}
		for _, info := range []*ClientInfo{c1, c2} {
			r, err := pm.AddPresence(ch, info.ClientID, info, AddPresenceOptions{EmitJoin: true})
			require.NoError(t, err)
			require.Zero(t, r.JoinedAt)
		}
		_, err := pm.Presence(ch, PresenceOptions{Ordered: true})
		require.ErrorIs(t, err, ErrorBadRequest)
		_, ok := redisOrderScore(t, pm, ch, "c1")
		require.False(t, ok)

		on.Store(true)
		res, err := pm.Presence(ch, PresenceOptions{Ordered: true})
		require.NoError(t, err)
		require.Empty(t, res.Entries)
		r, err := pm.AddPresence(ch, "c2", c2, AddPresenceOptions{EmitJoin: true})
		require.NoError(t, err)
		require.False(t, r.Joined)
		require.Positive(t, r.JoinedAt, "backfilled")
		res, err = pm.Presence(ch, PresenceOptions{Ordered: true, Limit: 10})
		require.NoError(t, err)
		require.Equal(t, []string{"c2"}, presenceEntryIDs(res.Entries))
		require.Equal(t, r.JoinedAt, res.Entries[0].JoinedAt)
		r2, err := pm.AddPresence(ch, "c2", c2, AddPresenceOptions{EmitJoin: true})
		require.NoError(t, err)
		require.Equal(t, r.JoinedAt, r2.JoinedAt)
	}
}

// Removals and the sweep take members out of the order also while ordering
// is off: turned on again, a client which left and came back meanwhile gets
// a new join time, and no member without an entry is left in the order.
func TestRedisPresenceOrderedTurnedOff(t *testing.T) {
	t.Parallel()
	var on atomic.Bool
	on.Store(true)
	for _, c := range redisOrderedCases(func(string) bool { return on.Load() }) {
		t.Run(c.name, func(t *testing.T) {
			var clock atomic.Int64
			start := time.Now().Unix()
			clock.Store(start)
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"
			c1 := &ClientInfo{ClientID: "c1", UserID: "u1"}
			c2 := &ClientInfo{ClientID: "c2", UserID: "u2"}
			c3 := &ClientInfo{ClientID: "c3", UserID: "u3"}
			var joined [3]int64
			for i, info := range []*ClientInfo{c1, c2, c3} {
				r, err := pm.AddPresence(ch, info.ClientID, info, AddPresenceOptions{})
				require.NoError(t, err)
				require.Positive(t, r.JoinedAt)
				joined[i] = r.JoinedAt
			}
			time.Sleep(3 * time.Millisecond)

			on.Store(false)
			// c1 leaves and comes back, c2 expires and is swept, c3 stays.
			_, err := pm.RemovePresence(ch, c1, RemovePresenceOptions{})
			require.NoError(t, err)
			_, ok := redisOrderScore(t, pm, ch, "c1")
			require.False(t, ok, "remove takes the member out")
			_, err = pm.AddPresence(ch, "c1", c1, AddPresenceOptions{})
			require.NoError(t, err)
			clock.Store(start + 5)
			for _, info := range []*ClientInfo{c1, c3} {
				_, err = pm.AddPresence(ch, info.ClientID, info, AddPresenceOptions{})
				require.NoError(t, err)
			}
			_, err = pm.sweepChannel(context.Background(), pm.getShard(ch), ch, start+11)
			require.NoError(t, err)
			_, ok = redisOrderScore(t, pm, ch, "c2")
			require.False(t, ok, "the sweep takes swept members out")

			on.Store(true)
			r, err := pm.AddPresence(ch, "c1", c1, AddPresenceOptions{})
			require.NoError(t, err)
			require.Greater(t, r.JoinedAt, joined[2], "a new join time")
			r, err = pm.AddPresence(ch, "c3", c3, AddPresenceOptions{})
			require.NoError(t, err)
			require.Equal(t, joined[2], r.JoinedAt, "kept while ordering was off")
			res, err := pm.Presence(ch, PresenceOptions{Ordered: true})
			require.NoError(t, err)
			require.Equal(t, []string{"c3", "c1"}, presenceEntryIDs(res.Entries))
			s := pm.getShard(ch)
			n, err := s.client.Do(context.Background(), s.client.B().Zcard().Key(string(pm.orderKey(s, ch))).Build()).AsInt64()
			require.NoError(t, err)
			require.EqualValues(t, 2, n, "no member left without an entry")
		})
	}
}

// Bad cursors are bad requests: malformed, or of the other kind of read.
func TestRedisPresenceOrderedBadCursor(t *testing.T) {
	t.Parallel()
	var clock atomic.Int64
	clock.Store(time.Now().Unix())
	pm := newRedisSweepManager(t, redisOrderedCases(allOrdered)[0], getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
	const ch = "room"
	for i := 0; i < 3; i++ {
		id := "c" + strconv.Itoa(i)
		_, err := pm.AddPresence(ch, id, &ClientInfo{ClientID: id, UserID: "u"}, AddPresenceOptions{})
		require.NoError(t, err)
	}
	res, err := pm.Presence(ch, PresenceOptions{Ordered: true, Limit: 1})
	require.NoError(t, err)
	require.NotEmpty(t, res.Cursor)
	_, err = pm.Presence(ch, PresenceOptions{Limit: 1, Cursor: res.Cursor})
	require.ErrorIs(t, err, ErrorBadRequest, "an ordered cursor in an unordered read")
	for _, cursor := range []string{"0", "12", "x", "o:", "o:1", "o:1:", "o:x:c1", "o:-1:c1"} {
		_, err = pm.Presence(ch, PresenceOptions{Ordered: true, Limit: 1, Cursor: cursor})
		require.ErrorIs(t, err, ErrorBadRequest, cursor)
	}
}

// The ordered read is read-only (ReadFromReplica).
func TestRedisPresenceOrderedReadOnly(t *testing.T) {
	t.Parallel()
	for _, c := range redisOrderedCases(allOrdered) {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			clock.Store(time.Now().Unix())
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"
			for i := 0; i < 5; i++ {
				id := "c" + strconv.Itoa(i)
				_, err := pm.AddPresence(ch, id, &ClientInfo{ClientID: id, UserID: "u"}, AddPresenceOptions{})
				require.NoError(t, err)
			}
			s := pm.getShard(ch)
			keys, args := pm.presenceOrderedScriptKeysArgs(s, ch, PresenceOptions{Ordered: true, Limit: 2}, presencePosition{})
			require.NoError(t, evalRO(t, s, presenceOrderedScriptSource, keys, args))
			keys, args = pm.presenceOrderedScriptKeysArgs(s, ch, PresenceOptions{Ordered: true, Reverse: true, Limit: 2}, presencePosition{joinedAt: time.Now().UnixMilli(), clientID: "c3"})
			require.NoError(t, evalRO(t, s, presenceOrderedScriptSource, keys, args))
		})
	}
}

// The order key has the long expiry of what only the sweep removes: set when
// a member is added, not renewed by refreshes, renewed by sweep visits, and
// deleted with the channel's last entry.
func TestRedisPresenceOrderKeyExpire(t *testing.T) {
	t.Parallel()
	for _, c := range redisOrderedCases(allOrdered) {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			start := time.Now().Unix()
			clock.Store(start)
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"
			s := pm.getShard(ch)
			ctx := context.Background()
			orderKey := string(pm.orderKey(s, ch))
			long := int64(sweepOnlyExpireSeconds(pm.sweepKeyExpireSeconds()))
			ttl := func() int64 {
				v, err := s.client.Do(ctx, s.client.B().Ttl().Key(orderKey).Build()).AsInt64()
				require.NoError(t, err)
				return v
			}
			requireLong := func() {
				t.Helper()
				v := ttl()
				require.Greater(t, v, long-10)
				require.LessOrEqual(t, v, long)
			}
			shorten := func() {
				require.NoError(t, s.client.Do(ctx, s.client.B().Expire().Key(orderKey).Seconds(100).Build()).Error())
			}
			c1 := &ClientInfo{ClientID: "c1", UserID: "u1"}
			c2 := &ClientInfo{ClientID: "c2", UserID: "u2"}
			_, err := pm.AddPresence(ch, "c1", c1, AddPresenceOptions{})
			require.NoError(t, err)
			requireLong()
			shorten()
			_, err = pm.AddPresence(ch, "c1", c1, AddPresenceOptions{})
			require.NoError(t, err)
			require.LessOrEqual(t, ttl(), int64(100), "a refresh does not renew it")

			clock.Store(start + 5)
			_, err = pm.AddPresence(ch, "c2", c2, AddPresenceOptions{})
			require.NoError(t, err)
			requireLong()
			shorten()
			_, err = pm.sweepChannel(ctx, s, ch, start+11) // c1 swept, c2 left
			require.NoError(t, err)
			requireLong()

			// A stray (left by keys which expired as a whole) goes with the
			// last entry.
			require.NoError(t, s.client.Do(ctx, s.client.B().Zadd().Key(orderKey).ScoreMember().ScoreMember(1, "stray").Build()).Error())
			_, err = pm.sweepChannel(ctx, s, ch, start+100) // the last entry swept
			require.NoError(t, err)
			require.EqualValues(t, -2, ttl())
		})
	}
}

// Many members with the same join time (one millisecond, or one batched call
// in PRO) across chunk boundaries: pages and full reads stay exact in both
// directions, full reads past the script's chunk of 1000.
func TestRedisPresenceOrderedTies(t *testing.T) {
	t.Parallel()
	for _, c := range redisOrderedCases(allOrdered)[:3:3] {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var clock atomic.Int64
			clock.Store(time.Now().Unix())
			pm := newRedisSweepManager(t, c, getUniquePrefix(), &recordingPresenceHandler{}, time.Hour, &clock)
			const ch = "room"
			const num = 2500
			s := pm.getShard(ch)
			for i := 0; i < num; i++ {
				id := "c" + strconv.Itoa(i)
				_, err := pm.AddPresence(ch, id, &ClientInfo{ClientID: id, UserID: "u"}, AddPresenceOptions{})
				require.NoError(t, err)
			}
			// Join times: 3 values, ~830 members each, so ties span chunks
			// (1000 for full reads) and pages.
			cmd := s.client.B().Zadd().Key(string(pm.orderKey(s, ch))).Xx().ScoreMember()
			for i := 0; i < num; i++ {
				cmd = cmd.ScoreMember(float64(1000+i%3), "c"+strconv.Itoa(i))
			}
			require.NoError(t, s.client.Do(context.Background(), cmd.Build()).Error())

			var want []string
			for _, score := range []int{1000, 1001, 1002} {
				var ids []string
				for i := score - 1000; i < num; i += 3 {
					ids = append(ids, "c"+strconv.Itoa(i))
				}
				slices.Sort(ids)
				want = append(want, ids...)
			}
			wantDesc := slices.Clone(want)
			slices.Reverse(wantDesc)

			for _, limit := range []int{0, 7, 1000} {
				for _, reverse := range []bool{false, true} {
					var got []OrderedPresenceEntry
					if limit == 0 {
						res, err := pm.Presence(ch, PresenceOptions{Ordered: true, Reverse: reverse})
						require.NoError(t, err)
						got = res.Entries
					} else {
						got, _ = presenceOrderedPages(t, pm, ch, limit, reverse)
					}
					expected := want
					if reverse {
						expected = wantDesc
					}
					require.Equal(t, expected, presenceEntryIDs(got), "limit %d reverse %v", limit, reverse)
				}
			}
		})
	}
}
