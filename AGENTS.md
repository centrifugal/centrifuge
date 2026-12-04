# AGENTS.md

## Recovery sync invariant (`internal/recovery/sync.go`)

Publications are broadcast under a hub shard lock, so a broadcast must never wait for a subscribing client.

For a subscription with positioning or recovery (stream and map paths):

1. `StartBuffering` before `addSubscription`, keep the returned `*Buffer`.
2. `ReadBuffered` after reading history/stream, with the position read (it leaves out publications the read covers). If it reports that its publications can't be merged (another epoch, or over the limit), fail with insufficient state; otherwise merge them into the result with `MergePublications`, passing the same position: they must continue it without a gap (one lost by PUB/SUB), or the subscribe fails with insufficient state too.
3. Commit, write the result, then `StopBuffering`. It writes the publications queued meanwhile; if it returns true, resubscribe the client with insufficient state. `writePendingPublication` checks and writes each of them under `c.mu`: an unsubscribe of the committed subscription doesn't wait for `StopBuffering`, so it must find each publication either written or not yet checked.
4. Every other exit calls `CancelBuffering`. A leaked buffer queues the channel's publications forever.

A subscription without positioning or recovery (stream, or a streamless map) uses `StartQueueing` instead of `StartBuffering` and skips step 2: it is in the hub before its result is written, and its publications must still come after the result.

Publications without offset can't be merged: they are dropped before the sync point (`ReadBuffered`, or `StartQueueing`) and queued after it, as the result is written after it.

All buffers of a client share one limit, `ClientQueueMaxSize`, counted separately from its write queue: it bounds what a connection holds while it subscribes, however many channels it subscribes to.

Nothing of the channel goes to the client before its result, and nothing of an unsubscribe before the result and recovered publications. Recovered publications are always delivered.

Guarded by `TestClientRecovery*`, `TestClientRecoveringSubscribeFailureCancelsBuffering`, the leak check in `TestMain` and `internal/recovery` tests.

## Gap repair (`channel_medium_gap_repair.go`)

`ChannelMediumOptions.GapRepair` fills a gap in a channel's offsets on the node from history, before subscribers see it. The history read runs in its own goroutine and never under `broadcastMu`: the broker's goroutine only queues the channel's publications while a repair runs. Every way a repair ends (failed read, timeout, too many waiting, medium closed) broadcasts the waiting publications as they came, or drops them when the medium is closed, so subscribers fall back to insufficient state exactly as without repair. The channel position starts from the first publication broadcast or the first stream position a subscriber read, whichever comes first; a subscriber's read never moves a position (it may be ahead of publications PUB/SUB still delivers or lost, which older subscribers need). Repair reads use the longest history meta TTL of the channel's subscriptions, as a read sets the meta's expiration.

Position checks (per client, or shared with `SharedPositionSync`) read a stream top which already has the publications a repair holds: they are put off (`errPositionNotChecked`) while a repair runs, or if one started or ended during their read (`repairSeq`, odd while repairing). Otherwise a shared check marks every subscriber of the channel. A check finding the stream top ahead of the channel position in the same epoch (the last publications lost, nothing after them shows the gap) starts a repair and is put off too; if that repair fails, subscribers get insufficient state from the medium, as the check would have given them. A per-client check whose result is invalid but whose client position moved during it (publications came, new or repaired) is not a loss: it is checked again later. Guarded by `TestGapRepair*`, `TestNodeReadStreamSince` and `TestClientCheckPositionMovedDuringCheck`.

## Join/leave (`presence.go`, `presence_redis_pubsub.go`)

The `PresenceManager` publishes join/leave, decided with the presence change: `AddPresence` with `EmitJoin` publishes a join only if the client was not present, `RemovePresence` with `EmitLeave` a leave only if it was (in Redis, in the same script). A periodic presence update passes `EmitJoin`, so it publishes nothing unless the entry vanished. `SkipStore` (join/leave without presence) publishes unconditionally. Join/leave of a channel are delivered in the order decided: one script per decision in Redis, and a `SkipStore` publish leaves from the same Redis node (SPUBLISH with sharded PUB/SUB, a keyed script in a cluster without it); per-channel emit locks in memory. The Redis PUB/SUB mirrors `RedisBroker` (shared loop, `NumShardedPubSubPartitions`, a runner hook for node-grouped); with sharded PUB/SUB the presence keys carry the partition hash tag, so the scripts SPUBLISH in their slot. A message is one type byte (`j`/`l`) and the protobuf `ClientInfo`.

A subscription with presence and join/leave adds its presence after the commit, together with the join (`publishJoinAndPresence`): the hub skips subscriptions not yet committed, and the subscribing client must get its own join. `joinGate` orders the unsubscribe's removal and leave after it.

The node receives a channel's join/leave while it has a local subscription with `PushJoinLeave` (`subShard.joinLeaveSubs`): subscribed on the 0→1 transition under the channel's `subLock`, unsubscribed a second after 1→0 if no receiver came back (rechecked under `subLock`). A resubscribe overwriting a subscription moves the count too. Guarded by `TestHubJoinLeaveSubsTransitions`, `TestNodePresence*`, `TestRedisPresenceManagerJoinLeave`, `TestJoinLeaveOrder_*` and the lifecycle fuzz test's join/leave check.

## Presence expiry sweep (`presence_sweep.go`, `presence_sweep.lua`)

Every node sweeps expired presence: `presence_sweep.lua` removes a channel's expired entries and publishes the leaves of entries added with `EmitJoin` (the mark: a set, or in hash field TTL mode a zset holding their expiry, as marked entries get no field TTL so their info is there for the leave), then rescores the channel in the sweep index or removes it there. One call per channel, so concurrent sweepers and a crash are safe. The index (score ≤ the channel's earliest expiry the sweep handles; adds only move it earlier) must share the slot of the presence keys: standalone Redis, or Redis Cluster with sharded PUB/SUB partitions. A Cluster without partitions has no sweep: reads delete expired entries as before and crashed nodes' clients get no leave. With the sweep, reads only leave expired entries out (a deleting read is a removal without a leave, and the next touch would publish a second join), and the keys expire a grace after the TTL so the sweep sees the last entry. Model-checked in Centrifugo PRO `tla/presence` (the split index is `find_split`). Guarded by `TestRedisPresenceSweep*` and `TestRedisPresenceNoSweepClusterWithoutPartitions`.
