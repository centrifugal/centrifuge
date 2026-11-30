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

`ChannelMediumOptions.GapRepair` fills a gap in a channel's offsets on the node from history, before subscribers see it. The history read runs in its own goroutine and never under `broadcastMu`: the broker's goroutine only queues the channel's publications while a repair runs. Every way a repair ends (failed read, timeout, too many waiting, medium closed) broadcasts the waiting publications as they came, or drops them when the medium is closed, so subscribers fall back to insufficient state exactly as without repair. The channel position starts from the first publication broadcast or the first stream position a subscriber read, whichever comes first; a subscriber's read never moves a position of the same epoch (it may be ahead of publications PUB/SUB still delivers or lost, which older subscribers need). Repair reads use the longest history meta TTL of the channel's subscriptions, as a read sets the meta's expiration.

Position checks (per client, or shared with `SharedPositionSync`) read a stream top which already has the publications a repair holds: they are put off (`errPositionNotChecked`) while a repair runs, or if one started or ended during their read (`repairSeq`, odd while repairing). Otherwise a shared check marks every subscriber of the channel. A check finding the stream top ahead of the channel position in the same epoch (the last publications lost, nothing after them shows the gap) starts a repair and is put off too; if that repair fails, subscribers get insufficient state from the medium, as the check would have given them. A per-client check whose result is invalid but whose client position moved during it (publications came, new or repaired) is not a loss: it is checked again later. Guarded by `TestGapRepair*` and `TestNodeReadStreamSince`. and `TestClientCheckPositionMovedDuringCheck`.
