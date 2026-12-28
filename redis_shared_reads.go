package centrifuge

import "math/rand/v2"

// Background reads of Redis the nodes share: the presence expiry sweep
// (presence_sweep.go) and the map cleanup (RedisMapBroker) look for expired
// entries every interval, in an index per Redis shard or per partition. One
// node reading an index is enough, so each node reads it in some intervals
// only, at random: sharedReadsPerInterval nodes per interval on average, any
// number of nodes. Nothing is agreed on and no node owns an index: a node which
// is gone, holds its sweep or has no such manager only makes the reads of all
// the indexes rarer, until the others drop it from the nodes they know.

// sharedReadsPerInterval is how many nodes on average read an index in an
// interval. With 2 about one interval in seven has no read, so an expired entry
// rarely waits longer than 3 intervals.
const sharedReadsPerInterval = 2

// sharedReadTurn reports whether this node reads an index in this interval.
func (n *Node) sharedReadTurn() bool {
	size := n.nodes.size()
	return size <= sharedReadsPerInterval || rand.IntN(size) < sharedReadsPerInterval //nolint:gosec // Spreads load. Not security-sensitive.
}
