package centrifuge

import (
	"strconv"
	"strings"
)

// presencePosition is a position in a channel's presence ordered by join
// time: the last (join time, client ID) returned.
type presencePosition struct {
	joinedAt int64
	clientID string
}

// presenceOrderedCursorPrefix tells the cursor of an ordered read from others.
const presenceOrderedCursorPrefix = "o:"

// cursor encodes the position as an opaque cursor: "o:<join time>:<client ID>".
func (p presencePosition) cursor() string {
	return presenceOrderedCursorPrefix + strconv.FormatInt(p.joinedAt, 10) + ":" + p.clientID
}

// parseOrderedPresenceCursor decodes a cursor of an ordered read.
func parseOrderedPresenceCursor(cursor string) (presencePosition, bool) {
	rest, ok := strings.CutPrefix(cursor, presenceOrderedCursorPrefix)
	if !ok {
		return presencePosition{}, false
	}
	ts, clientID, ok := strings.Cut(rest, ":")
	if !ok || clientID == "" {
		return presencePosition{}, false
	}
	joinedAt, err := strconv.ParseInt(ts, 10, 64)
	if err != nil || joinedAt < 0 {
		return presencePosition{}, false
	}
	return presencePosition{joinedAt: joinedAt, clientID: clientID}, true
}

// after tells whether an entry is after the position, in the read's direction.
func (p presencePosition) after(joinedAt int64, clientID string, reverse bool) bool {
	if reverse {
		return joinedAt < p.joinedAt || joinedAt == p.joinedAt && clientID < p.clientID
	}
	return joinedAt > p.joinedAt || joinedAt == p.joinedAt && clientID > p.clientID
}
