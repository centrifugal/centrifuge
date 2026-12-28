package centrifuge

import "context"

// PresenceStats represents a short presence information for channel.
type PresenceStats struct {
	// NumClients is a number of client connections in channel.
	NumClients int
	// NumUsers is a number of unique users in channel.
	NumUsers int
}

// PresenceOptions define how Presence reads a channel's presence.
type PresenceOptions struct {
	// Cursor is the pagination cursor from a previous Presence call (the
	// Cursor of its PresenceResult). Empty string starts from the beginning.
	// Ignored when Limit <= 0. A cursor is opaque: pass it as received, never
	// build or change one; its format belongs to the PresenceManager and may
	// change. Pass it only to a read with the same Ordered and Reverse as the
	// read which returned it: a PresenceManager may not detect another use,
	// and its result is then undefined. A cursor the PresenceManager can't
	// parse (malformed, or of an unordered read passed to an ordered one, or
	// the other way round) is ErrorBadRequest.
	Cursor string
	// Limit controls how many entries a page returns:
	//   - <= 0: all entries in one result, without pagination;
	//   - > 0: a page of about Limit entries, continued with the returned Cursor.
	//
	// Limit is a hint: a page may have more or fewer entries (Redis returns all
	// entries of a small presence hash at once), and a PresenceManager may ignore
	// it and return all entries with an empty Cursor.
	//
	// Pages give the guarantees of Redis SCAN: a client present during the whole
	// pagination is returned at least once; a client may be returned on several
	// pages (deduplicate by client ID); clients joining or leaving during the
	// pagination may or may not be returned. A Redis failover during a
	// pagination may make it miss clients. Ordered reads give more, see
	// Ordered.
	Limit int
	// Ordered reads presence ordered by join time, oldest first, with
	// PresenceItem.JoinedAt set. Only for channels with ordered presence (see
	// RedisPresenceManagerConfig.OrderedPresence), ErrorBadRequest otherwise.
	// Pages are exact: Limit entries each (fewer only on the last page, or
	// when a page has skipped many expired entries), no duplicates, and
	// stable while members join and leave: a member present during the whole
	// pagination is returned exactly once. Members join at the end. The
	// cursor of an ordered read only continues an ordered read in the same
	// direction (see Cursor).
	Ordered bool
	// Reverse with Ordered: newest first. Ignored without Ordered.
	Reverse bool
}

// PresenceItem is a presence entry: a client connection in a channel.
type PresenceItem struct {
	// Info is the client information.
	Info *ClientInfo
	// JoinedAt is the join time, Unix milliseconds, set in an ordered read
	// (PresenceOptions.Ordered), 0 otherwise: when the entry was created (or,
	// for an entry created before ordering was turned on for its channel,
	// when it was first refreshed after that). Members who joined in the
	// same millisecond are ordered by client ID.
	JoinedAt int64
}

// PresenceResult is the result of a presence read.
type PresenceResult struct {
	// Items are the channel's client connections, at most one item per
	// client ID in a result (pages may repeat one, see PresenceOptions.Limit).
	// In no particular order, or ordered by join time in an ordered read
	// (PresenceOptions.Ordered).
	Items []PresenceItem
	// Cursor is the pagination cursor for the next page, empty when this was
	// the last one. Opaque: pass it as is in PresenceOptions.Cursor.
	Cursor string
}

// PresenceEventHandler handles join and leave messages a PresenceManager
// receives for channels the node subscribed to (see PresenceManager.Subscribe).
// A handler is called in the order of the channel's messages and holds up the
// next ones (MemoryPresenceManager calls it under a lock channels share): it
// must be fast and must not call the PresenceManager.
type PresenceEventHandler interface {
	// HandleJoin to handle received Join messages.
	HandleJoin(ch string, info *ClientInfo) error
	// HandleLeave to handle received Leave messages.
	HandleLeave(ch string, info *ClientInfo) error
}

// AddPresenceOptions define how AddPresence works.
type AddPresenceOptions struct {
	// EmitJoin publishes a join message to the channel when the client was
	// not present in it: decided together with the presence update, so a
	// periodic presence update of a present client publishes nothing.
	EmitJoin bool
	// SkipStore stores nothing: only the join is published, unconditionally
	// (with EmitJoin). Used for channels with join/leave but without presence.
	SkipStore bool
	// Refresh marks the periodic presence update of a client this node already
	// added, as opposed to the add of its subscribe. RedisPresenceManager
	// without LeaveOnExpire publishes no join for it, also if the client's
	// entry was gone: no leave was published for it.
	Refresh bool
}

// AddPresenceResult is the result of AddPresence.
type AddPresenceResult struct {
	// Joined is true if a join message was published.
	Joined bool
	// JoinedAt is the join time of the entry (Unix milliseconds) in channels
	// with ordered presence, also for an update of a present client; 0 in
	// other channels.
	JoinedAt int64
}

// RemovePresenceOptions define how RemovePresence works.
type RemovePresenceOptions struct {
	// EmitLeave publishes a leave message to the channel when the client was
	// present in it, decided together with the removal.
	EmitLeave bool
	// SkipStore removes nothing: only the leave is published, unconditionally
	// (with EmitLeave). Used for channels with join/leave but without presence.
	SkipStore bool
}

// RemovePresenceResult is the result of RemovePresence.
type RemovePresenceResult struct {
	// Left is true if a leave message was published.
	Left bool
}

// PresenceManager is responsible for channel presence management, and for
// join/leave messages: it publishes them together with presence changes and
// delivers those of channels the node subscribed to to the registered
// PresenceEventHandler. Join/leave are delivered at most once, and in no
// order relative to channel publications.
//
// Presence, PresenceStats, AddPresence and RemovePresence take a context: a
// PresenceManager passes it to the calls it makes, so a caller can bound or
// cancel them. A call ended by its context has an unknown outcome, as any
// failed call: the presence and its join or leave may still have been
// changed and published. The node never passes a context which ends with a
// client's request or connection to RemovePresence: a removal cut short
// would keep the entry until it expires and lose the leave.
type PresenceManager interface {
	// RegisterEventHandler is called once on node start, before any Subscribe.
	// The manager delivers join/leave messages it receives to the handler.
	RegisterEventHandler(PresenceEventHandler) error
	// Subscribe node on channels to receive their join/leave messages. Called
	// for channels with a local subscriber which wants join/leave pushes.
	// Subscribe and Unsubscribe of the same channel are never called
	// concurrently: callers serialize them per channel.
	Subscribe(channels ...string) error
	// Unsubscribe node from channels to stop receiving their join/leave messages.
	Unsubscribe(channels ...string) error

	// Presence returns actual presence information for channel: all of it, or
	// a page of it - see PresenceOptions.
	Presence(ctx context.Context, ch string, opts PresenceOptions) (PresenceResult, error)
	// PresenceStats returns short stats of current presence data
	// suitable for scenarios when caller does not need full client
	// info returned by presence method.
	PresenceStats(ctx context.Context, ch string) (PresenceStats, error)
	// AddPresence sets or updates presence information in channel for the
	// connection info.ClientID (of user info.UserID). PresenceManager should
	// have a property to expire client information that was not updated
	// (touched) after some configured time interval. See AddPresenceOptions
	// for publishing a join.
	AddPresence(ctx context.Context, ch string, info *ClientInfo, opts AddPresenceOptions) (AddPresenceResult, error)
	// RemovePresence removes presence information of the connection
	// info.ClientID (of user info.UserID). See RemovePresenceOptions for
	// publishing a leave, which carries info.
	RemovePresence(ctx context.Context, ch string, info *ClientInfo, opts RemovePresenceOptions) (RemovePresenceResult, error)
}
