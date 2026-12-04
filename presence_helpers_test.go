package centrifuge

// testAddPresence adds presence without join, as AddPresence did before it
// took options.
func testAddPresence(pm PresenceManager, ch string, clientID string, info *ClientInfo) error {
	_, err := pm.AddPresence(ch, clientID, info, AddPresenceOptions{})
	return err
}

// testRemovePresence removes presence without leave.
func testRemovePresence(pm PresenceManager, ch string, clientID string, userID string) error {
	_, err := pm.RemovePresence(ch, &ClientInfo{ClientID: clientID, UserID: userID}, RemovePresenceOptions{})
	return err
}

// noPresenceEvents gives a test PresenceManager the event methods it does not
// care about.
type noPresenceEvents struct{}

func (noPresenceEvents) RegisterEventHandler(PresenceEventHandler) error { return nil }
func (noPresenceEvents) Subscribe(...string) error                       { return nil }
func (noPresenceEvents) Unsubscribe(...string) error                     { return nil }

// presenceAll reads all presence of ch in one call.
func presenceAll(pm PresenceManager, ch string) (map[string]*ClientInfo, error) {
	res, err := pm.Presence(ch, PresenceOptions{})
	return res.Presence, err
}
