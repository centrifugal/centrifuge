package natsbroker

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"sync"

	"github.com/centrifugal/centrifuge"
	"github.com/nats-io/nats.go"
)

var _ centrifuge.PresenceManager = (*NatsPresenceManager)(nil)

// NatsPresenceManager keeps presence in node memory (like
// centrifuge.MemoryPresenceManager, so presence is per node) and delivers
// join/leave to all nodes over Nats.
type NatsPresenceManager struct {
	config Config
	memory *centrifuge.MemoryPresenceManager

	nc           *nats.Conn
	subsMu       sync.Mutex
	subs         map[string]*nats.Subscription
	eventHandler centrifuge.PresenceEventHandler
}

// NewPresenceManager creates NatsPresenceManager.
func NewPresenceManager(n *centrifuge.Node, conf Config) (*NatsPresenceManager, error) {
	memory, err := centrifuge.NewMemoryPresenceManager(n, centrifuge.MemoryPresenceManagerConfig{})
	if err != nil {
		return nil, err
	}
	return &NatsPresenceManager{config: conf, memory: memory, subs: map[string]*nats.Subscription{}}, nil
}

func (m *NatsPresenceManager) subject(ch string) string {
	return m.config.Prefix + ".presence." + ch
}

// RegisterEventHandler connects to Nats.
func (m *NatsPresenceManager) RegisterEventHandler(h centrifuge.PresenceEventHandler) error {
	m.eventHandler = h
	servers := m.config.Servers
	if servers == "" {
		servers = nats.DefaultURL
	}
	nc, err := nats.Connect(servers, nats.ReconnectBufSize(-1), nats.MaxReconnects(math.MaxInt64))
	if err != nil {
		return err
	}
	m.nc = nc
	return m.memory.RegisterEventHandler(natsPublisher{m: m})
}

// Subscribe - see centrifuge.PresenceManager interface description.
func (m *NatsPresenceManager) Subscribe(channels ...string) error {
	m.subsMu.Lock()
	defer m.subsMu.Unlock()
	for _, ch := range channels {
		if strings.Contains(ch, "*") || strings.Contains(ch, ">") {
			return centrifuge.ErrorBadRequest
		}
		if _, ok := m.subs[ch]; ok {
			continue
		}
		sub, err := m.nc.Subscribe(m.subject(ch), func(msg *nats.Msg) {
			_ = m.handleMessage(ch, msg.Data)
		})
		if err != nil {
			return err
		}
		m.subs[ch] = sub
	}
	return nil
}

// Unsubscribe - see centrifuge.PresenceManager interface description.
func (m *NatsPresenceManager) Unsubscribe(channels ...string) error {
	m.subsMu.Lock()
	defer m.subsMu.Unlock()
	for _, ch := range channels {
		if sub, ok := m.subs[ch]; ok {
			_ = sub.Unsubscribe()
			delete(m.subs, ch)
		}
	}
	return nil
}

func (m *NatsPresenceManager) handleMessage(ch string, data []byte) error {
	var p push
	if err := json.Unmarshal(data, &p); err != nil {
		return err
	}
	var info centrifuge.ClientInfo
	if err := json.Unmarshal(p.Data, &info); err != nil {
		return err
	}
	switch p.Type {
	case joinPushType:
		return m.eventHandler.HandleJoin(ch, &info)
	case leavePushType:
		return m.eventHandler.HandleLeave(ch, &info)
	}
	return nil
}

func (m *NatsPresenceManager) publish(ch string, t pushType, info *centrifuge.ClientInfo) error {
	data, err := json.Marshal(info)
	if err != nil {
		return err
	}
	msg, err := json.Marshal(push{Type: t, Data: data})
	if err != nil {
		return err
	}
	return m.nc.Publish(m.subject(ch), msg)
}

// AddPresence stores presence in memory. The memory manager decides the join,
// natsPublisher publishes it over Nats.
func (m *NatsPresenceManager) AddPresence(ctx context.Context, ch string, info *centrifuge.ClientInfo, opts centrifuge.AddPresenceOptions) (centrifuge.AddPresenceResult, error) {
	return m.memory.AddPresence(ctx, ch, info, opts)
}

// RemovePresence removes presence from memory, the leave goes over Nats.
func (m *NatsPresenceManager) RemovePresence(ctx context.Context, ch string, info *centrifuge.ClientInfo, opts centrifuge.RemovePresenceOptions) (centrifuge.RemovePresenceResult, error) {
	return m.memory.RemovePresence(ctx, ch, info, opts)
}

// natsPublisher receives the join/leave the memory manager decides and
// publishes them over Nats, to every node's NatsPresenceManager.
type natsPublisher struct{ m *NatsPresenceManager }

func (p natsPublisher) HandleJoin(ch string, info *centrifuge.ClientInfo) error {
	return p.m.publish(ch, joinPushType, info)
}

func (p natsPublisher) HandleLeave(ch string, info *centrifuge.ClientInfo) error {
	return p.m.publish(ch, leavePushType, info)
}

// Presence - see centrifuge.PresenceManager interface description.
func (m *NatsPresenceManager) Presence(ctx context.Context, ch string, opts centrifuge.PresenceOptions) (centrifuge.PresenceResult, error) {
	return m.memory.Presence(ctx, ch, opts)
}

// PresenceStats - see centrifuge.PresenceManager interface description.
func (m *NatsPresenceManager) PresenceStats(ctx context.Context, ch string) (centrifuge.PresenceStats, error) {
	return m.memory.PresenceStats(ctx, ch)
}

// Close closes the Nats connection.
func (m *NatsPresenceManager) Close(_ context.Context) error {
	if m.nc != nil {
		m.nc.Close()
	}
	return nil
}
