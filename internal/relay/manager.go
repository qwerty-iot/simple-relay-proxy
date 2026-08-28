package relay

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	srpv1 "github.com/qwerty-iot/simple-relay-proxy/api/srp/v1"
	clientconfig "github.com/qwerty-iot/simple-relay-proxy/internal/config"
)

var (
	ErrInvalidSession      = errors.New("invalid or expired session")
	ErrSessionLimit        = errors.New("session limit reached")
	ErrRouteLimit          = errors.New("route limit reached")
	ErrConnectorLimit      = errors.New("connector limit reached")
	ErrListenerExists      = errors.New("a listener is already attached")
	ErrListenerUnavailable = errors.New("listener is unavailable")
	ErrConnectorMissing    = errors.New("connector is not attached")
	ErrTunnelLimit         = errors.New("tunnel limit reached")
	ErrTunnelMissing       = errors.New("tunnel was not found")
	ErrTunnelAttached      = errors.New("tunnel listener is already attached")
)

type Limits struct {
	MaxSessions             int
	MaxRoutesPerSession     int
	MaxConnectorsPerSession int
	MaxTunnelsPerSession    int
	MaxGlobalTunnels        int
}

type ManagerConfig struct {
	DefaultLifetime   time.Duration
	MinLifetime       time.Duration
	MaxLifetime       time.Duration
	ReconnectGrace    time.Duration
	TunnelOpenTimeout time.Duration
	Limits            Limits
}

func DefaultManagerConfig() ManagerConfig {
	return ManagerConfig{
		DefaultLifetime:   4 * time.Hour,
		MinLifetime:       time.Minute,
		MaxLifetime:       24 * time.Hour,
		ReconnectGrace:    30 * time.Second,
		TunnelOpenTimeout: 15 * time.Second,
		Limits: Limits{
			MaxSessions:             1000,
			MaxRoutesPerSession:     16,
			MaxConnectorsPerSession: 32,
			MaxTunnelsPerSession:    128,
			MaxGlobalTunnels:        1024,
		},
	}
}

func (c ManagerConfig) validate() error {
	if c.DefaultLifetime < c.MinLifetime || c.DefaultLifetime > c.MaxLifetime {
		return errors.New("default lifetime must be within the configured lifetime bounds")
	}
	if c.MinLifetime <= 0 || c.MaxLifetime <= 0 || c.ReconnectGrace < 0 || c.TunnelOpenTimeout <= 0 {
		return errors.New("duration settings are invalid")
	}
	if c.Limits.MaxSessions <= 0 || c.Limits.MaxRoutesPerSession <= 0 ||
		c.Limits.MaxConnectorsPerSession <= 0 || c.Limits.MaxTunnelsPerSession <= 0 ||
		c.Limits.MaxGlobalTunnels <= 0 {
		return errors.New("all limits must be greater than zero")
	}
	return nil
}

type Manager struct {
	mu                  sync.RWMutex
	config              ManagerConfig
	logger              *slog.Logger
	sessions            map[[32]byte]*Session
	activeGlobalTunnels int
	closed              bool
}

type Session struct {
	manager *Manager

	keyHash   [32]byte
	id        string
	created   time.Time
	expires   time.Time
	routes    []*srpv1.Route
	routeByID map[string]*srpv1.Route

	ctx    context.Context
	cancel context.CancelFunc
	closed bool
	reason string

	expiryTimer *time.Timer
	listener    *listenerPresence
	connectors  map[string]*connectorPresence
	tunnels     map[string]*Tunnel

	activeTunnels    atomic.Uint64
	totalTunnels     atomic.Uint64
	bytesToTarget    atomic.Uint64
	bytesToConnector atomic.Uint64
}

type closeSignal struct {
	ch   chan struct{}
	once sync.Once
}

func newCloseSignal() closeSignal {
	return closeSignal{ch: make(chan struct{})}
}

func (s *closeSignal) Close() {
	s.once.Do(func() { close(s.ch) })
}

type listenerPresence struct {
	id         string
	ip         string
	generation uint64
	connected  bool
	events     chan *srpv1.ListenerEvent
	stop       closeSignal
	graceTimer *time.Timer
}

type connectorPresence struct {
	id          string
	ip          string
	connectedAt time.Time
	generation  uint64
	events      chan *srpv1.ConnectEvent
	stop        closeSignal
}

type ListenerSubscription struct {
	Session    *Session
	Events     <-chan *srpv1.ListenerEvent
	Stopped    <-chan struct{}
	Generation uint64
}

type ConnectorSubscription struct {
	Session    *Session
	Events     <-chan *srpv1.ConnectEvent
	Stopped    <-chan struct{}
	Generation uint64
}

type Tunnel struct {
	manager     *Manager
	session     *Session
	id          string
	route       *srpv1.Route
	connectorID string

	ctx    context.Context
	cancel context.CancelFunc
	paired closeSignal
	done   closeSignal
	finish sync.Once

	listenerStream srpv1.Relay_TunnelServer
}

func NewManager(config ManagerConfig, logger *slog.Logger) (*Manager, error) {
	if err := config.validate(); err != nil {
		return nil, err
	}
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(discardWriter{}, nil))
	}
	return &Manager{
		config:   config,
		logger:   logger,
		sessions: make(map[[32]byte]*Session),
	}, nil
}

type discardWriter struct{}

func (discardWriter) Write(p []byte) (int, error) { return len(p), nil }

func HashKey(key string) [32]byte {
	return sha256.Sum256([]byte(key))
}

func newSecret() (string, [32]byte, error) {
	bytes := make([]byte, 32)
	if _, err := rand.Read(bytes); err != nil {
		return "", [32]byte{}, fmt.Errorf("generate connection key: %w", err)
	}
	secret := "srp_" + base64.RawURLEncoding.EncodeToString(bytes)
	return secret, HashKey(secret), nil
}

func randomID(prefix string, size int) (string, error) {
	bytes := make([]byte, size)
	if _, err := rand.Read(bytes); err != nil {
		return "", err
	}
	return prefix + base64.RawURLEncoding.EncodeToString(bytes), nil
}

func (m *Manager) CreateSession(routes []*srpv1.Route, lifetime time.Duration) (string, *Session, error) {
	if lifetime == 0 {
		lifetime = m.config.DefaultLifetime
	}
	if lifetime < m.config.MinLifetime || lifetime > m.config.MaxLifetime {
		return "", nil, fmt.Errorf("lifetime must be between %s and %s", m.config.MinLifetime, m.config.MaxLifetime)
	}
	if len(routes) == 0 {
		return "", nil, errors.New("at least one route is required")
	}
	if len(routes) > m.config.Limits.MaxRoutesPerSession {
		return "", nil, ErrRouteLimit
	}

	normalized := make([]*srpv1.Route, 0, len(routes))
	configRoutes := make([]clientconfig.Route, 0, len(routes))
	for i, route := range routes {
		if route == nil || route.GetProtocol() != srpv1.Protocol_PROTOCOL_TCP {
			return "", nil, fmt.Errorf("route %d: only TCP is supported", i+1)
		}
		candidate := clientconfig.Route{Protocol: "tcp", Bind: route.GetBindAddress(), Target: route.GetTargetAddress()}
		if err := clientconfig.ValidateRoute(candidate); err != nil {
			return "", nil, fmt.Errorf("route %d: %w", i+1, err)
		}
		configRoutes = append(configRoutes, candidate)
		normalized = append(normalized, &srpv1.Route{
			Id:            fmt.Sprintf("route-%d", i+1),
			Protocol:      srpv1.Protocol_PROTOCOL_TCP,
			BindAddress:   candidate.Bind,
			TargetAddress: candidate.Target,
		})
	}
	if err := clientconfig.ValidateRoutes(configRoutes); err != nil {
		return "", nil, err
	}

	secret, keyHash, err := newSecret()
	if err != nil {
		return "", nil, err
	}
	sessionID, err := randomID("session_", 12)
	if err != nil {
		return "", nil, fmt.Errorf("generate session ID: %w", err)
	}
	now := time.Now().UTC()
	ctx, cancel := context.WithCancel(context.Background())
	session := &Session{
		manager:    m,
		keyHash:    keyHash,
		id:         sessionID,
		created:    now,
		expires:    now.Add(lifetime),
		routes:     normalized,
		routeByID:  make(map[string]*srpv1.Route, len(normalized)),
		ctx:        ctx,
		cancel:     cancel,
		connectors: make(map[string]*connectorPresence),
		tunnels:    make(map[string]*Tunnel),
	}
	session.expiryTimer = time.NewTimer(lifetime)
	for _, route := range normalized {
		session.routeByID[route.Id] = route
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		session.expiryTimer.Stop()
		cancel()
		return "", nil, errors.New("session manager is closed")
	}
	if len(m.sessions) >= m.config.Limits.MaxSessions {
		m.mu.Unlock()
		session.expiryTimer.Stop()
		cancel()
		return "", nil, ErrSessionLimit
	}
	m.sessions[keyHash] = session
	m.mu.Unlock()

	go func() {
		select {
		case <-session.expiryTimer.C:
			m.revoke(session, "expired")
		case <-session.ctx.Done():
		}
	}()
	m.logger.Info("session created", "session_id", session.id, "routes", len(routes), "expires_at", session.expires)
	return secret, session, nil
}

func (m *Manager) Lookup(secret string) (*Session, error) {
	if secret == "" {
		return nil, ErrInvalidSession
	}
	hash := HashKey(secret)
	m.mu.RLock()
	session := m.sessions[hash]
	valid := session != nil && !session.closed && time.Now().Before(session.expires)
	m.mu.RUnlock()
	if !valid {
		if session != nil {
			m.revoke(session, "expired")
		}
		return nil, ErrInvalidSession
	}
	return session, nil
}

func (m *Manager) AttachListener(session *Session, listenerID, observedIP string) (*ListenerSubscription, error) {
	if listenerID == "" {
		return nil, errors.New("listener ID is required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.sessionValidLocked(session) {
		return nil, ErrInvalidSession
	}

	generation := uint64(1)
	if current := session.listener; current != nil {
		generation = current.generation + 1
		if current.connected && current.id != listenerID {
			return nil, ErrListenerExists
		}
		if !current.connected && current.id != listenerID {
			return nil, ErrListenerExists
		}
		if current.graceTimer != nil {
			current.graceTimer.Stop()
		}
		current.stop.Close()
	}
	presence := &listenerPresence{
		id:         listenerID,
		ip:         observedIP,
		generation: generation,
		connected:  true,
		events:     make(chan *srpv1.ListenerEvent, m.config.Limits.MaxTunnelsPerSession),
		stop:       newCloseSignal(),
	}
	session.listener = presence
	m.broadcastListenerLocked(session, true)
	m.logger.Info("listener connected", "session_id", session.id, "listener_id", listenerID, "observed_ip", observedIP)
	return &ListenerSubscription{Session: session, Events: presence.events, Stopped: presence.stop.ch, Generation: generation}, nil
}

func (m *Manager) DetachListener(session *Session, listenerID string, generation uint64) {
	var tunnels []*Tunnel
	m.mu.Lock()
	current := session.listener
	if !m.sessionValidLocked(session) || current == nil || current.id != listenerID || current.generation != generation || !current.connected {
		m.mu.Unlock()
		return
	}
	current.connected = false
	m.broadcastListenerLocked(session, false)
	for _, tunnel := range session.tunnels {
		tunnels = append(tunnels, tunnel)
	}
	grace := m.config.ReconnectGrace
	current.graceTimer = time.AfterFunc(grace, func() {
		m.mu.RLock()
		stillOffline := !session.closed && session.listener == current && !current.connected && current.generation == generation
		m.mu.RUnlock()
		if stillOffline {
			m.revoke(session, "listener reconnect grace expired")
		}
	})
	m.mu.Unlock()
	for _, tunnel := range tunnels {
		tunnel.cancel()
	}
	m.logger.Info("listener disconnected", "session_id", session.id, "listener_id", listenerID, "reconnect_grace", grace)
}

func (m *Manager) AttachConnector(session *Session, connectorID, observedIP string) (*ConnectorSubscription, error) {
	if connectorID == "" {
		return nil, errors.New("connector ID is required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.sessionValidLocked(session) {
		return nil, ErrInvalidSession
	}
	current := session.connectors[connectorID]
	if current == nil && len(session.connectors) >= m.config.Limits.MaxConnectorsPerSession {
		return nil, ErrConnectorLimit
	}
	generation := uint64(1)
	connectedAt := time.Now().UTC()
	if current != nil {
		generation = current.generation + 1
		connectedAt = current.connectedAt
		current.stop.Close()
	}
	presence := &connectorPresence{
		id:          connectorID,
		ip:          observedIP,
		connectedAt: connectedAt,
		generation:  generation,
		events:      make(chan *srpv1.ConnectEvent, 8),
		stop:        newCloseSignal(),
	}
	session.connectors[connectorID] = presence
	m.logger.Info("connector connected", "session_id", session.id, "connector_id", connectorID, "observed_ip", observedIP)
	return &ConnectorSubscription{Session: session, Events: presence.events, Stopped: presence.stop.ch, Generation: generation}, nil
}

func (m *Manager) DetachConnector(session *Session, connectorID string, generation uint64) {
	m.mu.Lock()
	current := session.connectors[connectorID]
	if current == nil || current.generation != generation {
		m.mu.Unlock()
		return
	}
	delete(session.connectors, connectorID)
	current.stop.Close()
	m.mu.Unlock()
	m.logger.Info("connector disconnected", "session_id", session.id, "connector_id", connectorID)
}

func (m *Manager) BeginTunnel(session *Session, connectorID, routeID string) (*Tunnel, error) {
	tunnelID, err := randomID("tunnel_", 12)
	if err != nil {
		return nil, fmt.Errorf("generate tunnel ID: %w", err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.sessionValidLocked(session) {
		return nil, ErrInvalidSession
	}
	if session.connectors[connectorID] == nil {
		return nil, ErrConnectorMissing
	}
	listener := session.listener
	if listener == nil || !listener.connected {
		return nil, ErrListenerUnavailable
	}
	route := session.routeByID[routeID]
	if route == nil {
		return nil, fmt.Errorf("unknown route %q", routeID)
	}
	if len(session.tunnels) >= m.config.Limits.MaxTunnelsPerSession || m.activeGlobalTunnels >= m.config.Limits.MaxGlobalTunnels {
		return nil, ErrTunnelLimit
	}
	ctx, cancel := context.WithCancel(session.ctx)
	tunnel := &Tunnel{
		manager:     m,
		session:     session,
		id:          tunnelID,
		route:       cloneRoute(route),
		connectorID: connectorID,
		ctx:         ctx,
		cancel:      cancel,
		paired:      newCloseSignal(),
		done:        newCloseSignal(),
	}
	session.tunnels[tunnelID] = tunnel
	m.activeGlobalTunnels++
	session.activeTunnels.Add(1)
	session.totalTunnels.Add(1)
	event := &srpv1.ListenerEvent{Event: &srpv1.ListenerEvent_Tunnel{Tunnel: &srpv1.TunnelRequest{
		TunnelId:    tunnelID,
		Route:       cloneRoute(route),
		ConnectorId: connectorID,
	}}}
	select {
	case listener.events <- event:
		m.logger.Info("tunnel requested", "session_id", session.id, "tunnel_id", tunnelID, "route_id", routeID, "connector_id", connectorID)
		return tunnel, nil
	default:
		delete(session.tunnels, tunnelID)
		m.activeGlobalTunnels--
		session.activeTunnels.Add(^uint64(0))
		session.totalTunnels.Add(^uint64(0))
		cancel()
		return nil, errors.New("listener event queue is full")
	}
}

func (m *Manager) AttachTunnelListener(session *Session, tunnelID, listenerID string, stream srpv1.Relay_TunnelServer) (*Tunnel, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.sessionValidLocked(session) {
		return nil, ErrInvalidSession
	}
	if session.listener == nil || !session.listener.connected || session.listener.id != listenerID {
		return nil, ErrListenerUnavailable
	}
	tunnel := session.tunnels[tunnelID]
	if tunnel == nil {
		return nil, ErrTunnelMissing
	}
	if tunnel.listenerStream != nil {
		return nil, ErrTunnelAttached
	}
	tunnel.listenerStream = stream
	tunnel.paired.Close()
	return tunnel, nil
}

func (m *Manager) FinishTunnel(tunnel *Tunnel, reason string) {
	tunnel.finish.Do(func() {
		tunnel.cancel()
		m.mu.Lock()
		if current := tunnel.session.tunnels[tunnel.id]; current == tunnel {
			delete(tunnel.session.tunnels, tunnel.id)
			if m.activeGlobalTunnels > 0 {
				m.activeGlobalTunnels--
			}
			tunnel.session.activeTunnels.Add(^uint64(0))
		}
		m.mu.Unlock()
		tunnel.done.Close()
		m.logger.Info("tunnel closed",
			"session_id", tunnel.session.id,
			"tunnel_id", tunnel.id,
			"route_id", tunnel.route.Id,
			"reason", reason,
		)
	})
}

func (m *Manager) CloseSession(session *Session, reason string) {
	m.revoke(session, reason)
}

func (m *Manager) revoke(session *Session, reason string) {
	m.mu.Lock()
	if session == nil || session.closed {
		m.mu.Unlock()
		return
	}
	session.closed = true
	session.reason = reason
	delete(m.sessions, session.keyHash)
	if session.expiryTimer != nil {
		session.expiryTimer.Stop()
	}
	if session.listener != nil {
		if session.listener.graceTimer != nil {
			session.listener.graceTimer.Stop()
		}
		session.listener.stop.Close()
	}
	for _, connector := range session.connectors {
		connector.stop.Close()
	}
	session.cancel()
	m.mu.Unlock()
	m.logger.Info("session closed", "session_id", session.id, "reason", reason)
}

func (m *Manager) Close() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	sessions := make([]*Session, 0, len(m.sessions))
	for _, session := range m.sessions {
		sessions = append(sessions, session)
	}
	m.mu.Unlock()
	for _, session := range sessions {
		m.revoke(session, "server shutting down")
	}
}

func (m *Manager) Snapshot(session *Session) *srpv1.StatusResponse {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.snapshotLocked(session)
}

func (m *Manager) SnapshotBySecret(secret string) (*srpv1.StatusResponse, error) {
	session, err := m.Lookup(secret)
	if err != nil {
		return nil, err
	}
	return m.Snapshot(session), nil
}

func (m *Manager) SessionState(session *Session) *srpv1.SessionState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sessionStateLocked(session)
}

func (m *Manager) sessionStateLocked(session *Session) *srpv1.SessionState {
	routes := make([]*srpv1.Route, 0, len(session.routes))
	for _, route := range session.routes {
		routes = append(routes, cloneRoute(route))
	}
	return &srpv1.SessionState{
		SessionId:         session.id,
		CreatedAtUnix:     session.created.Unix(),
		ExpiresAtUnix:     session.expires.Unix(),
		Routes:            routes,
		ListenerConnected: session.listener != nil && session.listener.connected,
	}
}

func (m *Manager) snapshotLocked(session *Session) *srpv1.StatusResponse {
	state := m.sessionStateLocked(session)
	connectors := make([]*srpv1.ConnectorInfo, 0, len(session.connectors))
	connectorIDs := make([]string, 0, len(session.connectors))
	for id := range session.connectors {
		connectorIDs = append(connectorIDs, id)
	}
	sort.Strings(connectorIDs)
	for _, id := range connectorIDs {
		connector := session.connectors[id]
		connectors = append(connectors, &srpv1.ConnectorInfo{
			Id:              connector.id,
			ObservedIp:      connector.ip,
			ConnectedAtUnix: connector.connectedAt.Unix(),
		})
	}
	listenerIP := ""
	if session.listener != nil {
		listenerIP = session.listener.ip
	}
	return &srpv1.StatusResponse{
		SessionId:          state.SessionId,
		CreatedAtUnix:      state.CreatedAtUnix,
		ExpiresAtUnix:      state.ExpiresAtUnix,
		Routes:             state.Routes,
		ListenerConnected:  state.ListenerConnected,
		ListenerObservedIp: listenerIP,
		Connectors:         connectors,
		ActiveTunnels:      session.activeTunnels.Load(),
		TotalTunnels:       session.totalTunnels.Load(),
		BytesToTarget:      session.bytesToTarget.Load(),
		BytesToConnector:   session.bytesToConnector.Load(),
	}
}

func (m *Manager) sessionValidLocked(session *Session) bool {
	return session != nil && !session.closed && m.sessions[session.keyHash] == session && time.Now().Before(session.expires)
}

func (m *Manager) broadcastListenerLocked(session *Session, connected bool) {
	event := &srpv1.ConnectEvent{Event: &srpv1.ConnectEvent_Listener{Listener: &srpv1.ListenerState{Connected: connected}}}
	for _, connector := range session.connectors {
		select {
		case connector.events <- event:
		default:
		}
	}
}

func cloneRoute(route *srpv1.Route) *srpv1.Route {
	if route == nil {
		return nil
	}
	return &srpv1.Route{
		Id:            route.Id,
		Protocol:      route.Protocol,
		BindAddress:   route.BindAddress,
		TargetAddress: route.TargetAddress,
	}
}

func (s *Session) Done() <-chan struct{} { return s.ctx.Done() }
func (s *Session) ID() string            { return s.id }
func (s *Session) ExpiresAt() time.Time  { return s.expires }

func (t *Tunnel) ID() string                               { return t.id }
func (t *Tunnel) Route() *srpv1.Route                      { return cloneRoute(t.route) }
func (t *Tunnel) Paired() <-chan struct{}                  { return t.paired.ch }
func (t *Tunnel) Done() <-chan struct{}                    { return t.done.ch }
func (t *Tunnel) Context() context.Context                 { return t.ctx }
func (t *Tunnel) ListenerStream() srpv1.Relay_TunnelServer { return t.listenerStream }
func (t *Tunnel) AddBytesToTarget(count uint64)            { t.session.bytesToTarget.Add(count) }
func (t *Tunnel) AddBytesToConnector(count uint64)         { t.session.bytesToConnector.Add(count) }
