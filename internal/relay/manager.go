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
	"strings"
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
	ErrSessionByteLimit    = errors.New("session transfer quota exceeded")
)

type Limits struct {
	MaxSessions             int
	MaxRoutesPerSession     int
	MaxConnectorsPerSession int
	MaxTunnelsPerSession    int
	MaxGlobalTunnels        int
}

type ManagerConfig struct {
	DefaultLifetime             time.Duration
	MinLifetime                 time.Duration
	MaxLifetime                 time.Duration
	ReconnectGrace              time.Duration
	TunnelOpenTimeout           time.Duration
	ListenerActivationTimeout   time.Duration
	TunnelIdleTimeout           time.Duration
	SessionCreateLimitPerSource int
	SessionCreateWindow         time.Duration
	SessionByteLimit            uint64
	SourceBlockDuration         time.Duration
	MaxSourceRecords            int
	Limits                      Limits
}

func DefaultManagerConfig() ManagerConfig {
	return ManagerConfig{
		DefaultLifetime:             4 * time.Hour,
		MinLifetime:                 time.Minute,
		MaxLifetime:                 24 * time.Hour,
		ReconnectGrace:              30 * time.Second,
		TunnelOpenTimeout:           15 * time.Second,
		ListenerActivationTimeout:   5 * time.Minute,
		TunnelIdleTimeout:           30 * time.Minute,
		SessionCreateLimitPerSource: 5,
		SessionCreateWindow:         time.Minute,
		SessionByteLimit:            10 * 1024 * 1024 * 1024,
		SourceBlockDuration:         time.Hour,
		MaxSourceRecords:            65_536,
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
	if c.MinLifetime <= 0 || c.MaxLifetime <= 0 || c.ReconnectGrace < 0 || c.TunnelOpenTimeout <= 0 ||
		c.ListenerActivationTimeout < 0 || c.TunnelIdleTimeout < 0 || c.SessionCreateWindow < 0 ||
		c.SourceBlockDuration < 0 || c.SessionCreateLimitPerSource < 0 {
		return errors.New("duration settings are invalid")
	}
	if c.SessionCreateLimitPerSource > 0 && c.SessionCreateWindow == 0 {
		return errors.New("session creation window must be positive when rate limiting is enabled")
	}
	if c.MaxSourceRecords <= 0 {
		return errors.New("maximum source records must be greater than zero")
	}
	if c.Limits.MaxSessions <= 0 || c.Limits.MaxRoutesPerSession <= 0 ||
		c.Limits.MaxConnectorsPerSession <= 0 || c.Limits.MaxTunnelsPerSession <= 0 ||
		c.Limits.MaxGlobalTunnels <= 0 {
		return errors.New("all limits must be greater than zero")
	}
	return nil
}

type Manager struct {
	mu                       sync.RWMutex
	config                   ManagerConfig
	logger                   *slog.Logger
	sourceGuard              *sourceGuard
	sessions                 map[[32]byte]*Session
	activeGlobalTunnels      int
	pendingGlobalTunnelOpens int
	closed                   bool
}

type Session struct {
	manager *Manager

	keyHash   [32]byte
	id        string
	created   time.Time
	expires   time.Time
	creatorIP string
	routes    []*srpv1.Route
	routeByID map[string]*srpv1.Route

	ctx    context.Context
	cancel context.CancelFunc
	closed bool
	reason string

	expiryTimer         *time.Timer
	activationTimer     *time.Timer
	activationDeadline  time.Time
	activated           bool
	listener            *listenerPresence
	connectors          map[string]*connectorPresence
	connectorGeneration uint64
	tunnels             map[string]*Tunnel
	pendingTunnelOpens  int

	activeTunnels    atomic.Uint64
	totalTunnels     atomic.Uint64
	bytesToTarget    atomic.Uint64
	bytesToConnector atomic.Uint64
	bytesTotal       atomic.Uint64
	quotaOnce        sync.Once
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
	id              string
	ip              string
	version         string
	generation      uint64
	connected       bool
	tunnelEvents    chan *srpv1.ListenerEvent
	connectorEvents chan *srpv1.ListenerEvent
	stop            closeSignal
	graceTimer      *time.Timer
}

type connectorPresence struct {
	id          string
	ip          string
	version     string
	connectedAt time.Time
	generation  uint64
	events      chan *srpv1.ConnectEvent
	stop        closeSignal
}

type ListenerSubscription struct {
	Session         *Session
	Events          <-chan *srpv1.ListenerEvent
	ConnectorEvents <-chan *srpv1.ListenerEvent
	Stopped         <-chan struct{}
	Generation      uint64
	ClientVersion   string
}

type ConnectorSubscription struct {
	Session       *Session
	Events        <-chan *srpv1.ConnectEvent
	Stopped       <-chan struct{}
	Generation    uint64
	ClientVersion string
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
	idle   sync.Once

	lastActivity atomic.Int64

	listenerStream srpv1.Relay_TunnelServer
}

func NewManager(config ManagerConfig, logger *slog.Logger) (*Manager, error) {
	if config.MaxSourceRecords == 0 {
		config.MaxSourceRecords = DefaultManagerConfig().MaxSourceRecords
	}
	if err := config.validate(); err != nil {
		return nil, err
	}
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(discardWriter{}, nil))
	}
	guard, err := newSourceGuard(
		config.SessionCreateLimitPerSource,
		config.SessionCreateWindow,
		config.SourceBlockDuration,
		config.MaxSourceRecords,
	)
	if err != nil {
		return nil, err
	}
	return &Manager{
		config:      config,
		logger:      logger,
		sourceGuard: guard,
		sessions:    make(map[[32]byte]*Session),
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
	return m.CreateSessionFromSource(routes, lifetime, "")
}

func (m *Manager) CreateSessionFromSource(routes []*srpv1.Route, lifetime time.Duration, sourceIP string) (string, *Session, error) {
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
	if sourceIP != "" {
		canonical, err := canonicalSourceIP(sourceIP)
		if err != nil {
			return "", nil, err
		}
		sourceIP = canonical.String()
		if err := m.sourceGuard.allowCreate(sourceIP); err != nil {
			return "", nil, err
		}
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
		creatorIP:  sourceIP,
		routes:     normalized,
		routeByID:  make(map[string]*srpv1.Route, len(normalized)),
		ctx:        ctx,
		cancel:     cancel,
		connectors: make(map[string]*connectorPresence),
		tunnels:    make(map[string]*Tunnel),
	}
	session.expiryTimer = time.NewTimer(lifetime)
	if m.config.ListenerActivationTimeout > 0 {
		session.activationDeadline = now.Add(m.config.ListenerActivationTimeout)
	}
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
	if !session.activationDeadline.IsZero() {
		session.activationTimer = time.AfterFunc(m.config.ListenerActivationTimeout, func() {
			m.expireUnactivatedSession(session)
		})
	}
	m.mu.Unlock()

	go func() {
		select {
		case <-session.expiryTimer.C:
			m.revoke(session, "expired")
		case <-session.ctx.Done():
		}
	}()
	m.logger.Info("session created",
		"event", "session.created",
		"session_id", session.id,
		"client_ip", sourceIP,
		"routes", len(routes),
		"expires_at", session.expires,
		"activation_deadline", session.activationDeadline,
	)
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

func (m *Manager) AttachListener(session *Session, listenerID, observedIP string, reportedVersions ...string) (*ListenerSubscription, error) {
	if listenerID == "" {
		return nil, errors.New("listener ID is required")
	}
	if observedIP != "" && observedIP != "unknown" {
		canonical, err := canonicalSourceIP(observedIP)
		if err != nil {
			return nil, err
		}
		observedIP = canonical.String()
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
	if !session.activated {
		session.activated = true
		session.activationDeadline = time.Time{}
		if session.activationTimer != nil {
			session.activationTimer.Stop()
		}
	}
	clientVersion := normalizeClientVersion(reportedVersions)
	presence := &listenerPresence{
		id:              listenerID,
		ip:              observedIP,
		version:         clientVersion,
		generation:      generation,
		connected:       true,
		tunnelEvents:    make(chan *srpv1.ListenerEvent, m.config.Limits.MaxTunnelsPerSession),
		connectorEvents: make(chan *srpv1.ListenerEvent, m.config.Limits.MaxConnectorsPerSession*4),
		stop:            newCloseSignal(),
	}
	session.listener = presence
	connectorIDs := make([]string, 0, len(session.connectors))
	for connectorID := range session.connectors {
		connectorIDs = append(connectorIDs, connectorID)
	}
	sort.Strings(connectorIDs)
	for _, connectorID := range connectorIDs {
		m.sendConnectorEventLocked(session, session.connectors[connectorID], true)
	}
	m.broadcastListenerLocked(session, true)
	m.logger.Info("listener connected",
		"event", "listener.connected",
		"session_id", session.id,
		"listener_id", boundedLogID(listenerID),
		"generation", generation,
		"observed_ip", observedIP,
		"client_version", clientVersion,
	)
	return &ListenerSubscription{
		Session: session, Events: presence.tunnelEvents, ConnectorEvents: presence.connectorEvents,
		Stopped: presence.stop.ch, Generation: generation, ClientVersion: clientVersion,
	}, nil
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
		m.expireDisconnectedListener(session, current, generation)
	})
	m.mu.Unlock()
	for _, tunnel := range tunnels {
		tunnel.cancel()
	}
	m.logger.Info("listener disconnected",
		"event", "listener.disconnected",
		"session_id", session.id,
		"listener_id", boundedLogID(listenerID),
		"generation", generation,
		"observed_ip", current.ip,
		"reconnect_grace", grace,
	)
}

func (m *Manager) expireDisconnectedListener(session *Session, listener *listenerPresence, generation uint64) {
	m.mu.Lock()
	revoked := m.sessionValidLocked(session) && session.listener == listener && !listener.connected &&
		listener.generation == generation && m.revokeLocked(session, "listener reconnect grace expired")
	m.mu.Unlock()
	if revoked {
		m.logSessionClosed(session, "listener reconnect grace expired")
	}
}

func (m *Manager) AttachConnector(session *Session, connectorID, observedIP string, reportedVersions ...string) (*ConnectorSubscription, error) {
	if connectorID == "" {
		return nil, errors.New("connector ID is required")
	}
	if observedIP != "" && observedIP != "unknown" {
		canonical, err := canonicalSourceIP(observedIP)
		if err != nil {
			return nil, err
		}
		observedIP = canonical.String()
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
	session.connectorGeneration++
	generation := session.connectorGeneration
	connectedAt := time.Now().UTC()
	reconnected := current != nil
	if current != nil {
		current.stop.Close()
	}
	clientVersion := normalizeClientVersion(reportedVersions)
	presence := &connectorPresence{
		id:          connectorID,
		ip:          observedIP,
		version:     clientVersion,
		connectedAt: connectedAt,
		generation:  generation,
		events:      make(chan *srpv1.ConnectEvent, 8),
		stop:        newCloseSignal(),
	}
	session.connectors[connectorID] = presence
	m.sendConnectorEventLocked(session, presence, true)
	eventName := "connector.connected"
	message := "connector connected"
	if reconnected {
		eventName = "connector.reconnected"
		message = "connector reconnected"
	}
	m.logger.Info(message,
		"event", eventName,
		"session_id", session.id,
		"connector_id", boundedLogID(connectorID),
		"generation", generation,
		"observed_ip", observedIP,
		"client_version", clientVersion,
	)
	return &ConnectorSubscription{
		Session: session, Events: presence.events, Stopped: presence.stop.ch,
		Generation: generation, ClientVersion: clientVersion,
	}, nil
}

func (m *Manager) DetachConnector(session *Session, connectorID string, generation uint64) {
	m.mu.Lock()
	current := session.connectors[connectorID]
	if current == nil || current.generation != generation {
		m.mu.Unlock()
		return
	}
	m.sendConnectorEventLocked(session, current, false)
	delete(session.connectors, connectorID)
	current.stop.Close()
	m.mu.Unlock()
	m.logger.Info("connector disconnected",
		"event", "connector.disconnected",
		"session_id", session.id,
		"connector_id", boundedLogID(connectorID),
		"generation", generation,
		"observed_ip", current.ip,
	)
}

// ReserveTunnelOpen bounds authenticated Tunnel RPCs while they wait for their
// first protocol frame. The pending pool is separate from active tunnels
// because listener-role RPCs attach to tunnels that are already counted as
// active before the server can inspect the first frame and learn their role.
func (m *Manager) ReserveTunnelOpen(session *Session) (func(), error) {
	m.mu.Lock()
	if !m.sessionValidLocked(session) {
		m.mu.Unlock()
		return nil, ErrInvalidSession
	}
	if session.pendingTunnelOpens >= m.config.Limits.MaxTunnelsPerSession ||
		m.pendingGlobalTunnelOpens >= m.config.Limits.MaxGlobalTunnels {
		m.mu.Unlock()
		return nil, ErrTunnelLimit
	}
	session.pendingTunnelOpens++
	m.pendingGlobalTunnelOpens++
	m.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			m.mu.Lock()
			if session.pendingTunnelOpens > 0 {
				session.pendingTunnelOpens--
			}
			if m.pendingGlobalTunnelOpens > 0 {
				m.pendingGlobalTunnelOpens--
			}
			m.mu.Unlock()
		})
	}, nil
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
	case listener.tunnelEvents <- event:
		m.logger.Info("tunnel requested",
			"event", "tunnel.requested",
			"session_id", session.id,
			"tunnel_id", tunnelID,
			"route_id", routeID,
			"connector_id", boundedLogID(connectorID),
		)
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
	if !m.sessionValidLocked(session) {
		m.mu.Unlock()
		return nil, ErrInvalidSession
	}
	if session.listener == nil || !session.listener.connected || session.listener.id != listenerID {
		m.mu.Unlock()
		return nil, ErrListenerUnavailable
	}
	tunnel := session.tunnels[tunnelID]
	if tunnel == nil {
		m.mu.Unlock()
		return nil, ErrTunnelMissing
	}
	if tunnel.listenerStream != nil {
		m.mu.Unlock()
		return nil, ErrTunnelAttached
	}
	tunnel.listenerStream = stream
	tunnel.paired.Close()
	m.mu.Unlock()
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
			"event", "tunnel.closed",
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
	revoked := m.revokeLocked(session, reason)
	m.mu.Unlock()
	if revoked {
		m.logSessionClosed(session, reason)
	}
}

func (m *Manager) revokeLocked(session *Session, reason string) bool {
	if session == nil || session.closed {
		return false
	}
	session.closed = true
	session.reason = reason
	delete(m.sessions, session.keyHash)
	if session.expiryTimer != nil {
		session.expiryTimer.Stop()
	}
	if session.activationTimer != nil {
		session.activationTimer.Stop()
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
	return true
}

func (m *Manager) expireUnactivatedSession(session *Session) {
	m.mu.Lock()
	revoked := m.sessionValidLocked(session) && !session.activated && m.revokeLocked(session, "listener activation timeout")
	m.mu.Unlock()
	if !revoked {
		return
	}
	m.logger.Warn("session activation expired",
		"event", "session.activation.expired",
		"session_id", session.id,
		"client_ip", session.creatorIP,
		"activation_deadline", session.activationDeadline,
		"reason", "listener activation timeout",
	)
	m.logSessionClosed(session, "listener activation timeout")
}

func (m *Manager) logSessionClosed(session *Session, reason string) {
	m.logger.Info("session closed", "event", "session.closed", "session_id", session.id, "reason", reason)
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
		SessionId:              session.id,
		CreatedAtUnix:          session.created.Unix(),
		ExpiresAtUnix:          session.expires.Unix(),
		Routes:                 routes,
		ListenerConnected:      session.listener != nil && session.listener.connected,
		ActivationDeadlineUnix: unixOrZero(session.activationDeadline),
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
			ClientVersion:   connector.version,
		})
	}
	listenerIP := ""
	listenerVersion := ""
	if session.listener != nil {
		listenerIP = session.listener.ip
		listenerVersion = session.listener.version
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
		BytesTotal:         session.bytesTotal.Load(),
		MaxBytesPerSession: m.config.SessionByteLimit,
		ListenerVersion:    listenerVersion,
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

func (m *Manager) sendConnectorEventLocked(session *Session, connector *connectorPresence, connected bool) {
	listener := session.listener
	if listener == nil || !listener.connected || connector == nil {
		return
	}
	event := &srpv1.ListenerEvent{Event: &srpv1.ListenerEvent_Connector{Connector: &srpv1.ConnectorState{
		ConnectorId:     connector.id,
		ObservedIp:      connector.ip,
		ConnectedAtUnix: connector.connectedAt.Unix(),
		Connected:       connected,
		Generation:      connector.generation,
		ClientVersion:   connector.version,
	}}}
	select {
	case listener.connectorEvents <- event:
	default:
		m.logger.Warn("listener security event queue is full",
			"event", "listener.event.dropped",
			"session_id", session.id,
			"listener_id", boundedLogID(listener.id),
			"connector_id", boundedLogID(connector.id),
		)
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

func normalizeClientVersion(reported []string) string {
	if len(reported) == 0 {
		return "unknown"
	}
	value := strings.TrimSpace(reported[0])
	if value == "" {
		return "unknown"
	}
	const maxVersionRunes = 128
	runes := []rune(value)
	if len(runes) > maxVersionRunes {
		value = string(runes[:maxVersionRunes])
	}
	return value
}

func unixOrZero(value time.Time) int64 {
	if value.IsZero() {
		return 0
	}
	return value.Unix()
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

func (t *Tunnel) RecordBytesToTarget(count uint64) error {
	return t.recordBytes(count, &t.session.bytesToTarget)
}

func (t *Tunnel) RecordBytesToConnector(count uint64) error {
	return t.recordBytes(count, &t.session.bytesToConnector)
}

func (t *Tunnel) recordBytes(count uint64, directional *atomic.Uint64) error {
	if count == 0 {
		return nil
	}
	limit := t.manager.config.SessionByteLimit
	if limit == 0 {
		t.session.bytesTotal.Add(count)
		directional.Add(count)
		t.touch()
		return nil
	}
	for {
		current := t.session.bytesTotal.Load()
		if current >= limit || count > limit-current {
			t.session.quotaOnce.Do(func() { t.manager.handleSessionQuotaExceeded(t.session) })
			return ErrSessionByteLimit
		}
		if t.session.bytesTotal.CompareAndSwap(current, current+count) {
			directional.Add(count)
			t.touch()
			return nil
		}
	}
}

func (m *Manager) handleSessionQuotaExceeded(session *Session) {
	m.mu.Lock()
	creatorIP := session.creatorIP
	listenerIP := ""
	if session.listener != nil {
		listenerIP = session.listener.ip
	}
	total := session.bytesTotal.Load()
	revoked := m.revokeLocked(session, "session transfer quota exceeded")
	m.mu.Unlock()

	sources := make(map[string]struct{}, 2)
	for _, sourceIP := range []string{creatorIP, listenerIP} {
		if sourceIP == "" {
			continue
		}
		sources[sourceIP] = struct{}{}
	}
	blocked := make(map[string]time.Time, len(sources))
	for sourceIP := range sources {
		if until, ok := m.sourceGuard.block(sourceIP); ok {
			blocked[sourceIP] = until
			m.logger.Warn("source cooldown started",
				"event", "source.cooldown.started",
				"client_ip", sourceIP,
				"expires_at", until,
				"reason", "session transfer quota exceeded",
			)
		} else if !until.IsZero() {
			m.logger.Warn("source cooldown table is saturated",
				"event", "source.cooldown.table_saturated",
				"client_ip", sourceIP,
				"expires_at", until,
				"reason", "session transfer quota exceeded",
			)
		}
	}
	m.logger.Warn("session transfer quota exceeded",
		"event", "session.quota.exceeded",
		"session_id", session.id,
		"bytes_total", total,
		"byte_limit", m.config.SessionByteLimit,
		"blocked_sources", len(blocked),
	)
	if revoked {
		m.logSessionClosed(session, "session transfer quota exceeded")
	}
}

func (t *Tunnel) touch() {
	t.lastActivity.Store(time.Now().UTC().UnixNano())
}

func (t *Tunnel) startIdleTimer() {
	t.idle.Do(func() {
		timeout := t.manager.config.TunnelIdleTimeout
		if timeout == 0 {
			return
		}
		t.touch()
		go func() {
			timer := time.NewTimer(timeout)
			defer timer.Stop()
			for {
				select {
				case <-timer.C:
					lastActivity := time.Unix(0, t.lastActivity.Load())
					remaining := time.Until(lastActivity.Add(timeout))
					if remaining > 0 {
						timer.Reset(remaining)
						continue
					}
					t.manager.FinishTunnel(t, "idle timeout")
					return
				case <-t.ctx.Done():
					return
				}
			}
		}()
	})
}
