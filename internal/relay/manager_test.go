package relay

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	srpv1 "github.com/qwerty-iot/simple-relay-proxy/api/srp/v1"
	"google.golang.org/grpc"
)

func testManager(t *testing.T) *Manager {
	t.Helper()
	return testManagerWithConfig(t, baseTestManagerConfig(), nil)
}

func baseTestManagerConfig() ManagerConfig {
	return ManagerConfig{
		DefaultLifetime:   500 * time.Millisecond,
		MinLifetime:       10 * time.Millisecond,
		MaxLifetime:       2 * time.Second,
		ReconnectGrace:    50 * time.Millisecond,
		TunnelOpenTimeout: 100 * time.Millisecond,
		Limits: Limits{
			MaxSessions:             4,
			MaxRoutesPerSession:     2,
			MaxConnectorsPerSession: 2,
			MaxTunnelsPerSession:    2,
			MaxGlobalTunnels:        3,
		},
	}
}

func testManagerWithConfig(t *testing.T, config ManagerConfig, logger *slog.Logger) *Manager {
	t.Helper()
	manager, err := NewManager(config, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(manager.Close)
	return manager
}

func testRoutes() []*srpv1.Route {
	return []*srpv1.Route{{Protocol: srpv1.Protocol_PROTOCOL_TCP, BindAddress: "127.0.0.1:9443", TargetAddress: "10.0.0.1:443"}}
}

func TestSessionStoresOnlyConnectionKeyHash(t *testing.T) {
	t.Parallel()
	manager := testManager(t)
	secret, session, err := manager.CreateSession(testRoutes(), 500*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(secret, "srp_") || len(secret) < 40 {
		t.Fatalf("unexpected secret format %q", secret)
	}
	if session.keyHash != HashKey(secret) {
		t.Fatal("stored key hash does not match generated secret")
	}
	if strings.Contains(fmt.Sprintf("%#v", session), secret) {
		t.Fatal("session retained the raw Connection Key")
	}
	if _, err := manager.Lookup(secret); err != nil {
		t.Fatalf("Lookup() error = %v", err)
	}
	if _, err := manager.Lookup(secret + "x"); !errors.Is(err, ErrInvalidSession) {
		t.Fatalf("Lookup(invalid) error = %v", err)
	}
}

func TestListenerReconnectGraceAndRevocation(t *testing.T) {
	t.Parallel()
	manager := testManager(t)
	secret, session, err := manager.CreateSession(testRoutes(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	first, err := manager.AttachListener(session, "listener-one", "192.0.2.10")
	if err != nil {
		t.Fatal(err)
	}
	connector, err := manager.AttachConnector(session, "connector-one", "192.0.2.20")
	if err != nil {
		t.Fatal(err)
	}
	manager.DetachListener(session, "listener-one", first.Generation)
	if manager.Snapshot(session).GetListenerConnected() {
		t.Fatal("listener remained connected after detach")
	}
	time.Sleep(15 * time.Millisecond)
	second, err := manager.AttachListener(session, "listener-one", "192.0.2.11")
	if err != nil {
		t.Fatalf("reattach during grace: %v", err)
	}
	status := manager.Snapshot(session)
	if !status.GetListenerConnected() || status.GetListenerObservedIp() != "192.0.2.11" || len(status.GetConnectors()) != 1 {
		t.Fatalf("unexpected status after reconnect: %#v", status)
	}
	manager.DetachConnector(session, "connector-one", connector.Generation)
	manager.DetachListener(session, "listener-one", second.Generation)
	eventually(t, 500*time.Millisecond, func() bool {
		_, lookupErr := manager.Lookup(secret)
		return errors.Is(lookupErr, ErrInvalidSession)
	})
}

func TestAgentVersionsAreIncludedInSnapshots(t *testing.T) {
	t.Parallel()
	manager := testManager(t)
	_, session, err := manager.CreateSession(testRoutes(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := manager.AttachListener(session, "listener", "192.0.2.10", "  v1.2.3  ")
	if err != nil {
		t.Fatal(err)
	}
	if listener.ClientVersion != "v1.2.3" {
		t.Fatalf("listener version = %q", listener.ClientVersion)
	}
	connector, err := manager.AttachConnector(session, "connector-1", "192.0.2.20", "v1.2.4")
	if err != nil {
		t.Fatal(err)
	}
	if connector.ClientVersion != "v1.2.4" {
		t.Fatalf("connector version = %q", connector.ClientVersion)
	}
	if _, err := manager.AttachConnector(session, "connector-2", "192.0.2.21"); err != nil {
		t.Fatal(err)
	}
	status := manager.Snapshot(session)
	if status.GetListenerVersion() != "v1.2.3" || len(status.GetConnectors()) != 2 {
		t.Fatalf("agent versions missing from status: %#v", status)
	}
	if status.GetConnectors()[0].GetClientVersion() != "v1.2.4" || status.GetConnectors()[1].GetClientVersion() != "unknown" {
		t.Fatalf("connector versions = %#v", status.GetConnectors())
	}
}

func TestDifferentListenerCannotReplaceActiveListener(t *testing.T) {
	t.Parallel()
	manager := testManager(t)
	_, session, err := manager.CreateSession(testRoutes(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.AttachListener(session, "listener-one", "192.0.2.1"); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.AttachListener(session, "listener-two", "192.0.2.2"); !errors.Is(err, ErrListenerExists) {
		t.Fatalf("AttachListener(second) error = %v", err)
	}
}

func TestSessionExpiration(t *testing.T) {
	t.Parallel()
	manager := testManager(t)
	secret, session, err := manager.CreateSession(testRoutes(), 30*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, 500*time.Millisecond, func() bool {
		select {
		case <-session.Done():
			_, lookupErr := manager.Lookup(secret)
			return errors.Is(lookupErr, ErrInvalidSession)
		default:
			return false
		}
	})
}

func TestLimitsAndTunnelAccounting(t *testing.T) {
	t.Parallel()
	manager := testManager(t)
	_, session, err := manager.CreateSession(testRoutes(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := manager.AttachListener(session, "listener", "192.0.2.1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.AttachConnector(session, "connector-1", "192.0.2.2"); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.AttachConnector(session, "connector-2", "192.0.2.3"); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.AttachConnector(session, "connector-3", "192.0.2.4"); !errors.Is(err, ErrConnectorLimit) {
		t.Fatalf("AttachConnector(over limit) error = %v", err)
	}
	tunnel, err := manager.BeginTunnel(session, "connector-1", "route-1")
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.After(time.Second)
	for {
		select {
		case event := <-listener.Events:
			if event.GetTunnel() == nil {
				continue
			}
			if event.GetTunnel().GetTunnelId() != tunnel.ID() {
				t.Fatalf("tunnel event ID = %q, want %q", event.GetTunnel().GetTunnelId(), tunnel.ID())
			}
			goto tunnelEventReceived
		case <-deadline:
			t.Fatal("timed out waiting for tunnel event")
		}
	}

tunnelEventReceived:
	if err := tunnel.RecordBytesToTarget(100); err != nil {
		t.Fatal(err)
	}
	if err := tunnel.RecordBytesToConnector(50); err != nil {
		t.Fatal(err)
	}
	manager.FinishTunnel(tunnel, "test complete")
	status := manager.Snapshot(session)
	if status.GetActiveTunnels() != 0 || status.GetTotalTunnels() != 1 || status.GetBytesToTarget() != 100 || status.GetBytesToConnector() != 50 {
		t.Fatalf("unexpected tunnel counters: %#v", status)
	}
}

func TestCreateSessionValidation(t *testing.T) {
	t.Parallel()
	manager := testManager(t)
	if _, _, err := manager.CreateSession(testRoutes(), time.Millisecond); err == nil || !strings.Contains(err.Error(), "between") {
		t.Fatalf("short lifetime error = %v", err)
	}
	if _, _, err := manager.CreateSession([]*srpv1.Route{{Protocol: srpv1.Protocol_PROTOCOL_UDP, BindAddress: ":9443", TargetAddress: "10.0.0.1:443"}}, time.Second); err == nil || !strings.Contains(err.Error(), "only TCP") {
		t.Fatalf("UDP route error = %v", err)
	}
	tooMany := append(testRoutes(),
		&srpv1.Route{Protocol: srpv1.Protocol_PROTOCOL_TCP, BindAddress: "127.0.0.1:9444", TargetAddress: "10.0.0.2:443"},
		&srpv1.Route{Protocol: srpv1.Protocol_PROTOCOL_TCP, BindAddress: "127.0.0.1:9445", TargetAddress: "10.0.0.3:443"},
	)
	if _, _, err := manager.CreateSession(tooMany, time.Second); !errors.Is(err, ErrRouteLimit) {
		t.Fatalf("route limit error = %v", err)
	}
}

func TestCreateSessionSourceRateLimitAfterValidation(t *testing.T) {
	config := baseTestManagerConfig()
	config.SessionCreateLimitPerSource = 2
	config.SessionCreateWindow = 40 * time.Millisecond
	config.SourceBlockDuration = time.Second
	manager := testManagerWithConfig(t, config, nil)

	invalid := []*srpv1.Route{{Protocol: srpv1.Protocol_PROTOCOL_UDP, BindAddress: ":9443", TargetAddress: "10.0.0.1:443"}}
	for range 3 {
		if _, _, err := manager.CreateSessionFromSource(invalid, time.Second, "::ffff:192.0.2.10"); err == nil {
			t.Fatal("invalid route unexpectedly succeeded")
		}
	}
	for range 2 {
		if _, _, err := manager.CreateSessionFromSource(testRoutes(), time.Second, "192.0.2.10"); err != nil {
			t.Fatalf("valid session creation error = %v", err)
		}
	}
	if _, _, err := manager.CreateSessionFromSource(testRoutes(), time.Second, "192.0.2.10"); !errors.Is(err, ErrSourceRateLimit) {
		t.Fatalf("third valid attempt error = %v, want rate limit", err)
	}
	if _, _, err := manager.CreateSessionFromSource(testRoutes(), time.Second, "192.0.2.11"); err != nil {
		t.Fatalf("independent source error = %v", err)
	}
	time.Sleep(45 * time.Millisecond)
	if _, _, err := manager.CreateSessionFromSource(testRoutes(), time.Second, "192.0.2.10"); err != nil {
		t.Fatalf("source remained limited after window: %v", err)
	}
}

func TestSessionQuotaIsAggregateAndBlocksOnlyCreatorAndListener(t *testing.T) {
	config := baseTestManagerConfig()
	config.SessionCreateLimitPerSource = 100
	config.SessionCreateWindow = time.Minute
	config.SessionByteLimit = 100
	config.SourceBlockDuration = 40 * time.Millisecond
	config.Limits.MaxSessions = 10
	var logs bytes.Buffer
	manager := testManagerWithConfig(t, config, slog.New(slog.NewTextHandler(&logs, nil)))

	secret, session, err := manager.CreateSessionFromSource(testRoutes(), time.Second, "192.0.2.1")
	if err != nil {
		t.Fatal(err)
	}
	unrelatedSecret, _, err := manager.CreateSessionFromSource(testRoutes(), time.Second, "192.0.2.1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.AttachListener(session, "listener", "192.0.2.2"); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.AttachConnector(session, "connector", "192.0.2.3"); err != nil {
		t.Fatal(err)
	}
	tunnel, err := manager.BeginTunnel(session, "connector", "route-1")
	if err != nil {
		t.Fatal(err)
	}

	errorsFound := make(chan error, 100)
	var group sync.WaitGroup
	for index := range 100 {
		group.Add(1)
		go func(toTarget bool) {
			defer group.Done()
			var recordErr error
			if toTarget {
				recordErr = tunnel.RecordBytesToTarget(1)
			} else {
				recordErr = tunnel.RecordBytesToConnector(1)
			}
			if recordErr != nil {
				errorsFound <- recordErr
			}
		}(index%2 == 0)
	}
	group.Wait()
	close(errorsFound)
	for recordErr := range errorsFound {
		t.Fatalf("frame at exact byte boundary was rejected: %v", recordErr)
	}
	status := manager.Snapshot(session)
	if status.GetBytesTotal() != 100 || status.GetBytesToTarget()+status.GetBytesToConnector() != 100 || status.GetMaxBytesPerSession() != 100 {
		t.Fatalf("unexpected aggregate counters: %#v", status)
	}

	quotaErrors := make(chan error, 2)
	for range 2 {
		go func() { quotaErrors <- tunnel.RecordBytesToTarget(1) }()
	}
	for range 2 {
		if quotaErr := <-quotaErrors; !errors.Is(quotaErr, ErrSessionByteLimit) {
			t.Fatalf("over-limit frame error = %v", quotaErr)
		}
	}
	if _, lookupErr := manager.Lookup(secret); !errors.Is(lookupErr, ErrInvalidSession) {
		t.Fatalf("quota violation did not revoke session: %v", lookupErr)
	}
	if _, lookupErr := manager.Lookup(unrelatedSecret); lookupErr != nil {
		t.Fatalf("quota violation revoked an unrelated existing session: %v", lookupErr)
	}
	if count := strings.Count(logs.String(), "event=session.quota.exceeded"); count != 1 {
		t.Fatalf("quota event count = %d, logs = %q", count, logs.String())
	}
	for _, blockedIP := range []string{"192.0.2.1", "192.0.2.2"} {
		if _, _, createErr := manager.CreateSessionFromSource(testRoutes(), time.Second, blockedIP); !errors.Is(createErr, ErrSourceBlocked) {
			t.Fatalf("source %s was not blocked: %v", blockedIP, createErr)
		}
	}
	if _, _, createErr := manager.CreateSessionFromSource(testRoutes(), time.Second, "192.0.2.3"); createErr != nil {
		t.Fatalf("connector source was incorrectly blocked: %v", createErr)
	}
	time.Sleep(45 * time.Millisecond)
	if _, _, createErr := manager.CreateSessionFromSource(testRoutes(), time.Second, "192.0.2.1"); createErr != nil {
		t.Fatalf("creator source remained blocked after cooldown: %v", createErr)
	}
}

func TestListenerActivationExpiryCancellationAndAtomicBoundary(t *testing.T) {
	config := baseTestManagerConfig()
	config.ListenerActivationTimeout = 20 * time.Millisecond
	config.ReconnectGrace = time.Hour
	manager := testManagerWithConfig(t, config, nil)

	expiredSecret, expired, err := manager.CreateSession(testRoutes(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if manager.SessionState(expired).GetActivationDeadlineUnix() == 0 {
		t.Fatal("activation deadline was not exposed")
	}
	eventually(t, time.Second, func() bool {
		_, lookupErr := manager.Lookup(expiredSecret)
		return errors.Is(lookupErr, ErrInvalidSession)
	})

	activeSecret, active, err := manager.CreateSession(testRoutes(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.AttachListener(active, "listener", "192.0.2.10"); err != nil {
		t.Fatal(err)
	}
	if manager.SessionState(active).GetActivationDeadlineUnix() != 0 {
		t.Fatal("activation deadline remained active after first listener attachment")
	}
	time.Sleep(30 * time.Millisecond)
	if _, err := manager.Lookup(activeSecret); err != nil {
		t.Fatalf("first listener attachment did not cancel activation expiry: %v", err)
	}

	for index := range 100 {
		secret, session, createErr := manager.CreateSession(testRoutes(), time.Second)
		if createErr != nil {
			t.Fatal(createErr)
		}
		attached := make(chan error, 1)
		start := make(chan struct{})
		go func(id int) {
			<-start
			_, attachErr := manager.AttachListener(session, fmt.Sprintf("race-listener-%d", id), "192.0.2.20")
			attached <- attachErr
		}(index)
		go func() {
			<-start
			manager.expireUnactivatedSession(session)
		}()
		close(start)
		if attachErr := <-attached; attachErr == nil {
			if _, lookupErr := manager.Lookup(secret); lookupErr != nil {
				t.Fatalf("successful activation attach was revoked at boundary: %v", lookupErr)
			}
			manager.CloseSession(session, "test cleanup")
		}
	}
}

func TestReconnectGraceExpiryIsAtomicWithReattach(t *testing.T) {
	config := baseTestManagerConfig()
	config.ReconnectGrace = time.Hour
	manager := testManagerWithConfig(t, config, nil)
	for index := range 100 {
		secret, session, err := manager.CreateSession(testRoutes(), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		listenerID := fmt.Sprintf("listener-%d", index)
		first, err := manager.AttachListener(session, listenerID, "192.0.2.10")
		if err != nil {
			t.Fatal(err)
		}
		manager.DetachListener(session, listenerID, first.Generation)
		manager.mu.RLock()
		presence := session.listener
		manager.mu.RUnlock()

		attached := make(chan error, 1)
		start := make(chan struct{})
		go func() {
			<-start
			_, attachErr := manager.AttachListener(session, listenerID, "192.0.2.11")
			attached <- attachErr
		}()
		go func() {
			<-start
			manager.expireDisconnectedListener(session, presence, first.Generation)
		}()
		close(start)
		if attachErr := <-attached; attachErr == nil {
			if _, lookupErr := manager.Lookup(secret); lookupErr != nil {
				t.Fatalf("successful reconnect was revoked at grace boundary: %v", lookupErr)
			}
			manager.CloseSession(session, "test cleanup")
		}
	}
}

func TestTunnelIdleTimeoutResetsOnPayload(t *testing.T) {
	config := baseTestManagerConfig()
	config.TunnelIdleTimeout = 40 * time.Millisecond
	manager := testManagerWithConfig(t, config, nil)
	_, session, err := manager.CreateSession(testRoutes(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.AttachListener(session, "listener", "192.0.2.1"); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.AttachConnector(session, "connector", "192.0.2.2"); err != nil {
		t.Fatal(err)
	}
	tunnel, err := manager.BeginTunnel(session, "connector", "route-1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.AttachTunnelListener(session, tunnel.ID(), "listener", &stubTunnelServer{}); err != nil {
		t.Fatal(err)
	}
	tunnel.startIdleTimer()
	time.Sleep(25 * time.Millisecond)
	if err := tunnel.RecordBytesToTarget(1); err != nil {
		t.Fatal(err)
	}
	select {
	case <-tunnel.Done():
		t.Fatal("tunnel idled before the payload-reset deadline")
	case <-time.After(25 * time.Millisecond):
	}
	eventually(t, time.Second, func() bool {
		select {
		case <-tunnel.Done():
			return true
		default:
			return false
		}
	})
}

func TestListenerReceivesConnectorSnapshotsAndLifecycle(t *testing.T) {
	manager := testManager(t)
	_, session, err := manager.CreateSession(testRoutes(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	first, err := manager.AttachConnector(session, "connector-1", "::ffff:192.0.2.20")
	if err != nil {
		t.Fatal(err)
	}
	listener, err := manager.AttachListener(session, "listener", "192.0.2.10")
	if err != nil {
		t.Fatal(err)
	}
	assertConnectorEvent(t, listener.ConnectorEvents, "connector-1", "192.0.2.20", true, first.Generation)
	second, err := manager.AttachConnector(session, "connector-2", "192.0.2.21")
	if err != nil {
		t.Fatal(err)
	}
	assertConnectorEvent(t, listener.ConnectorEvents, "connector-2", "192.0.2.21", true, second.Generation)
	manager.DetachConnector(session, "connector-2", second.Generation)
	assertConnectorEvent(t, listener.ConnectorEvents, "connector-2", "192.0.2.21", false, second.Generation)
}

func TestConnectorChurnCannotStarveTunnelRequests(t *testing.T) {
	config := baseTestManagerConfig()
	config.Limits.MaxConnectorsPerSession = 1
	config.Limits.MaxTunnelsPerSession = 1
	manager := testManagerWithConfig(t, config, nil)
	_, session, err := manager.CreateSession(testRoutes(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.AttachConnector(session, "connector", "192.0.2.20"); err != nil {
		t.Fatal(err)
	}
	listener, err := manager.AttachListener(session, "listener", "192.0.2.10")
	if err != nil {
		t.Fatal(err)
	}
	for range 10 {
		if _, err := manager.AttachConnector(session, "connector", "192.0.2.20"); err != nil {
			t.Fatal(err)
		}
	}
	tunnel, err := manager.BeginTunnel(session, "connector", "route-1")
	if err != nil {
		t.Fatalf("connector lifecycle queue starved tunnel request: %v", err)
	}
	select {
	case event := <-listener.Events:
		if event.GetTunnel().GetTunnelId() != tunnel.ID() {
			t.Fatalf("tunnel event = %#v", event)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for reserved tunnel event")
	}
}

func TestPendingTunnelOpenReservationsAreBoundedAndReleased(t *testing.T) {
	config := baseTestManagerConfig()
	config.Limits.MaxTunnelsPerSession = 2
	config.Limits.MaxGlobalTunnels = 3
	manager := testManagerWithConfig(t, config, nil)
	_, first, err := manager.CreateSession(testRoutes(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_, second, err := manager.CreateSession(testRoutes(), time.Second)
	if err != nil {
		t.Fatal(err)
	}

	releaseFirst, err := manager.ReserveTunnelOpen(first)
	if err != nil {
		t.Fatal(err)
	}
	releaseSecond, err := manager.ReserveTunnelOpen(first)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.ReserveTunnelOpen(first); !errors.Is(err, ErrTunnelLimit) {
		t.Fatalf("per-session pending-open limit error = %v", err)
	}
	releaseOther, err := manager.ReserveTunnelOpen(second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.ReserveTunnelOpen(second); !errors.Is(err, ErrTunnelLimit) {
		t.Fatalf("global pending-open limit error = %v", err)
	}

	releaseFirst()
	releaseFirst()
	releaseReplacement, err := manager.ReserveTunnelOpen(second)
	if err != nil {
		t.Fatalf("released reservation did not restore capacity: %v", err)
	}
	releaseSecond()
	releaseOther()
	releaseReplacement()
	if manager.pendingGlobalTunnelOpens != 0 || first.pendingTunnelOpens != 0 || second.pendingTunnelOpens != 0 {
		t.Fatalf("pending reservations leaked: global=%d first=%d second=%d",
			manager.pendingGlobalTunnelOpens, first.pendingTunnelOpens, second.pendingTunnelOpens)
	}
}

type stubTunnelServer struct{ grpc.ServerStream }

func (*stubTunnelServer) Send(*srpv1.TunnelFrame) error     { return nil }
func (*stubTunnelServer) Recv() (*srpv1.TunnelFrame, error) { return nil, errors.New("unused") }

func assertConnectorEvent(t *testing.T, events <-chan *srpv1.ListenerEvent, id, ip string, connected bool, generation uint64) {
	t.Helper()
	select {
	case event := <-events:
		state := event.GetConnector()
		if state.GetConnectorId() != id || state.GetObservedIp() != ip || state.GetConnected() != connected || state.GetGeneration() != generation {
			t.Fatalf("connector event = %#v", state)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for connector event")
	}
}

func eventually(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition was not satisfied before timeout")
}
