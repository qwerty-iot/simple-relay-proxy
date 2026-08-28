package relay

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	srpv1 "github.com/qwerty-iot/simple-relay-proxy/api/srp/v1"
)

func testManager(t *testing.T) *Manager {
	t.Helper()
	manager, err := NewManager(ManagerConfig{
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
	}, nil)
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
	select {
	case event := <-listener.Events:
		if event.GetTunnel().GetTunnelId() != tunnel.ID() {
			t.Fatalf("tunnel event ID = %q, want %q", event.GetTunnel().GetTunnelId(), tunnel.ID())
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for tunnel event")
	}
	tunnel.AddBytesToTarget(100)
	tunnel.AddBytesToConnector(50)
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
