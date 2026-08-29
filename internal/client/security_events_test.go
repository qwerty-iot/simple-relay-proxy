package client

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	srpv1 "github.com/qwerty-iot/simple-relay-proxy/api/srp/v1"
	"google.golang.org/grpc"
)

func TestRecordConnectorEvidenceLifecycle(t *testing.T) {
	var output bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&output, nil))
	evidence := make(map[string]connectorEvidenceState)
	connected := &srpv1.ConnectorState{
		ConnectorId: "connector-1", ObservedIp: "203.0.113.8", ConnectedAtUnix: 100,
		Connected: true, Generation: 1, ClientVersion: "v1.2.3",
	}
	recordConnectorEvidence(logger, connected, evidence)
	recordConnectorEvidence(logger, connected, evidence)
	recordConnectorEvidence(logger, &srpv1.ConnectorState{
		ConnectorId: "connector-1", ObservedIp: "203.0.113.8", Connected: false, Generation: 1,
		ClientVersion: "v1.2.3",
	}, evidence)
	recordConnectorEvidence(logger, &srpv1.ConnectorState{
		ConnectorId: "connector-1", ObservedIp: "203.0.113.9", ConnectedAtUnix: 200,
		Connected: true, Generation: 2, ClientVersion: "v1.2.4",
	}, evidence)

	text := output.String()
	for _, expected := range []string{
		"event=connector.connected", "event=connector.disconnected", "event=connector.reconnected",
		"observed_ip=203.0.113.8", "observed_ip=203.0.113.9",
		"client_version=v1.2.3", "client_version=v1.2.4",
	} {
		if !strings.Contains(text, expected) {
			t.Fatalf("security event output does not contain %q: %q", expected, text)
		}
	}
	if count := strings.Count(text, "event=connector.connected"); count != 1 {
		t.Fatalf("duplicate snapshot logged %d connected events: %q", count, text)
	}
}

func TestCanonicalTCPPeer(t *testing.T) {
	ip, port := canonicalTCPPeer(&net.TCPAddr{IP: net.ParseIP("::ffff:192.0.2.10"), Port: 54321})
	if ip != "192.0.2.10" || port != 54321 {
		t.Fatalf("canonicalTCPPeer() = %q, %d", ip, port)
	}
}

func TestAcceptRouteLogsCanonicalLocalPeer(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	binding := boundRoute{
		route:    &srpv1.Route{Id: "route-1", Protocol: srpv1.Protocol_PROTOCOL_TCP},
		listener: listener,
	}
	output := newCaptureWriter("event=local_peer.accepted")
	logger := slog.New(slog.NewTextHandler(output, nil))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		acceptRoute(ctx, &failingRelayClient{}, "not-logged", "connector-1", binding, logger)
		close(done)
	}()
	connection, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-output.ready:
	case <-time.After(time.Second):
		t.Fatal("local peer acceptance was not logged")
	}
	cancel()
	_ = connection.Close()
	_ = listener.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("accept loop did not stop")
	}
	text := output.String()
	if !strings.Contains(text, "event=local_peer.accepted") || !strings.Contains(text, "peer_ip=127.0.0.1") || strings.Contains(text, "not-logged") {
		t.Fatalf("local peer security log = %q", text)
	}
}

func TestListenerAuditGapEventIsStableAndDoesNotLogServerError(t *testing.T) {
	var output bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&output, nil))
	logListenerAuditGap(logger, errors.New("sensitive server-controlled detail"), time.Second)
	text := output.String()
	if !strings.Contains(text, "event=listener.control.audit_gap") || !strings.Contains(text, "grpc_code=Unknown") {
		t.Fatalf("audit-gap event = %q", text)
	}
	if strings.Contains(text, "sensitive server-controlled detail") {
		t.Fatalf("audit-gap event logged a raw server error: %q", text)
	}
}

type failingRelayClient struct {
	srpv1.RelayClient
}

func (*failingRelayClient) Tunnel(context.Context, ...grpc.CallOption) (grpc.BidiStreamingClient[srpv1.TunnelFrame, srpv1.TunnelFrame], error) {
	return nil, errors.New("test tunnel rejected")
}
