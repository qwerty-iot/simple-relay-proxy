package client

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	srpv1 "github.com/qwerty-iot/simple-relay-proxy/api/srp/v1"
	clientconfig "github.com/qwerty-iot/simple-relay-proxy/internal/config"
	"github.com/qwerty-iot/simple-relay-proxy/internal/relay"
	"github.com/qwerty-iot/simple-relay-proxy/internal/version"
	"google.golang.org/grpc"
)

func TestEndToEndTCPRelayAndHalfClose(t *testing.T) {
	relayAddress, manager, stopRelay := startPlaintextRelay(t, "enroll-test")
	defer stopRelay()
	targetAddress, stopTarget := startHalfCloseEchoServer(t)
	defer stopTarget()
	bindAddress := unusedTCPAddress(t)
	failingBindAddress := unusedTCPAddress(t)
	unavailableTarget := unusedTCPAddress(t)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	listenerContext, cancelListener := context.WithCancel(context.Background())
	listenerOutput := newCaptureWriter("Connection Key:")
	listenerErrors := make(chan error, 1)
	go func() {
		listenerErrors <- RunListener(listenerContext, ListenerOptions{
			Server:    relayAddress,
			Transport: TransportConfig{Plaintext: true},
			Routes: []clientconfig.Route{
				{Protocol: "tcp", Bind: bindAddress, Target: targetAddress},
				{Protocol: "tcp", Bind: failingBindAddress, Target: unavailableTarget},
			},
			Lifetime:      time.Minute,
			EnrollmentKey: "enroll-test",
			Output:        listenerOutput,
			Logger:        logger,
		})
	}()
	select {
	case <-listenerOutput.ready:
	case err := <-listenerErrors:
		t.Fatalf("listener exited before returning a key: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for Connection Key")
	}
	match := regexp.MustCompile(`Connection Key: (srp_[A-Za-z0-9_-]+)`).FindStringSubmatch(listenerOutput.String())
	if len(match) != 2 {
		t.Fatalf("could not parse Connection Key from %q", listenerOutput.String())
	}
	secret := match[1]
	eventuallyClient(t, 5*time.Second, func() bool {
		statusResponse, err := manager.SnapshotBySecret(secret)
		return err == nil && statusResponse.GetListenerConnected() && statusResponse.GetListenerVersion() == version.Version
	})

	connectorContext, cancelConnector := context.WithCancel(context.Background())
	connectorOutput := newCaptureWriter("Listening:")
	connectorErrors := make(chan error, 1)
	go func() {
		connectorErrors <- RunConnector(connectorContext, ConnectorOptions{
			Server:    relayAddress,
			Secret:    secret,
			Transport: TransportConfig{Plaintext: true},
			Output:    connectorOutput,
			Logger:    logger,
		})
	}()
	select {
	case <-connectorOutput.ready:
	case err := <-connectorErrors:
		t.Fatalf("connector exited before binding routes: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for connector binding")
	}

	connection, err := net.DialTimeout("tcp", bindAddress, 5*time.Second)
	if err != nil {
		t.Fatalf("dial connect-side port: %v", err)
	}
	tcpConnection := connection.(*net.TCPConn)
	payload := []byte("half-close relay payload")
	if _, err := tcpConnection.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := tcpConnection.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	received, err := io.ReadAll(tcpConnection)
	_ = tcpConnection.Close()
	if err != nil {
		t.Fatalf("read echoed payload: %v", err)
	}
	if !bytes.Equal(received, payload) {
		t.Fatalf("echoed payload = %q, want %q", received, payload)
	}
	failingConnection, err := net.DialTimeout("tcp", failingBindAddress, 5*time.Second)
	if err != nil {
		t.Fatalf("dial failing route's connect-side port: %v", err)
	}
	_ = failingConnection.SetReadDeadline(time.Now().Add(5 * time.Second))
	buffer := make([]byte, 1)
	if count, readErr := failingConnection.Read(buffer); count != 0 || readErr == nil {
		t.Fatalf("unavailable target read = %d, %v; want a closed connection", count, readErr)
	}
	_ = failingConnection.Close()

	eventuallyClient(t, 5*time.Second, func() bool {
		statusResponse, err := GetStatus(context.Background(), relayAddress, secret, TransportConfig{Plaintext: true})
		return err == nil && statusResponse.GetTotalTunnels() == 2 &&
			statusResponse.GetActiveTunnels() == 0 &&
			len(statusResponse.GetConnectors()) == 1 && statusResponse.GetConnectors()[0].GetClientVersion() == version.Version &&
			statusResponse.GetBytesToTarget() == uint64(len(payload)) &&
			statusResponse.GetBytesToConnector() == uint64(len(payload))
	})

	cancelConnector()
	select {
	case err := <-connectorErrors:
		if err != nil {
			t.Fatalf("connector shutdown error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("connector did not stop")
	}
	cancelListener()
	select {
	case err := <-listenerErrors:
		if err != nil {
			t.Fatalf("listener shutdown error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("listener did not stop")
	}
	eventuallyClient(t, 5*time.Second, func() bool {
		_, err := manager.SnapshotBySecret(secret)
		return err != nil
	})
}

func startPlaintextRelay(t *testing.T, enrollmentKey string) (string, *relay.Manager, func()) {
	t.Helper()
	config := relay.DefaultManagerConfig()
	config.MinLifetime = time.Second
	config.DefaultLifetime = time.Minute
	config.MaxLifetime = 2 * time.Minute
	config.ReconnectGrace = 500 * time.Millisecond
	config.TunnelOpenTimeout = 2 * time.Second
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	manager, err := relay.NewManager(config, logger)
	if err != nil {
		t.Fatal(err)
	}
	grpcServer := grpc.NewServer()
	srpv1.RegisterRelayServer(grpcServer, relay.NewGRPCServer(manager, logger, enrollmentKey))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = grpcServer.Serve(listener) }()
	stop := func() {
		grpcServer.Stop()
		manager.Close()
		_ = listener.Close()
	}
	return listener.Addr().String(), manager, stop
}

func startHalfCloseEchoServer(t *testing.T) (string, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var connections sync.WaitGroup
	go func() {
		for {
			connection, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			connections.Add(1)
			go func() {
				defer connections.Done()
				defer connection.Close()
				data, readErr := io.ReadAll(connection)
				if readErr == nil {
					_, _ = connection.Write(data)
					if tcpConnection, ok := connection.(*net.TCPConn); ok {
						_ = tcpConnection.CloseWrite()
					}
				}
			}()
		}
	}()
	stop := func() {
		_ = listener.Close()
		done := make(chan struct{})
		go func() { connections.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Log("echo connections did not all close before cleanup")
		}
	}
	return listener.Addr().String(), stop
}

func unusedTCPAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	return address
}

type captureWriter struct {
	mu     sync.Mutex
	buffer strings.Builder
	needle string
	ready  chan struct{}
	once   sync.Once
}

func newCaptureWriter(needle string) *captureWriter {
	return &captureWriter{needle: needle, ready: make(chan struct{})}
}

func (w *captureWriter) Write(value []byte) (int, error) {
	w.mu.Lock()
	_, _ = w.buffer.Write(value)
	matched := strings.Contains(w.buffer.String(), w.needle)
	w.mu.Unlock()
	if matched {
		w.once.Do(func() { close(w.ready) })
	}
	return len(value), nil
}

func (w *captureWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buffer.String()
}

func eventuallyClient(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var attempts int
	for time.Now().Before(deadline) {
		attempts++
		if condition() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal(fmt.Sprintf("condition was not satisfied after %d attempts", attempts))
}
