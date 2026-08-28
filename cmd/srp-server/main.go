package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	srpv1 "github.com/qwerty-iot/simple-relay-proxy/api/srp/v1"
	"github.com/qwerty-iot/simple-relay-proxy/internal/relay"
	"github.com/qwerty-iot/simple-relay-proxy/internal/version"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "srp-server:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	defaults := relay.DefaultManagerConfig()
	flags := flag.NewFlagSet("srp-server", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	grpcAddress := flags.String("grpc-listen", ":7443", "gRPC listen address")
	managementAddress := flags.String("management-listen", ":8080", "private management HTTP listen address")
	tlsCert := flags.String("tls-cert", "", "TLS certificate file")
	tlsKey := flags.String("tls-key", "", "TLS private key file")
	plaintext := flags.Bool("plaintext", false, "serve plaintext h2c (only behind trusted TLS termination)")
	enrollmentKeyFile := flags.String("enrollment-key-file", "", "optional file containing the session-creation enrollment key")
	defaultLifetime := flags.Duration("default-lifetime", defaults.DefaultLifetime, "default session lifetime")
	minLifetime := flags.Duration("min-lifetime", defaults.MinLifetime, "minimum session lifetime")
	maxLifetime := flags.Duration("max-lifetime", defaults.MaxLifetime, "maximum session lifetime")
	reconnectGrace := flags.Duration("reconnect-grace", defaults.ReconnectGrace, "listener reconnect grace period")
	tunnelOpenTimeout := flags.Duration("tunnel-open-timeout", defaults.TunnelOpenTimeout, "time allowed for a listener to attach a requested tunnel")
	maxSessions := flags.Int("max-sessions", defaults.Limits.MaxSessions, "maximum active sessions")
	maxRoutes := flags.Int("max-routes-per-session", defaults.Limits.MaxRoutesPerSession, "maximum routes per session")
	maxConnectors := flags.Int("max-connectors-per-session", defaults.Limits.MaxConnectorsPerSession, "maximum connectors per session")
	maxSessionTunnels := flags.Int("max-tunnels-per-session", defaults.Limits.MaxTunnelsPerSession, "maximum active tunnels per session")
	maxGlobalTunnels := flags.Int("max-global-tunnels", defaults.Limits.MaxGlobalTunnels, "maximum active tunnels across the server")
	showVersion := flags.Bool("version", false, "print version and exit")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(flags.Args(), " "))
	}
	if *showVersion {
		fmt.Println("srp-server", version.String())
		return nil
	}
	if *plaintext {
		if *tlsCert != "" || *tlsKey != "" {
			return errors.New("--plaintext cannot be combined with --tls-cert or --tls-key")
		}
	} else if *tlsCert == "" || *tlsKey == "" {
		return errors.New("--tls-cert and --tls-key are required unless --plaintext is explicitly selected")
	}

	enrollmentKey, err := readEnrollmentKey(*enrollmentKeyFile)
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	managerConfig := relay.ManagerConfig{
		DefaultLifetime:   *defaultLifetime,
		MinLifetime:       *minLifetime,
		MaxLifetime:       *maxLifetime,
		ReconnectGrace:    *reconnectGrace,
		TunnelOpenTimeout: *tunnelOpenTimeout,
		Limits: relay.Limits{
			MaxSessions:             *maxSessions,
			MaxRoutesPerSession:     *maxRoutes,
			MaxConnectorsPerSession: *maxConnectors,
			MaxTunnelsPerSession:    *maxSessionTunnels,
			MaxGlobalTunnels:        *maxGlobalTunnels,
		},
	}
	manager, err := relay.NewManager(managerConfig, logger)
	if err != nil {
		return fmt.Errorf("configure session manager: %w", err)
	}
	defer manager.Close()

	grpcOptions := []grpc.ServerOption{
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: 2 * time.Minute, Timeout: 20 * time.Second}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}),
		grpc.MaxConcurrentStreams(uint32(*maxGlobalTunnels*2 + *maxConnectors + *maxSessions)),
		grpc.MaxRecvMsgSize(64 * 1024),
		grpc.MaxSendMsgSize(64 * 1024),
	}
	if !*plaintext {
		transportCredentials, err := credentials.NewServerTLSFromFile(*tlsCert, *tlsKey)
		if err != nil {
			return fmt.Errorf("load server TLS credentials: %w", err)
		}
		grpcOptions = append(grpcOptions, grpc.Creds(transportCredentials))
	}
	grpcServer := grpc.NewServer(grpcOptions...)
	srpv1.RegisterRelayServer(grpcServer, relay.NewGRPCServer(manager, logger, enrollmentKey))

	grpcListener, err := net.Listen("tcp", *grpcAddress)
	if err != nil {
		return fmt.Errorf("listen for gRPC clients on %s: %w", *grpcAddress, err)
	}
	defer grpcListener.Close()
	managementListener, err := net.Listen("tcp", *managementAddress)
	if err != nil {
		return fmt.Errorf("listen for management requests on %s: %w", *managementAddress, err)
	}
	defer managementListener.Close()

	var ready atomic.Bool
	httpServer := &http.Server{
		Handler:           relay.NewManagementHandler(manager, &ready),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	errChannel := make(chan error, 2)
	go func() {
		logger.Info("gRPC server listening", "address", grpcListener.Addr().String(), "tls", !*plaintext)
		if serveErr := grpcServer.Serve(grpcListener); serveErr != nil {
			errChannel <- fmt.Errorf("gRPC server: %w", serveErr)
		}
	}()
	go func() {
		logger.Info("management server listening", "address", managementListener.Addr().String())
		if serveErr := httpServer.Serve(managementListener); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errChannel <- fmt.Errorf("management server: %w", serveErr)
		}
	}()
	ready.Store(true)

	signalContext, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	var runErr error
	select {
	case <-signalContext.Done():
		logger.Info("server shutdown requested")
	case runErr = <-errChannel:
		logger.Error("server stopped unexpectedly", "error", runErr)
	}
	ready.Store(false)
	manager.Close()

	shutdownContext, cancelShutdown := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelShutdown()
	_ = httpServer.Shutdown(shutdownContext)
	grpcStopped := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(grpcStopped)
	}()
	select {
	case <-grpcStopped:
	case <-shutdownContext.Done():
		grpcServer.Stop()
	}
	return runErr
}

func readEnrollmentKey(path string) (string, error) {
	if path == "" {
		return "", nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read enrollment key file: %w", err)
	}
	if len(data) > 4096 {
		return "", errors.New("enrollment key file is too large")
	}
	key := strings.TrimSpace(string(data))
	if key == "" {
		return "", errors.New("enrollment key file is empty")
	}
	return key, nil
}
