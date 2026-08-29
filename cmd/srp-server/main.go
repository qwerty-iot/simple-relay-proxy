package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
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
	tunnelOpenTimeout := flags.Duration("tunnel-open-timeout", defaults.TunnelOpenTimeout, "time allowed for a tunnel first frame and listener pairing")
	listenerActivationTimeout := flags.Duration("listener-activation-timeout", defaults.ListenerActivationTimeout, "time allowed for the first listener attachment (zero disables)")
	tunnelIdleTimeout := flags.Duration("tunnel-idle-timeout", defaults.TunnelIdleTimeout, "paired tunnel payload idle timeout (zero disables)")
	sessionCreateLimit := flags.Int("session-create-limit-per-source", defaults.SessionCreateLimitPerSource, "validated session creation attempts allowed per source and window (zero disables)")
	sessionCreateWindow := flags.Duration("session-create-window", defaults.SessionCreateWindow, "rolling session creation rate-limit window")
	sessionByteLimit := byteSizeFlag{value: defaults.SessionByteLimit}
	flags.Var(&sessionByteLimit, "session-byte-limit", "aggregate admitted payload bytes per session, for example 10GiB (zero disables)")
	sourceBlockDuration := flags.Duration("source-block-duration", defaults.SourceBlockDuration, "source cooldown after a session quota violation (zero disables)")
	clientIPMode := flags.String("client-ip-mode", string(relay.ClientIPModeDirect), "client source attribution: direct, forwarded, or proxy-v2")
	var trustedProxyCIDRs stringListFlag
	flags.Var(&trustedProxyCIDRs, "trusted-proxy-cidr", "trusted immediate proxy CIDR; repeat for multiple ranges")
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
	attributor, err := relay.NewSourceAttributor(*clientIPMode, trustedProxyCIDRs)
	if err != nil {
		return fmt.Errorf("configure client source attribution: %w", err)
	}
	managerConfig := relay.ManagerConfig{
		DefaultLifetime:             *defaultLifetime,
		MinLifetime:                 *minLifetime,
		MaxLifetime:                 *maxLifetime,
		ReconnectGrace:              *reconnectGrace,
		TunnelOpenTimeout:           *tunnelOpenTimeout,
		ListenerActivationTimeout:   *listenerActivationTimeout,
		TunnelIdleTimeout:           *tunnelIdleTimeout,
		SessionCreateLimitPerSource: *sessionCreateLimit,
		SessionCreateWindow:         *sessionCreateWindow,
		SessionByteLimit:            sessionByteLimit.value,
		SourceBlockDuration:         *sourceBlockDuration,
		MaxSourceRecords:            defaults.MaxSourceRecords,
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
	warnDisabledSecurityControls(logger, managerConfig, enrollmentKey == "")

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
	srpv1.RegisterRelayServer(grpcServer, relay.NewGRPCServer(manager, logger, enrollmentKey, attributor))

	rawGRPCListener, err := net.Listen("tcp", *grpcAddress)
	if err != nil {
		return fmt.Errorf("listen for gRPC clients on %s: %w", *grpcAddress, err)
	}
	grpcListener, err := attributor.WrapListener(rawGRPCListener)
	if err != nil {
		_ = rawGRPCListener.Close()
		return fmt.Errorf("protect gRPC listener source attribution: %w", err)
	}
	defer grpcListener.Close()
	managementListener, err := net.Listen("tcp", *managementAddress)
	if err != nil {
		return fmt.Errorf("listen for management requests on %s: %w", *managementAddress, err)
	}
	defer managementListener.Close()
	logServerVersion(logger)

	var ready atomic.Bool
	httpServer := newManagementHTTPServer(relay.NewManagementHandler(manager, &ready))
	errChannel := make(chan error, 2)
	go func() {
		logger.Info("gRPC server listening", "event", "server.grpc.listening", "address", grpcListener.Addr().String(),
			"tls", !*plaintext, "attribution_mode", attributor.Mode())
		if serveErr := grpcServer.Serve(grpcListener); serveErr != nil {
			errChannel <- fmt.Errorf("gRPC server: %w", serveErr)
		}
	}()
	go func() {
		logger.Info("management server listening", "event", "server.management.listening", "address", managementListener.Addr().String())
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
		logger.Info("server shutdown requested", "event", "server.shutdown.requested")
	case runErr = <-errChannel:
		logger.Error("server stopped unexpectedly", "event", "server.stopped.unexpectedly", "error", runErr)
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

func logServerVersion(logger *slog.Logger) {
	logger.Info("srp-server starting",
		"event", "server.starting",
		"version", version.Version,
		"commit", version.Commit,
		"build_time", version.BuildTime,
	)
}

func newManagementHTTPServer(handler http.Handler) *http.Server {
	return &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 * 1024,
	}
}

type byteSizeFlag struct {
	value uint64
}

func (f *byteSizeFlag) String() string {
	return formatByteSize(f.value)
}

func (f *byteSizeFlag) Set(value string) error {
	parsed, err := parseByteSize(value)
	if err != nil {
		return err
	}
	f.value = parsed
	return nil
}

func parseByteSize(value string) (uint64, error) {
	text := strings.TrimSpace(value)
	if text == "" {
		return 0, errors.New("byte size is empty")
	}
	upper := strings.ToUpper(text)
	multiplier := uint64(1)
	for _, suffix := range []struct {
		name       string
		multiplier uint64
	}{
		{name: "TIB", multiplier: 1 << 40},
		{name: "GIB", multiplier: 1 << 30},
		{name: "MIB", multiplier: 1 << 20},
		{name: "KIB", multiplier: 1 << 10},
		{name: "B", multiplier: 1},
	} {
		if strings.HasSuffix(upper, suffix.name) {
			upper = strings.TrimSpace(strings.TrimSuffix(upper, suffix.name))
			multiplier = suffix.multiplier
			break
		}
	}
	amount, err := strconv.ParseUint(upper, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid byte size %q", value)
	}
	if amount > math.MaxUint64/multiplier {
		return 0, fmt.Errorf("byte size %q overflows uint64", value)
	}
	return amount * multiplier, nil
}

func formatByteSize(value uint64) string {
	for _, unit := range []struct {
		suffix string
		size   uint64
	}{
		{suffix: "TiB", size: 1 << 40},
		{suffix: "GiB", size: 1 << 30},
		{suffix: "MiB", size: 1 << 20},
		{suffix: "KiB", size: 1 << 10},
	} {
		if value >= unit.size && value%unit.size == 0 {
			return fmt.Sprintf("%d%s", value/unit.size, unit.suffix)
		}
	}
	return strconv.FormatUint(value, 10)
}

type stringListFlag []string

func (f *stringListFlag) String() string {
	return strings.Join(*f, ",")
}

func (f *stringListFlag) Set(value string) error {
	value = strings.TrimSpace(value)
	if value == "" {
		return errors.New("trusted proxy CIDR cannot be empty")
	}
	*f = append(*f, value)
	return nil
}

func warnDisabledSecurityControls(logger *slog.Logger, config relay.ManagerConfig, openEnrollment bool) {
	warnings := []struct {
		disabled bool
		control  string
	}{
		{disabled: config.SessionCreateLimitPerSource == 0, control: "session creation source rate limit"},
		{disabled: config.SessionByteLimit == 0, control: "session byte quota"},
		{disabled: config.SourceBlockDuration == 0, control: "source cooldown"},
		{disabled: config.ListenerActivationTimeout == 0, control: "listener activation timeout"},
		{disabled: config.TunnelIdleTimeout == 0, control: "tunnel idle timeout"},
		{disabled: openEnrollment, control: "session enrollment authentication"},
	}
	for _, warning := range warnings {
		if warning.disabled {
			logger.Warn("security control is disabled", "event", "config.security_control.disabled", "control", warning.control)
		}
	}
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
