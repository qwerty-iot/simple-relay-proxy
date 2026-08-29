package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	srpv1 "github.com/qwerty-iot/simple-relay-proxy/api/srp/v1"
	"github.com/qwerty-iot/simple-relay-proxy/internal/client"
	clientconfig "github.com/qwerty-iot/simple-relay-proxy/internal/config"
	"github.com/qwerty-iot/simple-relay-proxy/internal/version"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, "srp:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		printUsage(stderr)
		return errors.New("a command is required")
	}
	switch args[0] {
	case "listen":
		return runListen(ctx, args[1:], stdout, stderr)
	case "connect":
		return runConnect(ctx, args[1:], stdout, stderr)
	case "status":
		return runStatus(ctx, args[1:], stdout, stderr)
	case "sample-config":
		return runSampleConfig(args[1:], stdout, stderr)
	case "version", "--version":
		if len(args) != 1 {
			return errors.New("version accepts no arguments")
		}
		fmt.Fprintln(stdout, "srp", version.String())
		return nil
	case "help", "--help", "-h":
		printUsage(stdout)
		return nil
	default:
		printUsage(stderr)
		return fmt.Errorf("unknown command %q", args[0])
	}
}

type commonOptions struct {
	configPath         string
	server             string
	caFile             string
	insecureSkipVerify bool
	plaintext          bool
}

func runListen(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	configFile, configPath, err := loadExplicitConfig(args)
	if err != nil {
		return err
	}
	common, err := commonDefaults(configFile, configPath)
	if err != nil {
		return err
	}
	lifetimeText := firstNonempty(os.Getenv("SRP_LIFETIME"), configFile.Listen.Lifetime, "4h")
	lifetime, err := time.ParseDuration(lifetimeText)
	if err != nil {
		return fmt.Errorf("invalid lifetime %q: %w", lifetimeText, err)
	}
	enrollmentKey := firstNonempty(os.Getenv("SRP_ENROLLMENT_KEY"), configFile.EnrollmentKey)
	routes := append([]clientconfig.Route(nil), configFile.Listen.Routes...)
	routeValues := &routeFlags{routes: &routes}

	flags := newCommandFlags("listen", stderr)
	registerCommonFlags(flags, &common)
	flags.DurationVar(&lifetime, "lifetime", lifetime, "session lifetime (server allows 1m through its configured maximum)")
	flags.StringVar(&enrollmentKey, "enrollment-key", enrollmentKey, "optional server enrollment key (prefer SRP_ENROLLMENT_KEY)")
	flags.Var(routeValues, "route", "route in tcp,bind,target form; may be repeated")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(flags.Args(), " "))
	}
	if lifetime < time.Second || lifetime%time.Second != 0 {
		return errors.New("lifetime must be a positive whole number of seconds")
	}
	if err := clientconfig.ValidateRoutes(routes); err != nil {
		return err
	}
	logger := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	return client.RunListener(ctx, client.ListenerOptions{
		Server:        common.server,
		Transport:     common.transport(),
		Routes:        routes,
		Lifetime:      lifetime,
		EnrollmentKey: enrollmentKey,
		Output:        stdout,
		Logger:        logger,
	})
}

func runConnect(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	configFile, configPath, err := loadExplicitConfig(args)
	if err != nil {
		return err
	}
	common, err := commonDefaults(configFile, configPath)
	if err != nil {
		return err
	}
	secret := firstNonempty(os.Getenv("SRP_SECRET"), configFile.Secret)
	flags := newCommandFlags("connect", stderr)
	registerCommonFlags(flags, &common)
	flags.StringVar(&secret, "secret", secret, "Connection Key (prefer SRP_SECRET for unattended use)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(flags.Args(), " "))
	}
	logger := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	return client.RunConnector(ctx, client.ConnectorOptions{
		Server:    common.server,
		Secret:    secret,
		Transport: common.transport(),
		Output:    stdout,
		Logger:    logger,
	})
}

func runStatus(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	configFile, configPath, err := loadExplicitConfig(args)
	if err != nil {
		return err
	}
	common, err := commonDefaults(configFile, configPath)
	if err != nil {
		return err
	}
	secret := firstNonempty(os.Getenv("SRP_SECRET"), configFile.Secret)
	flags := newCommandFlags("status", stderr)
	registerCommonFlags(flags, &common)
	flags.StringVar(&secret, "secret", secret, "Connection Key (prefer SRP_SECRET for unattended use)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(flags.Args(), " "))
	}
	statusResponse, err := client.GetStatus(ctx, common.server, secret, common.transport())
	if err != nil {
		return err
	}
	printStatus(stdout, statusResponse)
	return nil
}

func runSampleConfig(args []string, stdout, stderr io.Writer) error {
	flags := newCommandFlags("sample-config", stderr)
	output := flags.String("output", "config.yaml", "output path")
	force := flags.Bool("force", false, "overwrite an existing file")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(flags.Args(), " "))
	}
	if err := clientconfig.WriteSample(*output, *force); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "Wrote %s\n", *output)
	return nil
}

func newCommandFlags(command string, output io.Writer) *flag.FlagSet {
	flags := flag.NewFlagSet("srp "+command, flag.ContinueOnError)
	flags.SetOutput(output)
	return flags
}

func registerCommonFlags(flags *flag.FlagSet, options *commonOptions) {
	flags.StringVar(&options.configPath, "config", options.configPath, "explicit YAML configuration file")
	flags.StringVar(&options.server, "server", options.server, "relay server host or host:port (port defaults to 443)")
	flags.StringVar(&options.caFile, "ca-file", options.caFile, "additional PEM CA certificate file")
	flags.BoolVar(&options.insecureSkipVerify, "insecure-skip-verify", options.insecureSkipVerify, "skip server certificate verification (development only)")
	flags.BoolVar(&options.plaintext, "plaintext", options.plaintext, "connect without TLS (trusted development networks only)")
}

func (options commonOptions) transport() client.TransportConfig {
	return client.TransportConfig{
		CAFile:             options.caFile,
		InsecureSkipVerify: options.insecureSkipVerify,
		Plaintext:          options.plaintext,
	}
}

func commonDefaults(configFile clientconfig.File, configPath string) (commonOptions, error) {
	insecureSkipVerify, err := envBool("SRP_INSECURE_SKIP_VERIFY", configFile.TLS.InsecureSkipVerify)
	if err != nil {
		return commonOptions{}, err
	}
	plaintext, err := envBool("SRP_PLAINTEXT", configFile.TLS.Plaintext)
	if err != nil {
		return commonOptions{}, err
	}
	return commonOptions{
		configPath:         configPath,
		server:             firstNonempty(os.Getenv("SRP_SERVER"), configFile.Server),
		caFile:             firstNonempty(os.Getenv("SRP_CA_FILE"), configFile.TLS.CAFile),
		insecureSkipVerify: insecureSkipVerify,
		plaintext:          plaintext,
	}, nil
}

func loadExplicitConfig(args []string) (clientconfig.File, string, error) {
	path, err := findConfigPath(args)
	if err != nil {
		return clientconfig.File{}, "", err
	}
	if path == "" {
		return clientconfig.File{}, "", nil
	}
	configFile, err := clientconfig.Load(path)
	if err != nil {
		return clientconfig.File{}, "", err
	}
	return configFile, path, nil
}

func findConfigPath(args []string) (string, error) {
	for index := 0; index < len(args); index++ {
		argument := args[index]
		if argument == "--config" {
			if index+1 >= len(args) || args[index+1] == "" {
				return "", errors.New("--config requires a path")
			}
			return args[index+1], nil
		}
		if strings.HasPrefix(argument, "--config=") {
			path := strings.TrimPrefix(argument, "--config=")
			if path == "" {
				return "", errors.New("--config requires a path")
			}
			return path, nil
		}
	}
	return "", nil
}

func envBool(name string, fallback bool) (bool, error) {
	value, present := os.LookupEnv(name)
	if !present || value == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("invalid %s value %q: %w", name, value, err)
	}
	return parsed, nil
}

func firstNonempty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

type routeFlags struct {
	routes   *[]clientconfig.Route
	replaced bool
}

func (values *routeFlags) String() string {
	if values == nil || values.routes == nil {
		return ""
	}
	parts := make([]string, 0, len(*values.routes))
	for _, route := range *values.routes {
		parts = append(parts, route.String())
	}
	return strings.Join(parts, ";")
}

func (values *routeFlags) Set(value string) error {
	route, err := clientconfig.ParseRoute(value)
	if err != nil {
		return err
	}
	if !values.replaced {
		*values.routes = nil
		values.replaced = true
	}
	*values.routes = append(*values.routes, route)
	return nil
}

func printStatus(output io.Writer, response *srpv1.StatusResponse) {
	created := time.Unix(response.GetCreatedAtUnix(), 0).Local()
	expires := time.Unix(response.GetExpiresAtUnix(), 0).Local()
	remaining := time.Until(expires).Round(time.Second)
	if remaining < 0 {
		remaining = 0
	}
	listenerState := "disconnected"
	if response.GetListenerConnected() {
		listenerState = "connected"
	}
	fmt.Fprintf(output, "Session: %s\n", response.GetSessionId())
	fmt.Fprintln(output, "Valid: yes")
	fmt.Fprintf(output, "Created: %s\n", created.Format(time.RFC3339))
	fmt.Fprintf(output, "Expires: %s (%s remaining)\n", expires.Format(time.RFC3339), remaining)
	fmt.Fprintf(output, "Listener: %s (version %s)\n", listenerState, firstNonempty(response.GetListenerVersion(), "unknown"))
	fmt.Fprintf(output, "Connected clients: %d\n", len(response.GetConnectors()))
	if len(response.GetConnectors()) > 0 {
		fmt.Fprintln(output, "Clients:")
		for _, connector := range response.GetConnectors() {
			fmt.Fprintf(output, "  %s version %s from %s (connected %s)\n",
				connector.GetId(), firstNonempty(connector.GetClientVersion(), "unknown"),
				firstNonempty(connector.GetObservedIp(), "unknown"),
				time.Unix(connector.GetConnectedAtUnix(), 0).Local().Format(time.RFC3339))
		}
	}
	fmt.Fprintf(output, "Tunnels: %d active / %d total\n", response.GetActiveTunnels(), response.GetTotalTunnels())
	fmt.Fprintf(output, "Traffic: %s to targets / %s to connectors\n", formatBytes(response.GetBytesToTarget()), formatBytes(response.GetBytesToConnector()))
	if response.GetMaxBytesPerSession() == 0 {
		fmt.Fprintf(output, "Session quota: %s admitted total / disabled\n", formatBytes(response.GetBytesTotal()))
	} else {
		fmt.Fprintf(output, "Session quota: %s / %s admitted\n", formatBytes(response.GetBytesTotal()), formatBytes(response.GetMaxBytesPerSession()))
	}
	fmt.Fprintln(output, "Routes:")
	for _, route := range response.GetRoutes() {
		fmt.Fprintf(output, "  %s tcp %s -> %s\n", route.GetId(), route.GetBindAddress(), route.GetTargetAddress())
	}
}

func formatBytes(value uint64) string {
	const unit = 1024
	if value < unit {
		return fmt.Sprintf("%d B", value)
	}
	divisor, exponent := uint64(unit), 0
	for amount := value / unit; amount >= unit; amount /= unit {
		divisor *= unit
		exponent++
	}
	return fmt.Sprintf("%.1f %ciB", float64(value)/float64(divisor), "KMGTPE"[exponent])
}

func printUsage(output io.Writer) {
	fmt.Fprintln(output, `Simple Relay Proxy

Usage:
  srp listen        --server HOST [--route tcp,BIND,TARGET ...] [--lifetime 4h]
  srp connect       --server HOST --secret KEY
  srp status        --server HOST --secret KEY
  srp sample-config [--output config.yaml] [--force]
  srp version

Use "srp <command> --help" for command options.`)
}
