package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"sync"
	"time"

	srpv1 "github.com/qwerty-iot/simple-relay-proxy/api/srp/v1"
	"github.com/qwerty-iot/simple-relay-proxy/internal/version"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type ConnectorOptions struct {
	Server    string
	Secret    string
	Transport TransportConfig
	Output    io.Writer
	Logger    *slog.Logger
}

type boundRoute struct {
	route    *srpv1.Route
	listener net.Listener
}

func RunConnector(ctx context.Context, options ConnectorOptions) error {
	if options.Secret == "" {
		return errors.New("connection key is required")
	}
	if options.Output == nil {
		options.Output = io.Discard
	}
	if options.Logger == nil {
		options.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	connection, err := Dial(options.Server, options.Transport)
	if err != nil {
		return err
	}
	defer connection.Close()
	api := srpv1.NewRelayClient(connection)
	connectorID, err := randomClientID("connector_")
	if err != nil {
		return err
	}
	runContext, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	controlStream, state, err := openConnectorControl(runContext, api, options.Secret, connectorID)
	if err != nil {
		return err
	}
	bindings, err := bindRoutes(state.GetRoutes())
	if err != nil {
		return err
	}
	defer closeBindings(bindings)
	for _, binding := range bindings {
		fmt.Fprintf(options.Output, "Listening: %s -> %s\n", binding.listener.Addr(), binding.route.GetTargetAddress())
	}
	if !state.GetListenerConnected() {
		options.Logger.Warn("source-side listener is currently disconnected")
	}

	var accepts sync.WaitGroup
	for _, binding := range bindings {
		binding := binding
		accepts.Add(1)
		go func() {
			defer accepts.Done()
			acceptRoute(runContext, api, options.Secret, connectorID, binding, options.Logger)
		}()
	}
	defer func() {
		cancelRun()
		closeBindings(bindings)
		accepts.Wait()
	}()

	expiresAt := time.Unix(state.GetExpiresAtUnix(), 0)
	expiryTimer := time.NewTimer(time.Until(expiresAt))
	defer expiryTimer.Stop()
	stream := controlStream
	backoff := 250 * time.Millisecond
	for {
		events := make(chan connectorControlResult, 1)
		go func(active srpv1.Relay_ConnectClient) {
			event, receiveErr := active.Recv()
			events <- connectorControlResult{event: event, err: receiveErr}
		}(stream)
		select {
		case result := <-events:
			if result.err == nil {
				backoff = 250 * time.Millisecond
				if listener := result.event.GetListener(); listener != nil {
					options.Logger.Info("listener availability changed", "connected", listener.GetConnected())
				}
				continue
			}
			if runContext.Err() != nil {
				return nil
			}
			code := status.Code(result.err)
			if code == codes.Unauthenticated || code == codes.FailedPrecondition || code == codes.PermissionDenied {
				return fmt.Errorf("connector control stream closed: %w", result.err)
			}
			options.Logger.Warn("connector control stream interrupted; reconnecting", "error", result.err, "backoff", backoff)
			for {
				select {
				case <-time.After(backoff):
				case <-runContext.Done():
					return nil
				case <-expiryTimer.C:
					return errors.New("session expired")
				}
				nextStream, _, reconnectErr := openConnectorControl(runContext, api, options.Secret, connectorID)
				if reconnectErr == nil {
					stream = nextStream
					backoff = 250 * time.Millisecond
					break
				}
				code = status.Code(reconnectErr)
				if code == codes.Unauthenticated || code == codes.FailedPrecondition || code == codes.PermissionDenied {
					return fmt.Errorf("reconnect connector control stream: %w", reconnectErr)
				}
				options.Logger.Warn("connector control reconnect failed", "error", reconnectErr, "backoff", backoff)
				if backoff < 5*time.Second {
					backoff *= 2
					if backoff > 5*time.Second {
						backoff = 5 * time.Second
					}
				}
			}
		case <-expiryTimer.C:
			return errors.New("session expired")
		case <-runContext.Done():
			return nil
		}
	}
}

type connectorControlResult struct {
	event *srpv1.ConnectEvent
	err   error
}

func openConnectorControl(ctx context.Context, api srpv1.RelayClient, secret, connectorID string) (srpv1.Relay_ConnectClient, *srpv1.SessionState, error) {
	stream, err := api.Connect(authContext(ctx, secret), &srpv1.ConnectRequest{
		ConnectorId:   connectorID,
		ClientVersion: version.Version,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("connect to relay session: %w", err)
	}
	first, err := stream.Recv()
	if err != nil {
		return nil, nil, fmt.Errorf("read relay session configuration: %w", err)
	}
	state := first.GetSession()
	if state == nil || len(state.GetRoutes()) == 0 {
		return nil, nil, errors.New("server returned an invalid session configuration")
	}
	return stream, state, nil
}

func bindRoutes(routes []*srpv1.Route) ([]boundRoute, error) {
	bindings := make([]boundRoute, 0, len(routes))
	for _, route := range routes {
		if route.GetProtocol() != srpv1.Protocol_PROTOCOL_TCP {
			closeBindings(bindings)
			return nil, fmt.Errorf("route %s uses unsupported protocol %s", route.GetId(), route.GetProtocol())
		}
		listener, err := net.Listen("tcp", route.GetBindAddress())
		if err != nil {
			closeBindings(bindings)
			return nil, fmt.Errorf("bind route %s on %s: %w", route.GetId(), route.GetBindAddress(), err)
		}
		bindings = append(bindings, boundRoute{route: route, listener: listener})
	}
	return bindings, nil
}

func closeBindings(bindings []boundRoute) {
	for _, binding := range bindings {
		_ = binding.listener.Close()
	}
}

func acceptRoute(ctx context.Context, api srpv1.RelayClient, secret, connectorID string, binding boundRoute, logger *slog.Logger) {
	for {
		connection, err := binding.listener.Accept()
		if err != nil {
			if ctx.Err() == nil && !errors.Is(err, net.ErrClosed) {
				logger.Warn("local listener stopped", "event", "local_listener.stopped", "route_id", binding.route.GetId(), "error", err)
			}
			return
		}
		peerIP, peerPort := canonicalTCPPeer(connection.RemoteAddr())
		logger.Info("local TCP peer accepted",
			"event", "local_peer.accepted",
			"route_id", binding.route.GetId(),
			"peer_ip", peerIP,
			"peer_port", peerPort,
		)
		go func() {
			defer connection.Close()
			if tunnelErr := runConnectorTunnel(ctx, api, secret, connectorID, binding.route, connection); tunnelErr != nil && ctx.Err() == nil {
				logger.Warn("connector tunnel closed", "event", "tunnel.closed", "route_id", binding.route.GetId(),
					"peer_ip", peerIP, "peer_port", peerPort, "error", tunnelErr)
			}
		}()
	}
}

func canonicalTCPPeer(address net.Addr) (string, int) {
	tcpAddress, ok := address.(*net.TCPAddr)
	if !ok || tcpAddress == nil {
		return "unknown", 0
	}
	parsed, ok := netip.AddrFromSlice(tcpAddress.IP)
	if !ok {
		return "unknown", tcpAddress.Port
	}
	return parsed.Unmap().String(), tcpAddress.Port
}

func runConnectorTunnel(ctx context.Context, api srpv1.RelayClient, secret, connectorID string, route *srpv1.Route, connection net.Conn) error {
	tunnelContext, cancelTunnel := context.WithCancel(ctx)
	defer cancelTunnel()
	stream, err := api.Tunnel(authContext(tunnelContext, secret))
	if err != nil {
		return fmt.Errorf("open connector tunnel stream: %w", err)
	}
	if err := stream.Send(&srpv1.TunnelFrame{Payload: &srpv1.TunnelFrame_Open{Open: &srpv1.TunnelOpen{
		Role:     srpv1.TunnelRole_TUNNEL_ROLE_CONNECTOR,
		RouteId:  route.GetId(),
		ClientId: connectorID,
	}}}); err != nil {
		return err
	}
	ready, err := stream.Recv()
	if err != nil {
		return fmt.Errorf("wait for tunnel pairing: %w", err)
	}
	if ready.GetReady().GetTunnelId() == "" {
		if remoteError := ready.GetError(); remoteError != nil {
			return errors.New(remoteError.GetMessage())
		}
		return errors.New("server returned an invalid tunnel-ready frame")
	}
	return bridgeTCP(tunnelContext, connection, stream)
}
