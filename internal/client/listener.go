package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	srpv1 "github.com/qwerty-iot/simple-relay-proxy/api/srp/v1"
	clientconfig "github.com/qwerty-iot/simple-relay-proxy/internal/config"
	"github.com/qwerty-iot/simple-relay-proxy/internal/version"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type ListenerOptions struct {
	Server            string
	Transport         TransportConfig
	Routes            []clientconfig.Route
	Lifetime          time.Duration
	EnrollmentKey     string
	TargetDialTimeout time.Duration
	Output            io.Writer
	Logger            *slog.Logger
}

func RunListener(ctx context.Context, options ListenerOptions) error {
	if err := clientconfig.ValidateRoutes(options.Routes); err != nil {
		return err
	}
	if options.Lifetime <= 0 {
		return errors.New("lifetime must be positive")
	}
	if options.TargetDialTimeout <= 0 {
		options.TargetDialTimeout = 10 * time.Second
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

	routes := make([]*srpv1.Route, 0, len(options.Routes))
	for _, route := range options.Routes {
		routes = append(routes, &srpv1.Route{Protocol: srpv1.Protocol_PROTOCOL_TCP, BindAddress: route.Bind, TargetAddress: route.Target})
	}
	createContext, cancelCreate := context.WithTimeout(ctx, 15*time.Second)
	response, err := api.CreateSession(enrollmentContext(createContext, options.EnrollmentKey), &srpv1.CreateSessionRequest{
		Routes:          routes,
		LifetimeSeconds: int64(options.Lifetime / time.Second),
	})
	cancelCreate()
	if err != nil {
		return fmt.Errorf("create relay session: %w", err)
	}
	secret := response.GetConnectionKey()
	if secret == "" || response.GetSession() == nil {
		return errors.New("server returned an incomplete session response")
	}
	fmt.Fprintf(options.Output, "Connection Key: %s\n", secret)
	fmt.Fprintf(options.Output, "Session: %s (expires %s)\n", response.Session.GetSessionId(), time.Unix(response.Session.GetExpiresAtUnix(), 0).Format(time.RFC3339))

	listenerID, err := randomClientID("listener_")
	if err != nil {
		return err
	}
	authenticated := authContext(ctx, secret)
	var tunnels sync.WaitGroup
	defer func() {
		closeContext, cancelClose := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancelClose()
		_, _ = api.CloseSession(authContext(closeContext, secret), &srpv1.CloseSessionRequest{})
		wait := make(chan struct{})
		go func() {
			tunnels.Wait()
			close(wait)
		}()
		select {
		case <-wait:
		case <-time.After(3 * time.Second):
		}
	}()

	backoff := 250 * time.Millisecond
	connectorEvidence := make(map[string]connectorEvidenceState)
	for {
		stream, streamErr := api.Listen(authenticated, &srpv1.ListenRequest{
			ListenerId:    listenerID,
			ClientVersion: version.Version,
		})
		if streamErr == nil {
			streamErr = receiveListenerEvents(ctx, stream, api, secret, listenerID, options, &tunnels, connectorEvidence)
		}
		if ctx.Err() != nil {
			return nil
		}
		code := status.Code(streamErr)
		if code == codes.Unauthenticated || code == codes.FailedPrecondition || code == codes.PermissionDenied || code == codes.AlreadyExists {
			return fmt.Errorf("listener control stream closed: %w", streamErr)
		}
		logListenerAuditGap(options.Logger, streamErr, backoff)
		clear(connectorEvidence)
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return nil
		}
		if backoff < 5*time.Second {
			backoff *= 2
			if backoff > 5*time.Second {
				backoff = 5 * time.Second
			}
		}
	}
}

type connectorEvidenceState struct {
	generation uint64
	connected  bool
}

func logListenerAuditGap(logger *slog.Logger, streamErr error, backoff time.Duration) {
	logger.Warn("listener control stream interrupted; connector lifecycle evidence has an audit gap until the next snapshot",
		"event", "listener.control.audit_gap",
		"grpc_code", status.Code(streamErr).String(),
		"backoff", backoff,
	)
}

func receiveListenerEvents(
	ctx context.Context,
	stream srpv1.Relay_ListenClient,
	api srpv1.RelayClient,
	secret string,
	listenerID string,
	options ListenerOptions,
	tunnels *sync.WaitGroup,
	connectorEvidence map[string]connectorEvidenceState,
) error {
	for {
		event, err := stream.Recv()
		if err != nil {
			return err
		}
		switch payload := event.GetEvent().(type) {
		case *srpv1.ListenerEvent_Session:
			options.Logger.Info("listener attached", "session_id", payload.Session.GetSessionId(), "routes", len(payload.Session.GetRoutes()))
		case *srpv1.ListenerEvent_Tunnel:
			request := payload.Tunnel
			tunnels.Add(1)
			go func() {
				defer tunnels.Done()
				if tunnelErr := runTargetTunnel(ctx, api, secret, listenerID, request, options.TargetDialTimeout); tunnelErr != nil && ctx.Err() == nil {
					options.Logger.Warn("target tunnel closed", "tunnel_id", request.GetTunnelId(), "route_id", request.GetRoute().GetId(), "error", tunnelErr)
				}
			}()
		case *srpv1.ListenerEvent_Connector:
			recordConnectorEvidence(options.Logger, payload.Connector, connectorEvidence)
		}
	}
}

func recordConnectorEvidence(logger *slog.Logger, state *srpv1.ConnectorState, evidence map[string]connectorEvidenceState) {
	if state == nil || state.GetConnectorId() == "" {
		return
	}
	previous, seen := evidence[state.GetConnectorId()]
	if state.GetConnected() {
		if seen && previous.connected && previous.generation == state.GetGeneration() {
			return
		}
		event := "connector.connected"
		message := "connector connected to relay session"
		if seen {
			event = "connector.reconnected"
			message = "connector reconnected to relay session"
		}
		logger.Info(message,
			"event", event,
			"connector_id", state.GetConnectorId(),
			"client_version", state.GetClientVersion(),
			"observed_ip", state.GetObservedIp(),
			"connected_at_unix", state.GetConnectedAtUnix(),
			"generation", state.GetGeneration(),
		)
		evidence[state.GetConnectorId()] = connectorEvidenceState{generation: state.GetGeneration(), connected: true}
		return
	}
	if seen && !previous.connected && previous.generation == state.GetGeneration() {
		return
	}
	logger.Info("connector disconnected from relay session",
		"event", "connector.disconnected",
		"connector_id", state.GetConnectorId(),
		"client_version", state.GetClientVersion(),
		"observed_ip", state.GetObservedIp(),
		"generation", state.GetGeneration(),
	)
	evidence[state.GetConnectorId()] = connectorEvidenceState{generation: state.GetGeneration(), connected: false}
}

func runTargetTunnel(ctx context.Context, api srpv1.RelayClient, secret, listenerID string, request *srpv1.TunnelRequest, dialTimeout time.Duration) error {
	if request == nil || request.GetRoute() == nil {
		return errors.New("server sent an invalid tunnel request")
	}
	tunnelContext, cancelTunnel := context.WithCancel(ctx)
	defer cancelTunnel()
	stream, err := api.Tunnel(authContext(tunnelContext, secret))
	if err != nil {
		return fmt.Errorf("open listener tunnel stream: %w", err)
	}
	if err := stream.Send(&srpv1.TunnelFrame{Payload: &srpv1.TunnelFrame_Open{Open: &srpv1.TunnelOpen{
		Role:     srpv1.TunnelRole_TUNNEL_ROLE_LISTENER,
		TunnelId: request.GetTunnelId(),
		ClientId: listenerID,
	}}}); err != nil {
		return err
	}
	ready, err := stream.Recv()
	if err != nil {
		return fmt.Errorf("wait for tunnel pairing: %w", err)
	}
	if ready.GetReady().GetTunnelId() != request.GetTunnelId() {
		return errors.New("server returned an invalid tunnel-ready frame")
	}

	dialContext, cancelDial := context.WithTimeout(ctx, dialTimeout)
	target, dialErr := (&net.Dialer{}).DialContext(dialContext, "tcp", request.GetRoute().GetTargetAddress())
	cancelDial()
	if dialErr != nil {
		_ = stream.Send(&srpv1.TunnelFrame{Payload: &srpv1.TunnelFrame_Error{Error: &srpv1.TunnelError{Message: "target connection failed: " + dialErr.Error()}}})
		_ = stream.CloseSend()
		return fmt.Errorf("dial target %s: %w", request.GetRoute().GetTargetAddress(), dialErr)
	}
	defer target.Close()
	return bridgeTCP(tunnelContext, target, stream)
}
