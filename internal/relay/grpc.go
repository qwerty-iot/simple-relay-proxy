package relay

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	srpv1 "github.com/qwerty-iot/simple-relay-proxy/api/srp/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

const maxTunnelFrameSize = 32 * 1024

var errTunnelFirstFrameTimeout = errors.New("tunnel first frame timeout")

type GRPCServer struct {
	srpv1.UnimplementedRelayServer
	manager            *Manager
	logger             *slog.Logger
	enrollmentRequired bool
	enrollmentHash     [32]byte
	attributor         *SourceAttributor
	denials            *denialLogSuppressor
}

func NewGRPCServer(manager *Manager, logger *slog.Logger, enrollmentKey string, attributors ...*SourceAttributor) *GRPCServer {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(discardWriter{}, nil))
	}
	attributor, _ := NewSourceAttributor(string(ClientIPModeDirect), nil)
	if len(attributors) > 0 && attributors[0] != nil {
		attributor = attributors[0]
	}
	server := &GRPCServer{
		manager:    manager,
		logger:     logger,
		attributor: attributor,
		denials:    newDenialLogSuppressor(logger, time.Minute, 65_536),
	}
	if enrollmentKey != "" {
		server.enrollmentRequired = true
		server.enrollmentHash = sha256.Sum256([]byte(enrollmentKey))
	}
	return server
}

func (s *GRPCServer) CreateSession(ctx context.Context, request *srpv1.CreateSessionRequest) (*srpv1.CreateSessionResponse, error) {
	sourceIP, err := s.resolveSource(ctx, "CreateSession")
	if err != nil {
		return nil, err
	}
	if err := s.validateEnrollment(ctx); err != nil {
		s.denials.Warn("session.create.authentication_failed", sourceIP, "enrollment key rejected",
			"rpc", "CreateSession", "attribution_mode", s.attributor.Mode())
		return nil, err
	}
	if request.GetLifetimeSeconds() < 0 {
		s.denials.Warn("session.create.denied", sourceIP, "invalid lifetime",
			"rpc", "CreateSession", "attribution_mode", s.attributor.Mode())
		return nil, status.Error(codes.InvalidArgument, "lifetime must be positive")
	}
	lifetime := time.Duration(request.GetLifetimeSeconds()) * time.Second
	secret, session, err := s.manager.CreateSessionFromSource(request.GetRoutes(), lifetime, sourceIP)
	if err != nil {
		event := "session.create.denied"
		reason := "request rejected"
		if errors.Is(err, ErrSourceRateLimit) || errors.Is(err, ErrSourceBlocked) || errors.Is(err, ErrSourceGuardLimit) {
			event = "session.create.rate_limited"
			reason = err.Error()
		}
		attributes := []any{"rpc", "CreateSession", "attribution_mode", s.attributor.Mode()}
		var retryable interface{ RetryAfter() time.Duration }
		if errors.As(err, &retryable) {
			attributes = append(attributes, "retry_after", retryable.RetryAfter())
		}
		s.denials.Warn(event, sourceIP, reason, attributes...)
		return nil, rpcError(err)
	}
	s.logger.Info("session registration accepted",
		"event", "session.create.accepted",
		"session_id", session.ID(),
		"client_ip", sourceIP,
		"attribution_mode", s.attributor.Mode(),
	)
	return &srpv1.CreateSessionResponse{
		ConnectionKey: secret,
		Session:       s.manager.SessionState(session),
	}, nil
}

func (s *GRPCServer) Listen(request *srpv1.ListenRequest, stream grpc.ServerStreamingServer[srpv1.ListenerEvent]) error {
	sourceIP, err := s.resolveSource(stream.Context(), "Listen")
	if err != nil {
		return err
	}
	session, err := s.authenticatedSession(stream.Context(), sourceIP, "Listen")
	if err != nil {
		return err
	}
	subscription, err := s.manager.AttachListener(session, request.GetListenerId(), sourceIP, request.GetClientVersion())
	if err != nil {
		s.denials.Warn("listener.attach.denied", sourceIP, "listener attachment rejected",
			"rpc", "Listen", "attribution_mode", s.attributor.Mode())
		return rpcError(err)
	}
	s.logger.Info("listener attachment accepted", "event", "listener.attach.accepted", "session_id", session.ID(),
		"listener_id", boundedLogID(request.GetListenerId()), "client_ip", sourceIP,
		"client_version", subscription.ClientVersion, "attribution_mode", s.attributor.Mode())
	defer s.manager.DetachListener(session, request.GetListenerId(), subscription.Generation)

	if err := stream.Send(&srpv1.ListenerEvent{Event: &srpv1.ListenerEvent_Session{Session: s.manager.SessionState(session)}}); err != nil {
		return err
	}
	for {
		select {
		case event := <-subscription.Events:
			if err := stream.Send(event); err != nil {
				return err
			}
		case event := <-subscription.ConnectorEvents:
			if err := stream.Send(event); err != nil {
				return err
			}
		case <-subscription.Stopped:
			return nil
		case <-session.Done():
			return status.Error(codes.FailedPrecondition, "session closed")
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
}

func (s *GRPCServer) Connect(request *srpv1.ConnectRequest, stream grpc.ServerStreamingServer[srpv1.ConnectEvent]) error {
	sourceIP, err := s.resolveSource(stream.Context(), "Connect")
	if err != nil {
		return err
	}
	session, err := s.authenticatedSession(stream.Context(), sourceIP, "Connect")
	if err != nil {
		return err
	}
	subscription, err := s.manager.AttachConnector(session, request.GetConnectorId(), sourceIP, request.GetClientVersion())
	if err != nil {
		s.denials.Warn("connector.attach.denied", sourceIP, "connector attachment rejected",
			"rpc", "Connect", "attribution_mode", s.attributor.Mode())
		return rpcError(err)
	}
	s.logger.Info("connector attachment accepted", "event", "connector.attach.accepted", "session_id", session.ID(),
		"connector_id", boundedLogID(request.GetConnectorId()), "client_ip", sourceIP,
		"client_version", subscription.ClientVersion, "attribution_mode", s.attributor.Mode())
	defer s.manager.DetachConnector(session, request.GetConnectorId(), subscription.Generation)

	if err := stream.Send(&srpv1.ConnectEvent{Event: &srpv1.ConnectEvent_Session{Session: s.manager.SessionState(session)}}); err != nil {
		return err
	}
	for {
		select {
		case event := <-subscription.Events:
			if err := stream.Send(event); err != nil {
				return err
			}
		case <-subscription.Stopped:
			return nil
		case <-session.Done():
			return status.Error(codes.FailedPrecondition, "session closed")
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
}

func (s *GRPCServer) Status(ctx context.Context, _ *srpv1.StatusRequest) (*srpv1.StatusResponse, error) {
	sourceIP, err := s.resolveSource(ctx, "Status")
	if err != nil {
		return nil, err
	}
	session, err := s.authenticatedSession(ctx, sourceIP, "Status")
	if err != nil {
		return nil, err
	}
	return s.manager.Snapshot(session), nil
}

func (s *GRPCServer) CloseSession(ctx context.Context, _ *srpv1.CloseSessionRequest) (*srpv1.CloseSessionResponse, error) {
	sourceIP, err := s.resolveSource(ctx, "CloseSession")
	if err != nil {
		return nil, err
	}
	session, err := s.authenticatedSession(ctx, sourceIP, "CloseSession")
	if err != nil {
		return nil, err
	}
	s.manager.CloseSession(session, "closed by authenticated client")
	return &srpv1.CloseSessionResponse{}, nil
}

func (s *GRPCServer) Tunnel(stream grpc.BidiStreamingServer[srpv1.TunnelFrame, srpv1.TunnelFrame]) error {
	sourceIP, err := s.resolveSource(stream.Context(), "Tunnel")
	if err != nil {
		return err
	}
	session, err := s.authenticatedSession(stream.Context(), sourceIP, "Tunnel")
	if err != nil {
		return err
	}
	releasePending, err := s.manager.ReserveTunnelOpen(session)
	if err != nil {
		s.denials.Warn("tunnel.open.rate_limited", sourceIP, "pending tunnel open limit reached",
			"rpc", "Tunnel", "attribution_mode", s.attributor.Mode())
		return rpcError(err)
	}
	defer releasePending()
	first, err := receiveFirstTunnelFrame(stream, s.manager.config.TunnelOpenTimeout)
	releasePending()
	if err != nil {
		if errors.Is(err, errTunnelFirstFrameTimeout) {
			s.denials.Warn("tunnel.open.timeout", sourceIP, "tunnel first frame deadline exceeded",
				"rpc", "Tunnel", "attribution_mode", s.attributor.Mode())
			return status.Error(codes.DeadlineExceeded, "tunnel first frame deadline exceeded")
		}
		return status.Errorf(codes.InvalidArgument, "receive tunnel open frame: %v", err)
	}
	open := first.GetOpen()
	if open == nil {
		s.denials.Warn("tunnel.open.denied", sourceIP, "first frame is not a tunnel open",
			"rpc", "Tunnel", "attribution_mode", s.attributor.Mode())
		return status.Error(codes.InvalidArgument, "the first tunnel frame must be open")
	}
	s.logger.Info("tunnel open received", "event", "tunnel.open.received", "session_id", session.ID(),
		"client_ip", sourceIP, "attribution_mode", s.attributor.Mode(), "role", open.GetRole().String())

	switch open.GetRole() {
	case srpv1.TunnelRole_TUNNEL_ROLE_CONNECTOR:
		return s.runConnectorTunnel(session, open, stream)
	case srpv1.TunnelRole_TUNNEL_ROLE_LISTENER:
		return s.runListenerTunnel(session, open, stream)
	default:
		return status.Error(codes.InvalidArgument, "invalid tunnel role")
	}
}

type tunnelFrameReceiver interface {
	Recv() (*srpv1.TunnelFrame, error)
	Context() context.Context
}

type firstTunnelFrameResult struct {
	frame *srpv1.TunnelFrame
	err   error
}

func receiveFirstTunnelFrame(stream tunnelFrameReceiver, timeout time.Duration) (*srpv1.TunnelFrame, error) {
	result := make(chan firstTunnelFrameResult, 1)
	go func() {
		frame, err := stream.Recv()
		result <- firstTunnelFrameResult{frame: frame, err: err}
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case received := <-result:
		return received.frame, received.err
	case <-timer.C:
		return nil, errTunnelFirstFrameTimeout
	case <-stream.Context().Done():
		return nil, stream.Context().Err()
	}
}

func (s *GRPCServer) runConnectorTunnel(session *Session, open *srpv1.TunnelOpen, connectorStream srpv1.Relay_TunnelServer) error {
	if open.GetTunnelId() != "" || open.GetRouteId() == "" || open.GetClientId() == "" {
		return status.Error(codes.InvalidArgument, "connector tunnel open frame is invalid")
	}
	tunnel, err := s.manager.BeginTunnel(session, open.GetClientId(), open.GetRouteId())
	if err != nil {
		return rpcError(err)
	}
	defer s.manager.FinishTunnel(tunnel, "connector stream ended")

	timer := time.NewTimer(s.manager.config.TunnelOpenTimeout)
	defer timer.Stop()
	select {
	case <-tunnel.Paired():
	case <-timer.C:
		return status.Error(codes.DeadlineExceeded, "listener did not open the tunnel in time")
	case <-tunnel.Context().Done():
		return status.Error(codes.Unavailable, "tunnel canceled")
	case <-connectorStream.Context().Done():
		return connectorStream.Context().Err()
	}

	listenerStream := tunnel.ListenerStream()
	ready := &srpv1.TunnelFrame{Payload: &srpv1.TunnelFrame_Ready{Ready: &srpv1.TunnelReady{TunnelId: tunnel.ID()}}}
	if err := connectorStream.Send(ready); err != nil {
		return err
	}
	if err := listenerStream.Send(ready); err != nil {
		return err
	}
	tunnel.startIdleTimer()
	s.logger.Info("tunnel paired", "event", "tunnel.paired", "session_id", session.ID(), "tunnel_id", tunnel.ID(), "route_id", tunnel.Route().GetId())
	return relayStreams(tunnel, connectorStream, listenerStream)
}

func (s *GRPCServer) runListenerTunnel(session *Session, open *srpv1.TunnelOpen, listenerStream srpv1.Relay_TunnelServer) error {
	if open.GetTunnelId() == "" || open.GetRouteId() != "" || open.GetClientId() == "" {
		return status.Error(codes.InvalidArgument, "listener tunnel open frame is invalid")
	}
	tunnel, err := s.manager.AttachTunnelListener(session, open.GetTunnelId(), open.GetClientId(), listenerStream)
	if err != nil {
		return rpcError(err)
	}
	select {
	case <-tunnel.Done():
		return nil
	case <-tunnel.Context().Done():
		s.manager.FinishTunnel(tunnel, "tunnel canceled")
		return nil
	case <-listenerStream.Context().Done():
		s.manager.FinishTunnel(tunnel, "listener tunnel stream ended")
		return listenerStream.Context().Err()
	}
}

type frameStream interface {
	Send(*srpv1.TunnelFrame) error
	Recv() (*srpv1.TunnelFrame, error)
}

type pumpResult struct {
	err error
}

func relayStreams(tunnel *Tunnel, connector, listener frameStream) error {
	results := make(chan pumpResult, 2)
	go func() {
		results <- pumpResult{err: pumpFrames(connector, listener, tunnel.RecordBytesToTarget)}
	}()
	go func() {
		results <- pumpResult{err: pumpFrames(listener, connector, tunnel.RecordBytesToConnector)}
	}()

	var first pumpResult
	select {
	case first = <-results:
	case <-tunnel.Context().Done():
		return status.Error(codes.Canceled, "tunnel closed")
	}
	if first.err != nil {
		return first.err
	}
	select {
	case second := <-results:
		return second.err
	case <-tunnel.Context().Done():
		return status.Error(codes.Canceled, "tunnel closed")
	}
}

func pumpFrames(source, destination frameStream, recordBytes func(uint64) error) error {
	for {
		frame, err := source.Recv()
		if errors.Is(err, io.EOF) {
			_ = destination.Send(closeWriteFrame())
			return nil
		}
		if err != nil {
			_ = destination.Send(errorFrame("peer stream closed"))
			return err
		}
		switch payload := frame.GetPayload().(type) {
		case *srpv1.TunnelFrame_Data:
			if len(payload.Data) == 0 {
				continue
			}
			if len(payload.Data) > maxTunnelFrameSize {
				_ = destination.Send(errorFrame("tunnel frame exceeds 32 KiB"))
				return status.Error(codes.ResourceExhausted, "tunnel frame exceeds 32 KiB")
			}
			data := append([]byte(nil), payload.Data...)
			if err := recordBytes(uint64(len(data))); err != nil {
				_ = destination.Send(errorFrame("session transfer quota exceeded"))
				return status.Error(codes.ResourceExhausted, "session transfer quota exceeded")
			}
			if err := destination.Send(&srpv1.TunnelFrame{Payload: &srpv1.TunnelFrame_Data{Data: data}}); err != nil {
				return err
			}
		case *srpv1.TunnelFrame_CloseWrite:
			if !payload.CloseWrite {
				return status.Error(codes.InvalidArgument, "close_write must be true")
			}
			if err := destination.Send(closeWriteFrame()); err != nil {
				return err
			}
			return nil
		case *srpv1.TunnelFrame_Error:
			message := payload.Error.GetMessage()
			if len(message) > 512 {
				message = message[:512]
			}
			if err := destination.Send(errorFrame(message)); err != nil {
				return err
			}
			return status.Error(codes.Unavailable, message)
		default:
			_ = destination.Send(errorFrame("unexpected tunnel control frame"))
			return status.Error(codes.InvalidArgument, "unexpected tunnel control frame")
		}
	}
}

func closeWriteFrame() *srpv1.TunnelFrame {
	return &srpv1.TunnelFrame{Payload: &srpv1.TunnelFrame_CloseWrite{CloseWrite: true}}
}

func errorFrame(message string) *srpv1.TunnelFrame {
	return &srpv1.TunnelFrame{Payload: &srpv1.TunnelFrame_Error{Error: &srpv1.TunnelError{Message: message}}}
}

func (s *GRPCServer) authenticatedSession(ctx context.Context, sourceIP, rpc string) (*Session, error) {
	values := metadata.ValueFromIncomingContext(ctx, "authorization")
	if len(values) == 0 || !strings.HasPrefix(values[0], "Bearer ") {
		s.denials.Warn("authentication.failed", sourceIP, "connection key missing", "rpc", rpc,
			"attribution_mode", s.attributor.Mode())
		return nil, status.Error(codes.Unauthenticated, "connection key is required")
	}
	secret := strings.TrimPrefix(values[0], "Bearer ")
	if secret == "" {
		s.denials.Warn("authentication.failed", sourceIP, "connection key missing", "rpc", rpc,
			"attribution_mode", s.attributor.Mode())
		return nil, status.Error(codes.Unauthenticated, "connection key is required")
	}
	session, err := s.manager.Lookup(secret)
	if err != nil {
		s.denials.Warn("authentication.failed", sourceIP, "connection key rejected", "rpc", rpc,
			"attribution_mode", s.attributor.Mode())
		return nil, status.Error(codes.Unauthenticated, "invalid or expired connection key")
	}
	return session, nil
}

func (s *GRPCServer) validateEnrollment(ctx context.Context) error {
	if !s.enrollmentRequired {
		return nil
	}
	values := metadata.ValueFromIncomingContext(ctx, "x-srp-enrollment-key")
	if len(values) == 0 {
		return status.Error(codes.PermissionDenied, "enrollment key is required")
	}
	candidate := sha256.Sum256([]byte(values[0]))
	if subtle.ConstantTimeCompare(candidate[:], s.enrollmentHash[:]) != 1 {
		return status.Error(codes.PermissionDenied, "invalid enrollment key")
	}
	return nil
}

func (s *GRPCServer) resolveSource(ctx context.Context, rpc string) (string, error) {
	sourceIP, err := s.attributor.Resolve(ctx)
	if err == nil {
		return sourceIP, nil
	}
	s.denials.Warn("source.attribution.failed", "unknown", "client source attribution failed",
		"rpc", rpc, "attribution_mode", s.attributor.Mode())
	return "", status.Error(codes.PermissionDenied, "client source attribution failed")
}

func boundedLogID(value string) string {
	const maxLength = 128
	if len(value) <= maxLength {
		return value
	}
	return value[:maxLength] + "..."
}

func rpcError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrInvalidSession):
		return status.Error(codes.Unauthenticated, "invalid or expired connection key")
	case errors.Is(err, ErrSessionLimit), errors.Is(err, ErrRouteLimit), errors.Is(err, ErrConnectorLimit), errors.Is(err, ErrTunnelLimit),
		errors.Is(err, ErrSessionByteLimit), errors.Is(err, ErrSourceRateLimit), errors.Is(err, ErrSourceBlocked), errors.Is(err, ErrSourceGuardLimit):
		response := status.New(codes.ResourceExhausted, err.Error())
		var retryable interface{ RetryAfter() time.Duration }
		if errors.As(err, &retryable) && retryable.RetryAfter() > 0 {
			withDetails, detailsErr := response.WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(retryable.RetryAfter())})
			if detailsErr == nil {
				response = withDetails
			}
		}
		return response.Err()
	case errors.Is(err, ErrListenerExists), errors.Is(err, ErrTunnelAttached):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, ErrListenerUnavailable), errors.Is(err, ErrConnectorMissing):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, ErrTunnelMissing):
		return status.Error(codes.NotFound, err.Error())
	default:
		return status.Error(codes.InvalidArgument, fmt.Sprintf("request rejected: %v", err))
	}
}
