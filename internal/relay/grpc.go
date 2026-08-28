package relay

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"time"

	srpv1 "github.com/qwerty-iot/simple-relay-proxy/api/srp/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

const maxTunnelFrameSize = 32 * 1024

type GRPCServer struct {
	srpv1.UnimplementedRelayServer
	manager            *Manager
	logger             *slog.Logger
	enrollmentRequired bool
	enrollmentHash     [32]byte
}

func NewGRPCServer(manager *Manager, logger *slog.Logger, enrollmentKey string) *GRPCServer {
	server := &GRPCServer{manager: manager, logger: logger}
	if enrollmentKey != "" {
		server.enrollmentRequired = true
		server.enrollmentHash = sha256.Sum256([]byte(enrollmentKey))
	}
	return server
}

func (s *GRPCServer) CreateSession(ctx context.Context, request *srpv1.CreateSessionRequest) (*srpv1.CreateSessionResponse, error) {
	if err := s.validateEnrollment(ctx); err != nil {
		return nil, err
	}
	if request.GetLifetimeSeconds() < 0 {
		return nil, status.Error(codes.InvalidArgument, "lifetime must be positive")
	}
	lifetime := time.Duration(request.GetLifetimeSeconds()) * time.Second
	secret, session, err := s.manager.CreateSession(request.GetRoutes(), lifetime)
	if err != nil {
		return nil, rpcError(err)
	}
	s.logger.Info("session registration accepted", "session_id", session.ID(), "observed_ip", observedIP(ctx))
	return &srpv1.CreateSessionResponse{
		ConnectionKey: secret,
		Session:       s.manager.SessionState(session),
	}, nil
}

func (s *GRPCServer) Listen(request *srpv1.ListenRequest, stream grpc.ServerStreamingServer[srpv1.ListenerEvent]) error {
	session, err := s.authenticatedSession(stream.Context())
	if err != nil {
		return err
	}
	subscription, err := s.manager.AttachListener(session, request.GetListenerId(), observedIP(stream.Context()))
	if err != nil {
		return rpcError(err)
	}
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
	session, err := s.authenticatedSession(stream.Context())
	if err != nil {
		return err
	}
	subscription, err := s.manager.AttachConnector(session, request.GetConnectorId(), observedIP(stream.Context()))
	if err != nil {
		return rpcError(err)
	}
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
	session, err := s.authenticatedSession(ctx)
	if err != nil {
		return nil, err
	}
	return s.manager.Snapshot(session), nil
}

func (s *GRPCServer) CloseSession(ctx context.Context, _ *srpv1.CloseSessionRequest) (*srpv1.CloseSessionResponse, error) {
	session, err := s.authenticatedSession(ctx)
	if err != nil {
		return nil, err
	}
	s.manager.CloseSession(session, "closed by listener")
	return &srpv1.CloseSessionResponse{}, nil
}

func (s *GRPCServer) Tunnel(stream grpc.BidiStreamingServer[srpv1.TunnelFrame, srpv1.TunnelFrame]) error {
	session, err := s.authenticatedSession(stream.Context())
	if err != nil {
		return err
	}
	first, err := stream.Recv()
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "receive tunnel open frame: %v", err)
	}
	open := first.GetOpen()
	if open == nil {
		return status.Error(codes.InvalidArgument, "the first tunnel frame must be open")
	}

	switch open.GetRole() {
	case srpv1.TunnelRole_TUNNEL_ROLE_CONNECTOR:
		return s.runConnectorTunnel(session, open, stream)
	case srpv1.TunnelRole_TUNNEL_ROLE_LISTENER:
		return s.runListenerTunnel(session, open, stream)
	default:
		return status.Error(codes.InvalidArgument, "invalid tunnel role")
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
	s.logger.Info("tunnel paired", "session_id", session.ID(), "tunnel_id", tunnel.ID(), "route_id", tunnel.Route().GetId())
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
		results <- pumpResult{err: pumpFrames(connector, listener, tunnel.AddBytesToTarget)}
	}()
	go func() {
		results <- pumpResult{err: pumpFrames(listener, connector, tunnel.AddBytesToConnector)}
	}()

	first := <-results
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

func pumpFrames(source, destination frameStream, addBytes func(uint64)) error {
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
			if err := destination.Send(&srpv1.TunnelFrame{Payload: &srpv1.TunnelFrame_Data{Data: data}}); err != nil {
				return err
			}
			addBytes(uint64(len(data)))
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

func (s *GRPCServer) authenticatedSession(ctx context.Context) (*Session, error) {
	values := metadata.ValueFromIncomingContext(ctx, "authorization")
	if len(values) == 0 || !strings.HasPrefix(values[0], "Bearer ") {
		return nil, status.Error(codes.Unauthenticated, "connection key is required")
	}
	secret := strings.TrimPrefix(values[0], "Bearer ")
	if secret == "" {
		return nil, status.Error(codes.Unauthenticated, "connection key is required")
	}
	session, err := s.manager.Lookup(secret)
	if err != nil {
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

func observedIP(ctx context.Context) string {
	peerInfo, ok := peer.FromContext(ctx)
	if !ok || peerInfo.Addr == nil {
		return "unknown"
	}
	address := peerInfo.Addr.String()
	host, _, err := net.SplitHostPort(address)
	if err == nil {
		return host
	}
	return address
}

func rpcError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrInvalidSession):
		return status.Error(codes.Unauthenticated, "invalid or expired connection key")
	case errors.Is(err, ErrSessionLimit), errors.Is(err, ErrRouteLimit), errors.Is(err, ErrConnectorLimit), errors.Is(err, ErrTunnelLimit):
		return status.Error(codes.ResourceExhausted, err.Error())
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
