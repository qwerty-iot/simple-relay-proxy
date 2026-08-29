package relay

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	srpv1 "github.com/qwerty-iot/simple-relay-proxy/api/srp/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestCreateSessionEnrollmentPrecedesRateLimitAndReturnsRetryInfo(t *testing.T) {
	config := baseTestManagerConfig()
	config.SessionCreateLimitPerSource = 5
	config.SessionCreateWindow = time.Minute
	config.Limits.MaxSessions = 10
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	manager := testManagerWithConfig(t, config, logger)
	server := NewGRPCServer(manager, logger, "required-enrollment")
	request := &srpv1.CreateSessionRequest{Routes: testRoutes(), LifetimeSeconds: 1}

	for range 10 {
		ctx := metadata.NewIncomingContext(peerContext("192.0.2.10"), metadata.Pairs("x-srp-enrollment-key", "wrong-enrollment"))
		if _, err := server.CreateSession(ctx, request); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("invalid enrollment status = %s, error = %v", status.Code(err), err)
		}
	}
	var first *srpv1.CreateSessionResponse
	for index := range 5 {
		ctx := metadata.NewIncomingContext(peerContext("::ffff:192.0.2.10"), metadata.Pairs("x-srp-enrollment-key", "required-enrollment"))
		response, err := server.CreateSession(ctx, request)
		if err != nil {
			t.Fatalf("authorized creation %d error = %v", index+1, err)
		}
		if first == nil {
			first = response
		}
	}
	ctx := metadata.NewIncomingContext(peerContext("192.0.2.10"), metadata.Pairs("x-srp-enrollment-key", "required-enrollment"))
	_, err := server.CreateSession(ctx, request)
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("rate-limited status = %s, error = %v", status.Code(err), err)
	}
	foundRetry := false
	for _, detail := range status.Convert(err).Details() {
		if retry, ok := detail.(*errdetails.RetryInfo); ok && retry.GetRetryDelay().AsDuration() > 0 {
			foundRetry = true
		}
	}
	if !foundRetry {
		t.Fatalf("rate-limit response did not include RetryInfo: %v", status.Convert(err).Details())
	}

	badAuth := metadata.NewIncomingContext(peerContext("192.0.2.10"), metadata.Pairs("authorization", "Bearer rejected-connection-key"))
	_, _ = server.Status(badAuth, &srpv1.StatusRequest{})
	for _, credential := range []string{"required-enrollment", "wrong-enrollment", "rejected-connection-key", first.GetConnectionKey(), "Bearer"} {
		if strings.Contains(logs.String(), credential) {
			t.Fatalf("security logs leaked credential %q: %q", credential, logs.String())
		}
	}
	for _, event := range []string{"event=session.create.authentication_failed", "event=session.create.accepted", "event=session.create.rate_limited", "event=authentication.failed"} {
		if !strings.Contains(logs.String(), event) {
			t.Fatalf("security logs missing %q: %q", event, logs.String())
		}
	}
}

func TestGRPCServerUsesResolvedForwardedSource(t *testing.T) {
	config := baseTestManagerConfig()
	config.SessionCreateLimitPerSource = 5
	config.SessionCreateWindow = time.Minute
	manager := testManagerWithConfig(t, config, nil)
	attributor, err := NewSourceAttributor("forwarded", []string{"192.0.2.0/24"})
	if err != nil {
		t.Fatal(err)
	}
	server := NewGRPCServer(manager, nil, "", attributor)
	ctx := metadata.NewIncomingContext(peerContext("192.0.2.10"), metadata.Pairs("x-forwarded-for", "203.0.113.50"))
	response, err := server.CreateSession(ctx, &srpv1.CreateSessionRequest{Routes: testRoutes(), LifetimeSeconds: 1})
	if err != nil {
		t.Fatal(err)
	}
	session, err := manager.Lookup(response.GetConnectionKey())
	if err != nil {
		t.Fatal(err)
	}
	if session.creatorIP != "203.0.113.50" {
		t.Fatalf("creator IP = %q, want forwarded client", session.creatorIP)
	}

	missing := peerContext("192.0.2.10")
	if _, err := server.CreateSession(missing, &srpv1.CreateSessionRequest{Routes: testRoutes(), LifetimeSeconds: 1}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("missing forwarded attribution status = %s, error = %v", status.Code(err), err)
	}
}

func TestPumpFramesChecksQuotaBeforeForwarding(t *testing.T) {
	source := &scriptedFrameStream{received: []*srpv1.TunnelFrame{{
		Payload: &srpv1.TunnelFrame_Data{Data: []byte("not-forwarded")},
	}}}
	destination := &scriptedFrameStream{}
	err := pumpFrames(source, destination, func(uint64) error { return ErrSessionByteLimit })
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("pumpFrames() status = %s, error = %v", status.Code(err), err)
	}
	if len(destination.sent) != 1 || destination.sent[0].GetError() == nil || destination.sent[0].GetData() != nil {
		t.Fatalf("over-limit payload was forwarded: %#v", destination.sent)
	}
}

func TestReceiveFirstTunnelFrameHasDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	stream := &blockingFrameReceiver{ctx: ctx}
	started := time.Now()
	_, err := receiveFirstTunnelFrame(stream, 20*time.Millisecond)
	cancel()
	if !errors.Is(err, errTunnelFirstFrameTimeout) {
		t.Fatalf("receiveFirstTunnelFrame() error = %v, want deadline", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("first-frame deadline took %s", elapsed)
	}
}

type scriptedFrameStream struct {
	received []*srpv1.TunnelFrame
	sent     []*srpv1.TunnelFrame
}

type blockingFrameReceiver struct {
	ctx context.Context
}

func (s *blockingFrameReceiver) Context() context.Context { return s.ctx }

func (s *blockingFrameReceiver) Recv() (*srpv1.TunnelFrame, error) {
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}

func (s *scriptedFrameStream) Recv() (*srpv1.TunnelFrame, error) {
	if len(s.received) == 0 {
		return nil, io.EOF
	}
	frame := s.received[0]
	s.received = s.received[1:]
	return frame, nil
}

func (s *scriptedFrameStream) Send(frame *srpv1.TunnelFrame) error {
	if frame == nil {
		return errors.New("nil frame")
	}
	s.sent = append(s.sent, frame)
	return nil
}
