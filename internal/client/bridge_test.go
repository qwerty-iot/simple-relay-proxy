package client

import (
	"io"
	"net"
	"sync"
	"testing"
	"time"

	srpv1 "github.com/qwerty-iot/simple-relay-proxy/api/srp/v1"
)

func TestReceiveTCPWaitsForStreamEndAfterCloseWrite(t *testing.T) {
	connection := &recordingHalfCloseConnection{closedWrite: make(chan struct{})}
	stream := &closeWriteThenEOFStream{
		secondReceive: make(chan struct{}),
		releaseEOF:    make(chan struct{}),
	}
	result := make(chan error, 1)
	go func() {
		result <- receiveTCP(connection, stream)
	}()

	select {
	case <-connection.closedWrite:
	case <-time.After(time.Second):
		t.Fatal("close_write was not applied to the TCP connection")
	}
	select {
	case <-stream.secondReceive:
	case <-time.After(time.Second):
		t.Fatal("receiveTCP did not wait for the stream to end")
	}
	select {
	case err := <-result:
		t.Fatalf("receiveTCP returned before stream EOF: %v", err)
	default:
	}

	close(stream.releaseEOF)
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("receiveTCP returned %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("receiveTCP did not return after stream EOF")
	}
}

type recordingHalfCloseConnection struct {
	net.Conn
	closedWrite chan struct{}
	once        sync.Once
}

func (c *recordingHalfCloseConnection) CloseWrite() error {
	c.once.Do(func() { close(c.closedWrite) })
	return nil
}

type closeWriteThenEOFStream struct {
	mu            sync.Mutex
	receiveCount  int
	secondReceive chan struct{}
	releaseEOF    chan struct{}
	once          sync.Once
}

func (*closeWriteThenEOFStream) Send(*srpv1.TunnelFrame) error { return nil }
func (*closeWriteThenEOFStream) CloseSend() error              { return nil }

func (s *closeWriteThenEOFStream) Recv() (*srpv1.TunnelFrame, error) {
	s.mu.Lock()
	s.receiveCount++
	receiveCount := s.receiveCount
	s.mu.Unlock()
	if receiveCount == 1 {
		return &srpv1.TunnelFrame{Payload: &srpv1.TunnelFrame_CloseWrite{CloseWrite: true}}, nil
	}
	s.once.Do(func() { close(s.secondReceive) })
	<-s.releaseEOF
	return nil, io.EOF
}
