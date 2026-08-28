package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"

	srpv1 "github.com/qwerty-iot/simple-relay-proxy/api/srp/v1"
)

const tunnelFrameSize = 32 * 1024

type tunnelClientStream interface {
	Send(*srpv1.TunnelFrame) error
	Recv() (*srpv1.TunnelFrame, error)
	CloseSend() error
}

func bridgeTCP(ctx context.Context, connection net.Conn, stream tunnelClientStream) error {
	type result struct{ err error }
	results := make(chan result, 2)
	go func() { results <- result{err: sendTCP(connection, stream)} }()
	go func() { results <- result{err: receiveTCP(connection, stream)} }()

	first := <-results
	if first.err != nil {
		_ = connection.Close()
		return first.err
	}
	select {
	case second := <-results:
		return second.err
	case <-ctx.Done():
		_ = connection.Close()
		return ctx.Err()
	}
}

func sendTCP(connection net.Conn, stream tunnelClientStream) error {
	defer stream.CloseSend()
	buffer := make([]byte, tunnelFrameSize)
	for {
		count, err := connection.Read(buffer)
		if count > 0 {
			data := append([]byte(nil), buffer[:count]...)
			if sendErr := stream.Send(&srpv1.TunnelFrame{Payload: &srpv1.TunnelFrame_Data{Data: data}}); sendErr != nil {
				return sendErr
			}
		}
		if errors.Is(err, io.EOF) {
			if sendErr := stream.Send(&srpv1.TunnelFrame{Payload: &srpv1.TunnelFrame_CloseWrite{CloseWrite: true}}); sendErr != nil {
				return sendErr
			}
			return nil
		}
		if err != nil {
			_ = stream.Send(&srpv1.TunnelFrame{Payload: &srpv1.TunnelFrame_Error{Error: &srpv1.TunnelError{Message: "local TCP read failed"}}})
			return err
		}
	}
}

func receiveTCP(connection net.Conn, stream tunnelClientStream) error {
	for {
		frame, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			closeLocalWrite(connection)
			return nil
		}
		if err != nil {
			return err
		}
		switch payload := frame.GetPayload().(type) {
		case *srpv1.TunnelFrame_Data:
			if err := writeAll(connection, payload.Data); err != nil {
				return err
			}
		case *srpv1.TunnelFrame_CloseWrite:
			if !payload.CloseWrite {
				return errors.New("received invalid close_write frame")
			}
			closeLocalWrite(connection)
			// Keep receiving until the server finishes the RPC. Returning here
			// lets the caller cancel the stream context before previously sent
			// frames have reached the peer, which can truncate a half-closed TCP
			// exchange.
			continue
		case *srpv1.TunnelFrame_Error:
			return fmt.Errorf("remote tunnel error: %s", payload.Error.GetMessage())
		default:
			return errors.New("received unexpected tunnel frame")
		}
	}
}

func writeAll(connection net.Conn, data []byte) error {
	for len(data) > 0 {
		count, err := connection.Write(data)
		if err != nil {
			return err
		}
		if count == 0 {
			return io.ErrUnexpectedEOF
		}
		data = data[count:]
	}
	return nil
}

func closeLocalWrite(connection net.Conn) {
	if halfCloser, ok := connection.(interface{ CloseWrite() error }); ok {
		_ = halfCloser.CloseWrite()
		return
	}
	_ = connection.Close()
}
