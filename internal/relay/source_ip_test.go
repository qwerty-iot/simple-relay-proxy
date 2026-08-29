package relay

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/netip"
	"testing"
	"time"

	proxyproto "github.com/pires/go-proxyproto"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

func TestSourceAttributorConfiguration(t *testing.T) {
	if _, err := NewSourceAttributor("forwarded", nil); err == nil {
		t.Fatal("forwarded mode accepted no trusted proxy CIDRs")
	}
	if _, err := NewSourceAttributor("proxy-v2", nil); err == nil {
		t.Fatal("proxy-v2 mode accepted no trusted proxy CIDRs")
	}
	if _, err := NewSourceAttributor("unknown", []string{"127.0.0.0/8"}); err == nil {
		t.Fatal("unknown mode was accepted")
	}
	attributor, err := NewSourceAttributor("forwarded", []string{"::ffff:192.0.2.0/120"})
	if err != nil {
		t.Fatal(err)
	}
	if !attributor.isTrusted(mustAddress(t, "192.0.2.10")) {
		t.Fatal("IPv4-mapped trusted prefix was not normalized")
	}
}

func TestSourceAttributorDirectIgnoresForwardingMetadata(t *testing.T) {
	attributor, err := NewSourceAttributor("direct", nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := peerContext("192.0.2.10")
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("x-forwarded-for", "198.51.100.50"))
	got, err := attributor.Resolve(ctx)
	if err != nil || got != "192.0.2.10" {
		t.Fatalf("Resolve() = %q, %v; want direct peer", got, err)
	}
}

func TestSourceAttributorForwardedChain(t *testing.T) {
	attributor, err := NewSourceAttributor("forwarded", []string{"192.0.2.0/24", "198.51.100.0/24"})
	if err != nil {
		t.Fatal(err)
	}

	t.Run("trusted chain resolves right to left", func(t *testing.T) {
		ctx := peerContext("192.0.2.10")
		ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("x-forwarded-for", "203.0.113.7, 198.51.100.9"))
		got, resolveErr := attributor.Resolve(ctx)
		if resolveErr != nil || got != "203.0.113.7" {
			t.Fatalf("Resolve() = %q, %v; want 203.0.113.7", got, resolveErr)
		}
	})

	t.Run("repeated forwarding fields preserve chain order", func(t *testing.T) {
		ctx := peerContext("192.0.2.10")
		ctx = metadata.NewIncomingContext(ctx, metadata.MD{
			"x-forwarded-for": []string{"203.0.113.11", "198.51.100.9"},
		})
		got, resolveErr := attributor.Resolve(ctx)
		if resolveErr != nil || got != "203.0.113.11" {
			t.Fatalf("Resolve() = %q, %v; want 203.0.113.11", got, resolveErr)
		}
	})

	t.Run("untrusted peer cannot spoof", func(t *testing.T) {
		ctx := peerContext("203.0.113.8")
		ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("x-forwarded-for", "198.51.100.99"))
		got, resolveErr := attributor.Resolve(ctx)
		if resolveErr != nil || got != "203.0.113.8" {
			t.Fatalf("Resolve() = %q, %v; want direct untrusted peer", got, resolveErr)
		}
	})

	for _, test := range []struct {
		name   string
		header string
	}{
		{name: "missing"},
		{name: "malformed", header: "not-an-ip"},
		{name: "zone scoped", header: "fe80::1%spoofed-zone"},
		{name: "all trusted", header: "198.51.100.9"},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := peerContext("192.0.2.10")
			if test.header != "" {
				ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("x-forwarded-for", test.header))
			}
			if _, resolveErr := attributor.Resolve(ctx); !errors.Is(resolveErr, ErrClientIPAttribution) {
				t.Fatalf("Resolve() error = %v, want attribution failure", resolveErr)
			}
		})
	}
}

func TestProxyV2ListenerPolicyAndHeaderValidation(t *testing.T) {
	attributor, err := NewSourceAttributor("proxy-v2", []string{"127.0.0.0/8"})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	wrapped, err := attributor.WrapListener(raw)
	if err != nil {
		t.Fatal(err)
	}

	client, err := net.Dial("tcp", raw.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	header := &proxyproto.Header{
		Version:           2,
		Command:           proxyproto.PROXY,
		TransportProtocol: proxyproto.TCPv4,
		SourceAddr:        &net.TCPAddr{IP: net.ParseIP("203.0.113.9"), Port: 4321},
		DestinationAddr:   &net.TCPAddr{IP: net.ParseIP("192.0.2.20"), Port: 7443},
	}
	if _, err := header.WriteTo(client); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	server, err := wrapped.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	buffer := make([]byte, 1)
	if _, err := server.Read(buffer); err != nil {
		t.Fatal(err)
	}
	if got := server.RemoteAddr().String(); got != "203.0.113.9:4321" {
		t.Fatalf("RemoteAddr() = %q, want PROXY source", got)
	}
	_ = client.Close()
}

func TestProxyV2HeaderPrecedesTLS(t *testing.T) {
	attributor, err := NewSourceAttributor("proxy-v2", []string{"127.0.0.0/8"})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	wrapped, err := attributor.WrapListener(raw)
	if err != nil {
		t.Fatal(err)
	}
	certificate := testTLSCertificate(t)
	serverResult := make(chan error, 1)
	go func() {
		connection, acceptErr := wrapped.Accept()
		if acceptErr != nil {
			serverResult <- acceptErr
			return
		}
		defer connection.Close()
		serverTLS := tls.Server(connection, &tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS12})
		if handshakeErr := serverTLS.Handshake(); handshakeErr != nil {
			serverResult <- handshakeErr
			return
		}
		if got := serverTLS.RemoteAddr().String(); got != "203.0.113.10:5432" {
			serverResult <- errors.New("TLS server did not retain the PROXY source address")
			return
		}
		serverResult <- nil
	}()

	client, err := net.Dial("tcp", raw.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	header := &proxyproto.Header{
		Version: 2, Command: proxyproto.PROXY, TransportProtocol: proxyproto.TCPv4,
		SourceAddr:      &net.TCPAddr{IP: net.ParseIP("203.0.113.10"), Port: 5432},
		DestinationAddr: &net.TCPAddr{IP: net.ParseIP("192.0.2.20"), Port: 7443},
	}
	if _, err := header.WriteTo(client); err != nil {
		t.Fatal(err)
	}
	clientTLS := tls.Client(client, &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS12}) //nolint:gosec // throwaway test certificate
	if err := clientTLS.Handshake(); err != nil {
		t.Fatalf("TLS handshake after PROXY v2 header: %v", err)
	}
	if err := <-serverResult; err != nil {
		t.Fatal(err)
	}
}

func TestProxyV2RejectsMissingV1LocalMalformedAndUntrusted(t *testing.T) {
	for _, test := range []struct {
		name  string
		write func(net.Conn) error
	}{
		{name: "missing", write: func(connection net.Conn) error {
			_, err := connection.Write([]byte{0x16, 0x03, 0x03})
			return err
		}},
		{name: "v1", write: func(connection net.Conn) error {
			_, err := (&proxyproto.Header{
				Version: 1, Command: proxyproto.PROXY, TransportProtocol: proxyproto.TCPv4,
				SourceAddr:      &net.TCPAddr{IP: net.ParseIP("203.0.113.1"), Port: 1234},
				DestinationAddr: &net.TCPAddr{IP: net.ParseIP("192.0.2.1"), Port: 7443},
			}).WriteTo(connection)
			return err
		}},
		{name: "local", write: func(connection net.Conn) error {
			_, err := (&proxyproto.Header{Version: 2, Command: proxyproto.LOCAL, TransportProtocol: proxyproto.UNSPEC}).WriteTo(connection)
			return err
		}},
		{name: "malformed", write: func(connection net.Conn) error {
			_, err := connection.Write(append(append([]byte(nil), proxyproto.SIGV2...), 0x31, 0x11, 0x00, 0x00))
			return err
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := proxyReadError(t, test.write); err == nil {
				t.Fatal("invalid PROXY connection was accepted")
			}
		})
	}

	attributor, err := NewSourceAttributor("proxy-v2", []string{"192.0.2.0/24"})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	wrapped, err := attributor.WrapListener(raw)
	if err != nil {
		t.Fatal(err)
	}
	acceptResult := make(chan error, 1)
	go func() {
		_, acceptErr := wrapped.Accept()
		acceptResult <- acceptErr
	}()
	client, err := net.Dial("tcp", raw.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	_ = client.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := client.Read(make([]byte, 1)); err == nil {
		t.Fatal("untrusted immediate peer connection remained open")
	}
	_ = client.Close()
	_ = raw.Close()
	if err := <-acceptResult; err == nil {
		t.Fatal("listener returned an untrusted connection")
	}
}

func proxyReadError(t *testing.T, write func(net.Conn) error) error {
	t.Helper()
	attributor, err := NewSourceAttributor("proxy-v2", []string{"127.0.0.0/8"})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	wrapped, err := attributor.WrapListener(raw)
	if err != nil {
		t.Fatal(err)
	}
	client, err := net.Dial("tcp", raw.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := write(client); err != nil {
		t.Fatal(err)
	}
	server, err := wrapped.Accept()
	if err != nil {
		return err
	}
	defer server.Close()
	_ = server.SetReadDeadline(time.Now().Add(time.Second))
	_, err = server.Read(make([]byte, 1))
	return err
}

func testTLSCertificate(t *testing.T) tls.Certificate {
	t.Helper()
	privateKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &privateKey.PublicKey, privateKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(privateKey)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := tls.X509KeyPair(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
	)
	if err != nil {
		t.Fatal(err)
	}
	return certificate
}

func peerContext(ip string) context.Context {
	return peer.NewContext(context.Background(), &peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP(ip), Port: 7443}})
}

func mustAddress(t *testing.T, value string) netip.Addr {
	t.Helper()
	address, err := netip.ParseAddr(value)
	if err != nil {
		t.Fatal(err)
	}
	return address
}
