package client

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	srpv1 "github.com/qwerty-iot/simple-relay-proxy/api/srp/v1"
	"github.com/qwerty-iot/simple-relay-proxy/internal/relay"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func TestNormalizeServer(t *testing.T) {
	t.Parallel()
	tests := []struct {
		input      string
		wantTarget string
		wantName   string
		wantError  bool
	}{
		{input: "srp.example.com", wantTarget: "srp.example.com:443", wantName: "srp.example.com"},
		{input: "srp.example.com:7443", wantTarget: "srp.example.com:7443", wantName: "srp.example.com"},
		{input: "127.0.0.1", wantTarget: "127.0.0.1:443", wantName: "127.0.0.1"},
		{input: "[::1]", wantTarget: "[::1]:443", wantName: "::1"},
		{input: "[::1]:7443", wantTarget: "[::1]:7443", wantName: "::1"},
		{input: "https://srp.example.com", wantError: true},
		{input: "", wantError: true},
	}
	for _, test := range tests {
		t.Run(test.input, func(t *testing.T) {
			t.Parallel()
			target, name, err := normalizeServer(test.input)
			if test.wantError {
				if err == nil {
					t.Fatalf("normalizeServer(%q) unexpectedly succeeded", test.input)
				}
				return
			}
			if err != nil || target != test.wantTarget || name != test.wantName {
				t.Fatalf("normalizeServer(%q) = %q, %q, %v; want %q, %q", test.input, target, name, err, test.wantTarget, test.wantName)
			}
		})
	}
}

func TestTLSCustomCAAndExplicitSkipVerification(t *testing.T) {
	certificate, caPath := testServerCertificate(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	config := relay.DefaultManagerConfig()
	manager, err := relay.NewManager(config, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	secret, _, err := manager.CreateSession([]*srpv1.Route{{
		Protocol:      srpv1.Protocol_PROTOCOL_TCP,
		BindAddress:   "127.0.0.1:9443",
		TargetAddress: "127.0.0.1:443",
	}}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS12})))
	srpv1.RegisterRelayServer(server, relay.NewGRPCServer(manager, logger, ""))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	defer listener.Close()

	if _, err := GetStatus(context.Background(), listener.Addr().String(), secret, TransportConfig{}); err == nil {
		t.Fatal("GetStatus() unexpectedly trusted the private test CA")
	}
	if _, err := GetStatus(context.Background(), listener.Addr().String(), secret, TransportConfig{CAFile: caPath}); err != nil {
		t.Fatalf("GetStatus(custom CA) error = %v", err)
	}
	if _, err := GetStatus(context.Background(), listener.Addr().String(), secret, TransportConfig{InsecureSkipVerify: true}); err != nil {
		t.Fatalf("GetStatus(skip verification) error = %v", err)
	}
}

func testServerCertificate(t *testing.T) (tls.Certificate, string) {
	t.Helper()
	now := time.Now()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "SRP test CA"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCertificate, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serverTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    now.Add(-time.Minute),
		NotAfter:     now.Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
	}
	serverDER, err := x509.CreateCertificate(rand.Reader, serverTemplate, caCertificate, &serverKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	serverKeyDER, err := x509.MarshalPKCS8PrivateKey(serverKey)
	if err != nil {
		t.Fatal(err)
	}
	certificatePEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: serverDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: serverKeyDER})
	certificate, err := tls.X509KeyPair(certificatePEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	caPath := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(caPath) == "" {
		t.Fatal("empty CA path")
	}
	return certificate, caPath
}
