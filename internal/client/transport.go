package client

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
)

type TransportConfig struct {
	CAFile             string
	InsecureSkipVerify bool
	Plaintext          bool
}

func Dial(server string, config TransportConfig) (*grpc.ClientConn, error) {
	target, serverName, err := normalizeServer(server)
	if err != nil {
		return nil, err
	}
	var transportCredentials credentials.TransportCredentials
	if config.Plaintext {
		if config.CAFile != "" || config.InsecureSkipVerify {
			return nil, errors.New("plaintext cannot be combined with CA or skip-verification settings")
		}
		transportCredentials = insecure.NewCredentials()
	} else {
		tlsConfig := &tls.Config{
			MinVersion:         tls.VersionTLS12,
			ServerName:         serverName,
			InsecureSkipVerify: config.InsecureSkipVerify, // Explicit development-only option from the CLI.
		}
		if config.CAFile != "" {
			roots, err := x509.SystemCertPool()
			if err != nil || roots == nil {
				roots = x509.NewCertPool()
			}
			certificateData, err := os.ReadFile(config.CAFile)
			if err != nil {
				return nil, fmt.Errorf("read CA file %q: %w", config.CAFile, err)
			}
			if !roots.AppendCertsFromPEM(certificateData) {
				return nil, fmt.Errorf("CA file %q contains no PEM certificates", config.CAFile)
			}
			tlsConfig.RootCAs = roots
		}
		transportCredentials = credentials.NewTLS(tlsConfig)
	}

	connection, err := grpc.NewClient(
		target,
		grpc.WithTransportCredentials(transportCredentials),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 20 * time.Second, Timeout: 10 * time.Second, PermitWithoutStream: true}),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64*1024), grpc.MaxCallSendMsgSize(64*1024)),
	)
	if err != nil {
		return nil, fmt.Errorf("configure gRPC connection to %s: %w", target, err)
	}
	return connection, nil
}

func normalizeServer(server string) (target string, serverName string, err error) {
	server = strings.TrimSpace(server)
	if server == "" {
		return "", "", errors.New("server is required")
	}
	if strings.Contains(server, "://") {
		return "", "", errors.New("server must be host or host:port, without a URL scheme")
	}
	if host, port, splitErr := net.SplitHostPort(server); splitErr == nil {
		if host == "" || port == "" {
			return "", "", fmt.Errorf("invalid server address %q", server)
		}
		return server, strings.Trim(host, "[]"), nil
	}
	if parsedIP := net.ParseIP(strings.Trim(server, "[]")); parsedIP != nil {
		host := strings.Trim(server, "[]")
		return net.JoinHostPort(host, "443"), host, nil
	}
	if strings.Contains(server, ":") {
		return "", "", fmt.Errorf("invalid server address %q; IPv6 addresses must be bracketed when a port is present", server)
	}
	return net.JoinHostPort(server, "443"), server, nil
}

func authContext(ctx context.Context, secret string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+secret)
}

func enrollmentContext(ctx context.Context, enrollmentKey string) context.Context {
	if enrollmentKey == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, "x-srp-enrollment-key", enrollmentKey)
}

func randomClientID(prefix string) (string, error) {
	value := make([]byte, 12)
	if _, err := rand.Read(value); err != nil {
		return "", fmt.Errorf("generate client ID: %w", err)
	}
	return prefix + base64.RawURLEncoding.EncodeToString(value), nil
}
