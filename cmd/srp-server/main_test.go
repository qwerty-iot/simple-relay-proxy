package main

import (
	"bytes"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/qwerty-iot/simple-relay-proxy/internal/relay"
)

func TestParseByteSize(t *testing.T) {
	for _, test := range []struct {
		input string
		want  uint64
	}{
		{input: "0", want: 0},
		{input: "1024", want: 1024},
		{input: "1KiB", want: 1 << 10},
		{input: "10GiB", want: 10 << 30},
		{input: " 2 tib ", want: 2 << 40},
	} {
		got, err := parseByteSize(test.input)
		if err != nil || got != test.want {
			t.Fatalf("parseByteSize(%q) = %d, %v; want %d", test.input, got, err, test.want)
		}
	}
	for _, invalid := range []string{"", "-1", "1GB", "1.5GiB", "18446744073709551615TiB"} {
		if _, err := parseByteSize(invalid); err == nil {
			t.Fatalf("parseByteSize(%q) unexpectedly succeeded", invalid)
		}
	}
}

func TestManagementHTTPServerBoundsRequests(t *testing.T) {
	server := newManagementHTTPServer(http.NewServeMux())
	if server.ReadHeaderTimeout.String() != "5s" || server.ReadTimeout.String() != "10s" ||
		server.WriteTimeout.String() != "10s" || server.IdleTimeout.String() != "1m0s" || server.MaxHeaderBytes != 16*1024 {
		t.Fatalf("management HTTP limits = %#v", server)
	}
}

func TestDisabledSecurityControlsAreLogged(t *testing.T) {
	config := relay.DefaultManagerConfig()
	config.SessionByteLimit = 0
	config.TunnelIdleTimeout = 0
	var output bytes.Buffer
	warnDisabledSecurityControls(slog.New(slog.NewTextHandler(&output, nil)), config, true)
	text := output.String()
	for _, control := range []string{"session byte quota", "tunnel idle timeout", "session enrollment authentication"} {
		if !strings.Contains(text, "control=\""+control+"\"") {
			t.Fatalf("disabled-control logs do not contain %q: %q", control, text)
		}
	}
	if strings.Contains(text, "listener activation timeout") {
		t.Fatalf("enabled control was logged as disabled: %q", text)
	}
}

func TestServerVersionIsLoggedAtStartup(t *testing.T) {
	t.Parallel()
	var output bytes.Buffer
	logServerVersion(slog.New(slog.NewTextHandler(&output, nil)))
	text := output.String()
	for _, expected := range []string{
		"event=server.starting",
		"version=dev",
		"commit=unknown",
		"build_time=unknown",
	} {
		if !strings.Contains(text, expected) {
			t.Fatalf("startup version log does not contain %q: %q", expected, text)
		}
	}
}
