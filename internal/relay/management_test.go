package relay

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestManagementLookupAndSecurityHeaders(t *testing.T) {
	t.Parallel()
	manager := testManager(t)
	secret, session, err := manager.CreateSession(testRoutes(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.AttachListener(session, "listener", "192.0.2.10", "v1.2.3"); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.AttachConnector(session, "connector", "192.0.2.20", "v1.2.4"); err != nil {
		t.Fatal(err)
	}
	var ready atomic.Bool
	ready.Store(true)
	handler := NewManagementHandler(manager, &ready)

	form := url.Values{"secret": {secret}}
	request := httptest.NewRequest(http.MethodPost, "/lookup", strings.NewReader(form.Encode()))
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("lookup status = %d, body = %s", response.Code, response.Body.String())
	}
	body := response.Body.String()
	for _, expected := range []string{
		session.ID(), "192.0.2.10", "192.0.2.20", "127.0.0.1:9443",
		"v1.2.3", "v1.2.4", "Active agents", "/assets/srp-logo-light.png",
		"/assets/srp-logo-dark.png", "srp-server", "dev (commit unknown, built unknown)",
	} {
		if !strings.Contains(body, expected) {
			t.Fatalf("lookup body does not contain %q", expected)
		}
	}
	if strings.Contains(body, secret) {
		t.Fatal("management response echoed the Connection Key")
	}
	if response.Header().Get("Cache-Control") != "no-store" ||
		!strings.Contains(response.Header().Get("Content-Security-Policy"), "img-src 'self'") {
		t.Fatalf("missing security headers: %#v", response.Header())
	}
	for _, path := range []string{"/assets/srp-logo-light.png", "/assets/srp-logo-dark.png"} {
		assetRequest := httptest.NewRequest(http.MethodGet, path, nil)
		assetResponse := httptest.NewRecorder()
		handler.ServeHTTP(assetResponse, assetRequest)
		if assetResponse.Code != http.StatusOK || assetResponse.Header().Get("Content-Type") != "image/png" ||
			!bytes.HasPrefix(assetResponse.Body.Bytes(), []byte("\x89PNG\r\n\x1a\n")) {
			t.Fatalf("GET %s response = %d %q", path, assetResponse.Code, assetResponse.Header().Get("Content-Type"))
		}
		if assetResponse.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("GET %s missing no-store header", path)
		}
	}

	invalid := httptest.NewRequest(http.MethodPost, "/lookup", strings.NewReader("secret=not-valid"))
	invalid.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	invalidResponse := httptest.NewRecorder()
	handler.ServeHTTP(invalidResponse, invalid)
	if invalidResponse.Code != http.StatusNotFound || strings.Contains(invalidResponse.Body.String(), "not-valid") {
		t.Fatalf("invalid lookup = %d %q", invalidResponse.Code, invalidResponse.Body.String())
	}
}

func TestManagementHealthAndReadiness(t *testing.T) {
	t.Parallel()
	manager := testManager(t)
	var ready atomic.Bool
	handler := NewManagementHandler(manager, &ready)
	for _, test := range []struct {
		path string
		want int
	}{
		{path: "/healthz", want: http.StatusOK},
		{path: "/readyz", want: http.StatusServiceUnavailable},
	} {
		request := httptest.NewRequest(http.MethodGet, test.path, nil)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != test.want {
			t.Fatalf("GET %s status = %d, want %d", test.path, response.Code, test.want)
		}
	}
	ready.Store(true)
	request := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	data, _ := io.ReadAll(response.Result().Body)
	if response.Code != http.StatusOK || string(data) != "ready\n" {
		t.Fatalf("ready response = %d %q", response.Code, data)
	}
}
