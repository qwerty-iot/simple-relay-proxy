package relay

import (
	"fmt"
	"html/template"
	"net/http"
	"sync/atomic"
	"time"

	srpassets "github.com/qwerty-iot/simple-relay-proxy"
	srpv1 "github.com/qwerty-iot/simple-relay-proxy/api/srp/v1"
	"github.com/qwerty-iot/simple-relay-proxy/internal/version"
)

type ManagementServer struct {
	manager  *Manager
	ready    *atomic.Bool
	template *template.Template
	version  string
}

type managementView struct {
	Found         bool
	Message       string
	Status        *srpv1.StatusResponse
	CreatedAt     string
	ExpiresAt     string
	Remaining     string
	ServerVersion string
}

func NewManagementHandler(manager *Manager, ready *atomic.Bool) http.Handler {
	server := &ManagementServer{
		manager: manager,
		ready:   ready,
		version: version.String(),
		template: template.Must(template.New("management").Funcs(template.FuncMap{
			"bytes": formatBytes,
			"time": func(unix int64) string {
				return time.Unix(unix, 0).UTC().Format(time.RFC3339)
			},
		}).Parse(managementHTML)),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", server.health)
	mux.HandleFunc("GET /readyz", server.readiness)
	mux.HandleFunc("GET /assets/srp-logo-light.png", servePNG(srpassets.LogoLightPNG))
	mux.HandleFunc("GET /assets/srp-logo-dark.png", servePNG(srpassets.LogoDarkPNG))
	mux.HandleFunc("GET /", server.index)
	mux.HandleFunc("POST /lookup", server.lookup)
	return securityHeaders(mux)
}

func servePNG(data []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "image/png")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
	}
}

func (s *ManagementServer) health(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (s *ManagementServer) readiness(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if s.ready != nil && !s.ready.Load() {
		http.Error(w, "not ready", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ready\n"))
}

func (s *ManagementServer) index(w http.ResponseWriter, _ *http.Request) {
	s.render(w, managementView{})
}

func (s *ManagementServer) lookup(w http.ResponseWriter, request *http.Request) {
	request.Body = http.MaxBytesReader(w, request.Body, 4096)
	if err := request.ParseForm(); err != nil {
		s.renderStatus(w, http.StatusBadRequest, managementView{Message: "The lookup request was invalid."})
		return
	}
	secret := request.PostForm.Get("secret")
	statusResponse, err := s.manager.SnapshotBySecret(secret)
	if err != nil {
		s.renderStatus(w, http.StatusNotFound, managementView{Message: "No active session matched that Connection Key."})
		return
	}
	now := time.Now().UTC()
	expires := time.Unix(statusResponse.GetExpiresAtUnix(), 0).UTC()
	remaining := expires.Sub(now).Round(time.Second)
	if remaining < 0 {
		remaining = 0
	}
	s.render(w, managementView{
		Found:     true,
		Status:    statusResponse,
		CreatedAt: time.Unix(statusResponse.GetCreatedAtUnix(), 0).UTC().Format(time.RFC3339),
		ExpiresAt: expires.Format(time.RFC3339),
		Remaining: remaining.String(),
	})
}

func (s *ManagementServer) render(w http.ResponseWriter, view managementView) {
	s.renderStatus(w, http.StatusOK, view)
}

func (s *ManagementServer) renderStatus(w http.ResponseWriter, code int, view managementView) {
	view.ServerVersion = s.version
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(code)
	if err := s.template.Execute(w, view); err != nil {
		return
	}
}

func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; img-src 'self'; style-src 'unsafe-inline'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		next.ServeHTTP(w, r)
	})
}

func formatBytes(value uint64) string {
	const unit = 1024
	if value < unit {
		return fmt.Sprintf("%d B", value)
	}
	divisor, exponent := uint64(unit), 0
	for amount := value / unit; amount >= unit; amount /= unit {
		divisor *= unit
		exponent++
	}
	return fmt.Sprintf("%.1f %ciB", float64(value)/float64(divisor), "KMGTPE"[exponent])
}

const managementHTML = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>Simple Relay Proxy</title>
  <style>
    :root { color-scheme: light dark; font-family: system-ui, sans-serif; }
    body { max-width: 960px; margin: 3rem auto; padding: 0 1rem; }
    .brand { margin-bottom: 1.5rem; }
    .logo { display: block; width: min(100%, 586px); height: auto; }
    form { display: flex; gap: .5rem; margin: 1.5rem 0; }
    input { flex: 1; padding: .65rem; font-family: ui-monospace, monospace; }
    button { padding: .65rem 1rem; }
    table { border-collapse: collapse; width: 100%; margin: 1rem 0 2rem; }
    th, td { border-bottom: 1px solid #8886; padding: .55rem; text-align: left; vertical-align: top; }
    dt { font-weight: 700; } dd { margin: 0 0 .8rem; }
    .notice { padding: .8rem; border: 1px solid #c66; border-radius: .35rem; }
    code { font-family: ui-monospace, monospace; }
    footer { margin-top: 3rem; opacity: .7; font-size: .9rem; }
  </style>
</head>
<body>
  <header class="brand">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="/assets/srp-logo-dark.png">
      <img class="logo" src="/assets/srp-logo-light.png" alt="Simple Relay Proxy">
    </picture>
    <h1>Session management</h1>
  </header>
  <p>Look up one active in-memory session. This management endpoint should remain private.</p>
  <form method="post" action="/lookup" autocomplete="off">
    <input type="password" name="secret" aria-label="Connection Key" placeholder="srp_..." required>
    <button type="submit">Look up</button>
  </form>
  {{if .Message}}<p class="notice">{{.Message}}</p>{{end}}
  {{if .Found}}
    <h2>Session <code>{{.Status.SessionId}}</code></h2>
    <dl>
      <dt>Created</dt><dd>{{.CreatedAt}}</dd>
      <dt>Expires</dt><dd>{{.ExpiresAt}} ({{.Remaining}} remaining)</dd>
      <dt>Listener</dt><dd>{{if .Status.ListenerConnected}}connected{{else}}disconnected{{end}}{{if .Status.ListenerObservedIp}} — {{.Status.ListenerObservedIp}}{{end}} — version <code>{{if .Status.ListenerVersion}}{{.Status.ListenerVersion}}{{else}}unknown{{end}}</code></dd>
      <dt>Connected clients</dt><dd>{{len .Status.Connectors}}</dd>
      <dt>Tunnels</dt><dd>{{.Status.ActiveTunnels}} active / {{.Status.TotalTunnels}} total</dd>
      <dt>Traffic</dt><dd>{{bytes .Status.BytesToTarget}} to targets / {{bytes .Status.BytesToConnector}} to connectors</dd>
      <dt>Session quota</dt><dd>{{bytes .Status.BytesTotal}} admitted{{if .Status.MaxBytesPerSession}} / {{bytes .Status.MaxBytesPerSession}}{{else}} (disabled){{end}}</dd>
    </dl>
    <h3>Routes</h3>
    <table><thead><tr><th>ID</th><th>Protocol</th><th>Connect-side bind</th><th>Listener-side target</th></tr></thead>
    <tbody>{{range .Status.Routes}}<tr><td><code>{{.Id}}</code></td><td>TCP</td><td><code>{{.BindAddress}}</code></td><td><code>{{.TargetAddress}}</code></td></tr>{{end}}</tbody></table>
    <h3>Active agents</h3>
    {{if or .Status.ListenerConnected .Status.Connectors}}
    <table><thead><tr><th>Role</th><th>ID</th><th>Version</th><th>Observed IP</th><th>Connected</th></tr></thead>
    <tbody>
      {{if .Status.ListenerConnected}}<tr><td>listener</td><td>—</td><td><code>{{if .Status.ListenerVersion}}{{.Status.ListenerVersion}}{{else}}unknown{{end}}</code></td><td>{{.Status.ListenerObservedIp}}</td><td>current</td></tr>{{end}}
      {{range .Status.Connectors}}<tr><td>connector</td><td><code>{{.Id}}</code></td><td><code>{{if .ClientVersion}}{{.ClientVersion}}{{else}}unknown{{end}}</code></td><td>{{.ObservedIp}}</td><td>{{time .ConnectedAtUnix}}</td></tr>{{end}}
    </tbody></table>
    {{else}}<p>No listener or connector agents are currently attached.</p>{{end}}
  {{end}}
  <footer>srp-server <code>{{.ServerVersion}}</code></footer>
</body>
</html>`
