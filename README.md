<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./srp-logo-dark.png">
  <source media="(prefers-color-scheme: light)" srcset="./srp-logo-light.png">
  <img alt="Simple Relay Proxy connecting two protected networks through a bidirectional relay" src="./srp-logo-light.png">
</picture>

# Simple Relay Proxy

Simple Relay Proxy (SRP) makes TCP services reachable through a short-lived, outbound-only relay. It is intended for temporary support, diagnostics, and access to a service that is reachable from one machine but not from another.

The project contains two static Go applications:

- `srp` runs in either `listen` mode beside the private targets or `connect` mode beside the consuming application.
- `srp-server` is the public rendezvous relay. It keeps all state in memory and also serves a private management page.

```text
application -> local port opened by `srp connect`
            -> TLS gRPC relay (`srp-server`)
            -> outbound `srp listen` agent
            -> private TCP target
```

The server never opens the route ports. For `tcp,:9443,10.100.10.10:443`, every `connect` process opens `:9443` on its own machine and the `listen` process dials `10.100.10.10:443`.

## Features

- Multiple TCP routes per expiring session.
- One source-side listener and multiple connector machines per session.
- A 256-bit bearer Connection Key; the server retains only its SHA-256 hash.
- gRPC/HTTP2 control and data streams on one client-facing port.
- Direct TLS or explicit plaintext h2c behind a TLS-terminating load balancer.
- TCP half-close propagation, bounded data frames, connection limits, and byte/tunnel statistics.
- No database, account system, installer, or cluster persistence.
- Windows amd64 and Linux amd64/arm64 binaries plus a multi-architecture server container.

UDP is reserved in the protocol for a future version but is rejected by v1.

## Install

Download the archive for your OS and architecture from the repository's GitHub Releases page, verify it with `SHA256SUMS`, and place `srp` or `srp-server` on `PATH`. The archives contain raw binaries, not installers.

To build locally with Go 1.25 or newer:

```bash
go build -o bin/srp ./cmd/srp
go build -o bin/srp-server ./cmd/srp-server
```

On Windows, use `bin/srp.exe` and `bin/srp-server.exe` as the output names.

## Quick start

### 1. Start a relay server

Production deployments should use a certificate whose SAN contains the hostname used by SRP clients:

```bash
srp-server \
  --grpc-listen :7443 \
  --management-listen 127.0.0.1:8080 \
  --tls-cert /run/secrets/tls.crt \
  --tls-key /run/secrets/tls.key
```

Expose the gRPC listener as `srp.qwerty-iot.com:443` using a TCP-passthrough load balancer, or connect directly to `:7443`. Keep the management listener private.

For local testing only, TLS can be disabled explicitly on both ends:

```bash
srp-server --plaintext --grpc-listen 127.0.0.1:7443 --management-listen 127.0.0.1:8080
```

### 2. Register routes near the private targets

```bash
srp listen \
  --server srp.qwerty-iot.com \
  --route tcp,:9443,10.100.10.10:443 \
  --route tcp,:9444,10.100.10.11:443 \
  --lifetime 4h
```

If the server is listening locally without TLS, add `--server 127.0.0.1:7443 --plaintext`.

The command validates every route, creates the session, and prints the key once:

```text
Connection Key: srp_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
Session: session_xxxxxxxxxxxxxxxx (expires 2026-08-28T19:00:00Z)
```

Leave this process running. It uses outbound gRPC connections only; it does not open the route bind ports on this machine.

### 3. Open the routes on a connector machine

```bash
srp connect --server srp.qwerty-iot.com --secret srp_xxxxx
```

The command validates the key and binds every configured route atomically. If one port cannot be opened, it closes the others and exits. Applications can then connect to local ports 9443 and 9444.

Using `:9443` binds all local interfaces. Prefer an explicit loopback address such as `127.0.0.1:9443` when remote machines do not need to reach the connector.

### 4. Inspect the session

```bash
srp status --server srp.qwerty-iot.com --secret srp_xxxxx
```

Status reports the routes, expiration, listener availability, connected-client count, active/total tunnels, and directional byte counters. Invalid and expired keys return a nonzero exit code.

## Client configuration

Generate a commented example:

```bash
srp sample-config
srp sample-config --output another.yaml
srp sample-config --output config.yaml --force
```

SRP never loads `config.yaml` implicitly. Supply it explicitly:

```bash
srp listen --config config.yaml
srp connect --config config.yaml
srp status --config config.yaml
```

For supported values, precedence is command flags, `SRP_*` environment variables, YAML, then built-in defaults. Repeated `--route` flags replace the YAML route list rather than appending to it.

Supported environment variables are:

- `SRP_SERVER`
- `SRP_SECRET`
- `SRP_ENROLLMENT_KEY`
- `SRP_LIFETIME`
- `SRP_CA_FILE`
- `SRP_INSECURE_SKIP_VERIFY`
- `SRP_PLAINTEXT`

Use `SRP_SECRET` instead of `--secret` for unattended processes where command-line arguments may be visible. A YAML file containing a real key should be protected like a password.

The route form is `protocol,bind,target`. Only `tcp` is accepted. Bind and target values must be valid `host:port` pairs; bracket IPv6 addresses, for example `tcp,[::1]:9443,[fd00::10]:443`.

## TLS and load balancers

Direct TLS is the default and recommended server mode. Clients use system certificate roots, with these explicit alternatives:

- `--ca-file private-ca.pem` adds a private CA.
- `--insecure-skip-verify` retains encryption but disables identity verification; use it only for development.
- `--plaintext` disables TLS entirely and should only be used on a trusted development network.

For TLS termination at a load balancer, run `srp-server --plaintext` inside the trusted network and configure the load balancer to accept TLS/HTTP2 gRPC and forward plaintext HTTP/2 (h2c) to port 7443. Clients still use normal TLS to the public hostname and do **not** set `--plaintext`. Ordinary HTTP/1 reverse proxies are not sufficient because SRP uses long-lived server and bidirectional gRPC streams.

The repository includes a ready-to-adapt [Traefik `IngressRoute` example](deploy/kubernetes/traefik-example.yaml). It configures routes for an existing Traefik installation only; it does not install or modify Traefik, its CRDs, RBAC, entrypoints, Services, or load balancers.

gRPC keepalive detects dead transports and helps keep idle control streams alive. Ensure any load-balancer idle timeout accommodates long-lived gRPC traffic.

## Server operation

Run `srp-server --help` for the complete option list. Important defaults are:

| Setting | Default |
| --- | ---: |
| gRPC listener | `:7443` |
| Private management listener | `:8080` |
| Default session lifetime | `4h` |
| Allowed lifetime | `1m` through `24h` |
| Listener reconnect grace | `30s` |
| Tunnel pairing timeout | `15s` |
| Sessions | 1,000 |
| Routes per session | 16 |
| Connectors per session | 32 |
| Active tunnels per session | 128 |
| Active tunnels globally | 1,024 |

All limits and durations are configurable with server flags. Interactions are logged to stdout using session/tunnel IDs and observed peer addresses. Connection Keys are never logged.

### Optional enrollment key

Session creation is open by default. To restrict who can run `srp listen`, put one server-wide enrollment key in a protected file:

```bash
srp-server ... --enrollment-key-file /run/secrets/srp-enrollment-key
SRP_ENROLLMENT_KEY='the-enrollment-key' srp listen ...
```

This key controls session creation only. The generated Connection Key remains the capability for listener attachment, connecting, status, and management lookup.

### Management page

Open the management port and enter a Connection Key to view its active session. The page exposes no session list and sends `Cache-Control: no-store`; lookups use POST so keys do not appear in URLs.

```bash
curl http://127.0.0.1:8080/healthz
curl http://127.0.0.1:8080/readyz
```

The management server is plain HTTP. Keep it on loopback, a private subnet, or a protected Kubernetes network. Observed addresses may be NAT or load-balancer addresses.

## Kubernetes

The supplied manifest creates a ClusterIP Service and a one-replica StatefulSet. It deliberately creates no public LoadBalancer, Ingress, PVC, or certificate:

```bash
kubectl create secret tls srp-server-tls \
  --cert=server.crt \
  --key=server.key

kubectl apply -f deploy/kubernetes/srp-server.yaml
kubectl rollout status statefulset/srp-server
```

The container runs as UID/GID 65532 with no Linux capabilities and a read-only root filesystem. Health and readiness probes use private port 8080.

### Existing Traefik configuration example

The example in `deploy/kubernetes/traefik-example.yaml` assumes that Traefik already watches the SRP namespace and provides these entrypoints:

- `https`: public port 443 with TLS termination.
- `http-internal`: an internal-only HTTP listener.

It routes only ``Host(`srp.qwerty-iot.com`) && PathPrefix(`/srp.v1.Relay/`)`` from the public entrypoint to `srp-server:7443` using h2c. These are the native generated gRPC paths, so the CLI needs no path option and Traefik must not strip or rewrite the prefix. Public `/`, `/lookup`, `/healthz`, and `/readyz` requests do not match this router.

The second route sends the same host at `/` from `http-internal` to `srp-server:8080`. This makes the management page and its native lookup and probe paths available through the internal listener only.

The supplied StatefulSet remains the portable direct-TLS deployment. For the Traefik termination model, adapt your workload so the gRPC listener uses trusted-cluster plaintext instead of mounting the certificate in `srp-server`:

```yaml
args:
  - --grpc-listen=:7443
  - --management-listen=:8080
  - --plaintext
```

Do not combine `--plaintext` with `--tls-cert` or `--tls-key`. The `srp-server-tls` Secret in the example is consumed by Traefik for the public certificate; adjust the host, Secret name, namespace, ingress class, and entrypoint names before applying the sample. Clients continue to verify normal TLS at `srp.qwerty-iot.com:443` and must not use client `--plaintext`.

After reviewing the sample against the existing Traefik installation, apply it in the same namespace as the `srp-server` Service:

```bash
kubectl apply -f deploy/kubernetes/traefik-example.yaml
```

For a manual routing smoke test, create a listener session against the public hostname, then use its printed key from separate terminals:

```bash
srp listen --server srp.qwerty-iot.com \
  --route tcp,127.0.0.1:9443,127.0.0.1:9000

SRP_SECRET='srp_...' srp status --server srp.qwerty-iot.com
SRP_SECRET='srp_...' srp connect --server srp.qwerty-iot.com
```

Confirm that the public root does not render the SRP management page (with only this sample route it normally returns Traefik's 404), and query health through the internal entrypoint:

```bash
curl -i https://srp.qwerty-iot.com/

INTERNAL_TRAEFIK_ADDRESS=10.0.0.20
curl -H 'Host: srp.qwerty-iot.com' \
  "http://${INTERNAL_TRAEFIK_ADDRESS}:8082/healthz"
```

Because Traefik terminates the client transport, management statistics normally report the Traefik peer address rather than the connector or listener's original address.

To inspect management without exposing it:

```bash
kubectl port-forward service/srp-server 8080:8080
```

For the standard direct-TLS deployment, expose Service port 7443 using a cluster-appropriate TCP-passthrough load balancer. The mounted certificate must match the public hostname.

The StatefulSet is intentionally fixed at one replica. Because there is no database or shared coordination, every server restart invalidates all sessions, keys, connectors, and active tunnels. The StatefulSet provides process restart behavior, not persistence or high availability.

## Security model and limitations

- A Connection Key is a high-entropy bearer capability. Anyone who has it can attach as the listener, open connector routes, query status, or use the management lookup.
- The relay sees proxied bytes in memory. SRP does not add end-to-end encryption between the two agents; application TLS, such as the proxied HTTPS examples, remains end to end.
- The target sees the listener agent's network address, not the original connector application's source address.
- The management page contains private topology and client addresses and must not be publicly exposed.
- An unexpected listener disconnect keeps the session available for a 30-second reconnect window. New tunnels fail during that window. A graceful listener shutdown revokes the session immediately.
- Active tunnels end at the session lifetime even if data is still flowing.
- Server restarts lose all state by design.

## Development

```bash
go test ./...
go test -race ./...
go vet ./...
go build ./cmd/srp ./cmd/srp-server
docker build -t srp-server:dev .
kubectl apply --dry-run=client --validate=false -f deploy/kubernetes/srp-server.yaml
```

The protobuf source and generated Go stubs are committed. Regenerate them with pinned compiler/plugin versions:

```bash
go run ./tools/protogen
```

On Windows, `tools/generate-proto.ps1` is a convenience wrapper. Tools are downloaded into the ignored `.tools` directory, not installed system-wide.

## Releases

Pushing a `v*` tag runs the release workflow. It publishes separate `srp` and `srp-server` archives for Linux amd64, Linux arm64, and Windows amd64; a `SHA256SUMS` file; and the multi-architecture image:

```text
ghcr.io/qwerty-iot/simple-relay-proxy-server:<tag>
ghcr.io/qwerty-iot/simple-relay-proxy-server:latest
```

Version, Git commit, and build time are injected into both applications and can be read with `srp version` or `srp-server --version`.

## Troubleshooting

- **Certificate verification failed:** ensure the public hostname is in the certificate SAN and use `--ca-file` for a private CA.
- **Transport is closing / unavailable:** verify HTTP/2 support, TLS termination mode, load-balancer idle timeouts, and that the listener is still connected.
- **A connector cannot bind a route:** another local process already owns the port, or the chosen address is unavailable. No partial route set remains open.
- **A key stopped working after a pod restart:** this is expected for the in-memory v1 server; create a new listener session.
- **A tunnel opens but the target is unavailable:** test target DNS/routing from the `srp listen` machine, which is where target connections originate.
