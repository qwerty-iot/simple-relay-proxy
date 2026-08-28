<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./srp-logo-dark.png">
  <source media="(prefers-color-scheme: light)" srcset="./srp-logo-light.png">
  <img alt="Simple Relay Proxy connecting two protected networks through a bidirectional relay" src="./srp-logo-light.png">
</picture>

# Simple Relay Proxy

## 1. Overview

Simple Relay Proxy (SRP) makes TCP services reachable through a short-lived, outbound-only relay. It is intended for temporary support, diagnostics, and access to a service that is reachable from one machine but not from another.

The project contains two static Go applications:

- `srp` runs in `listen` mode beside private targets and in `connect` mode beside the consuming application.
- `srp-server` is the public rendezvous relay. It keeps all state in memory and serves a separate private management page.

### How it works

```text
application -> local port opened by `srp connect`
            -> TLS gRPC relay (`srp-server`)
            -> outbound `srp listen` agent
            -> private TCP target
```

The server never opens the route ports. Given this route:

```text
tcp,:9443,10.100.10.10:443
```

each `srp connect` process opens `:9443` on its own machine, while the `srp listen` process dials `10.100.10.10:443` from the target-side network. Using `:9443` binds all local interfaces; use `127.0.0.1:9443` when only local applications need access.

The route form is `protocol,bind,target`. V1 accepts only `tcp`. Bind and target values must be valid `host:port` pairs; bracket IPv6 addresses, for example `tcp,[::1]:9443,[fd00::10]:443`. UDP is reserved in the protocol for a future version but is rejected today.

### Key features

- Multiple TCP routes per expiring session.
- One target-side listener and multiple connector machines per session.
- A 256-bit bearer Connection Key; the server retains only its SHA-256 hash.
- gRPC/HTTP2 control and data streams on one client-facing port.
- Direct TLS or explicit plaintext h2c behind a TLS-terminating load balancer.
- TCP half-close propagation, bounded data frames, connection limits, and byte/tunnel statistics.
- No database, account system, installer, or cluster persistence.
- Windows amd64 and Linux amd64/arm64 binaries plus a multi-architecture server container.

### Security and operational model

- A Connection Key is a high-entropy bearer capability. Anyone who has it can attach as the listener, open connector routes, query status, or use the management lookup.
- The relay sees proxied bytes in memory. SRP does not add end-to-end encryption between the agents; application TLS, such as proxied HTTPS, remains end to end.
- The target sees the listener agent's network address, not the original connector application's source address.
- The management page exposes private topology and observed client addresses. It is plain HTTP and must remain on loopback or a protected private network.
- An unexpected listener disconnect allows a 30-second reconnection window. New tunnels fail during that window. A graceful listener shutdown revokes the session immediately.
- Active tunnels end when the session expires, even if data is still flowing.
- Server restarts invalidate every session and Connection Key by design.

## 2. Insecure local quickstart

This walkthrough runs everything on one machine without TLS or an enrollment key. Plaintext gRPC exposes Connection Keys and relayed traffic to anyone who can observe the network. Use these commands only with loopback addresses for local evaluation; use the secured installation guidance in section 3 for real deployments.

### Download the binaries

Open the [latest GitHub release](https://github.com/qwerty-iot/simple-relay-proxy/releases/latest) and download both the `srp` and `srp-server` archives for your operating system and architecture, plus `SHA256SUMS`.

Verify the downloads before extracting them. On Linux:

```bash
VERSION=v0.1.0
ARCH=amd64
sha256sum --check SHA256SUMS --ignore-missing
tar -xzf "srp_${VERSION}_linux_${ARCH}.tar.gz"
tar -xzf "srp-server_${VERSION}_linux_${ARCH}.tar.gz"
```

Replace `v0.1.0` with the release you downloaded and use `arm64` when appropriate. On Windows, compare `Get-FileHash -Algorithm SHA256 .\srp_v0.1.0_windows_amd64.zip` and the equivalent server archive with their entries in `SHA256SUMS`, then expand both `.zip` files. Run the following commands from the extracted directory or place the binaries on `PATH`.

### Run a local end-to-end test

Open four terminals.

1. Start any TCP target on loopback port 9000. A temporary Python HTTP server is convenient if Python is installed:

   ```bash
   python -m http.server 9000 --bind 127.0.0.1
   ```

2. Start SRP in explicit plaintext mode, with both server ports restricted to loopback:

   ```bash
   srp-server --plaintext \
     --grpc-listen 127.0.0.1:7443 \
     --management-listen 127.0.0.1:8080
   ```

3. Register a route from local port 9443 to the target. Leave this process running:

   ```bash
   srp listen \
     --server 127.0.0.1:7443 \
     --plaintext \
     --route tcp,127.0.0.1:9443,127.0.0.1:9000 \
     --lifetime 15m
   ```

   The command validates the route and prints its key exactly once:

   ```text
   Connection Key: srp_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
   Session: session_xxxxxxxxxxxxxxxx (expires 2026-08-28T19:00:00Z)
   ```

4. Substitute the printed key, inspect the session, and then start the connector:

   ```bash
   srp status --server 127.0.0.1:7443 --plaintext --secret srp_xxxxx
   srp connect --server 127.0.0.1:7443 --plaintext --secret srp_xxxxx
   ```

With the connector running, browse to `http://127.0.0.1:9443/` or run:

```bash
curl http://127.0.0.1:9443/
```

The request travels through `srp connect`, `srp-server`, and `srp listen` before reaching the target on port 9000. The private management page is available locally at `http://127.0.0.1:8080/`.

## 3. Installation and deployment

### Install the binaries

Download the archive for your OS and architecture from [GitHub Releases](https://github.com/qwerty-iot/simple-relay-proxy/releases), verify it with `SHA256SUMS`, extract it, and place `srp` or `srp-server` on `PATH`. Release archives contain raw binaries, not installers or system services.

For unattended use, configure the executable with your operating system's service manager and protect any environment files, enrollment keys, Connection Keys, certificates, and private keys with appropriate filesystem permissions.

### Standalone server with direct TLS

Direct TLS is the default and recommended portable deployment. Use a certificate whose SAN contains the hostname used by SRP clients:

```bash
srp-server \
  --grpc-listen :7443 \
  --management-listen 127.0.0.1:8080 \
  --tls-cert /run/secrets/tls.crt \
  --tls-key /run/secrets/tls.key
```

Expose the gRPC listener as `srp.qwerty-iot.com:443` using a TCP-passthrough load balancer, or have clients connect directly to port 7443. Keep the management listener private.

Register routes from the machine that can reach the private targets:

```bash
srp listen \
  --server srp.qwerty-iot.com \
  --route tcp,:9443,10.100.10.10:443 \
  --route tcp,:9444,10.100.10.11:443 \
  --lifetime 4h
```

Leave the listener running and copy its printed Connection Key to each authorized connector machine:

```bash
SRP_SECRET='srp_...' srp status --server srp.qwerty-iot.com
SRP_SECRET='srp_...' srp connect --server srp.qwerty-iot.com
```

The connector validates the key and binds every configured route atomically. If one port cannot be opened, it closes the others and exits. Status reports routes, expiration, listener availability, connector count, active/total tunnels, and directional byte counters. Invalid and expired keys return a nonzero exit code.

### Client configuration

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

Use `SRP_SECRET` instead of `--secret` where command-line arguments may be visible. Protect a YAML file containing a real key like a password.

### TLS and load balancers

Clients use system certificate roots, with these explicit alternatives:

- `--ca-file private-ca.pem` adds a private CA.
- `--insecure-skip-verify` retains encryption but disables identity verification; use it only for development.
- `--plaintext` disables TLS entirely and should only be used on a trusted development network.

When a load balancer terminates TLS, run `srp-server --plaintext` inside the trusted network and configure the load balancer to accept TLS/HTTP2 gRPC and forward plaintext HTTP/2 (h2c) to port 7443. Clients still use normal TLS to the public hostname and do not set `--plaintext`. An ordinary HTTP/1 reverse proxy is insufficient because SRP uses long-lived server and bidirectional gRPC streams.

gRPC keepalive detects dead transports and helps keep idle control streams alive. Ensure load-balancer idle timeouts accommodate long-lived gRPC traffic.

### Server settings and management

Run `srp-server --help` for every option. Important defaults are:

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

Session creation is open by default. To restrict who can run `srp listen`, put one server-wide enrollment key in a protected file:

```bash
srp-server ... --enrollment-key-file /run/secrets/srp-enrollment-key
SRP_ENROLLMENT_KEY='the-enrollment-key' srp listen ...
```

The enrollment key controls session creation only. The generated Connection Key remains the capability for listener attachment, connecting, status, and management lookup.

Open the private management page and submit a Connection Key to inspect its active session. The page exposes no session list, uses POST so keys do not appear in URLs, and sends `Cache-Control: no-store`.

```bash
curl http://127.0.0.1:8080/healthz
curl http://127.0.0.1:8080/readyz
```

Observed addresses may be NAT or load-balancer addresses.

### Kubernetes

The supplied manifest creates a ClusterIP Service and a one-replica StatefulSet. It deliberately creates no public LoadBalancer, Ingress, PVC, or certificate:

```bash
kubectl create secret tls srp-server-tls \
  --cert=server.crt \
  --key=server.key

kubectl apply -f deploy/kubernetes/srp-server.yaml
kubectl rollout status statefulset/srp-server
```

The container runs as UID/GID 65532 with no Linux capabilities and a read-only root filesystem. Health and readiness probes use private port 8080.

For this standard direct-TLS deployment, expose Service port 7443 through a cluster-appropriate TCP-passthrough load balancer. The mounted certificate must match the public hostname. Inspect management without exposing it publicly:

```bash
kubectl port-forward service/srp-server 8080:8080
```

The StatefulSet is intentionally fixed at one replica. Because there is no database or shared coordination, every server restart invalidates all sessions, keys, connectors, and active tunnels. The StatefulSet provides process restart behavior, not persistence or high availability.

#### Existing Traefik example

The repository includes a ready-to-adapt [Traefik `IngressRoute` example](deploy/kubernetes/traefik-example.yaml). It configures routes for an existing Traefik installation only; it does not install or modify Traefik, its CRDs, RBAC, entrypoints, Services, or load balancers.

The example assumes Traefik watches the SRP namespace and already provides:

- `https`: public port 443 with TLS termination.
- `http-internal`: an internal-only HTTP listener.

It routes only ``Host(`srp.qwerty-iot.com`) && PathPrefix(`/srp.v1.Relay/`)`` from the public entrypoint to `srp-server:7443` using h2c. These are native generated gRPC paths, so the CLI needs no path option and Traefik must not strip or rewrite the prefix. Public `/`, `/lookup`, `/healthz`, and `/readyz` requests do not match this router.

The second route sends the same host at `/` from `http-internal` to `srp-server:8080`, making the management page, lookup, and probes available through the internal listener only.

For Traefik TLS termination, adapt the workload so the SRP gRPC listener uses trusted-cluster plaintext:

```yaml
args:
  - --grpc-listen=:7443
  - --management-listen=:8080
  - --plaintext
```

Do not combine `--plaintext` with `--tls-cert` or `--tls-key`. The `srp-server-tls` Secret in the sample is consumed by Traefik for the public certificate. Adjust the host, Secret name, namespace, ingress class, and entrypoint names before applying the sample. Clients continue to verify normal TLS at `srp.qwerty-iot.com:443` and must not use client `--plaintext`.

After reviewing the sample against the existing Traefik installation, apply it in the same namespace as the `srp-server` Service:

```bash
kubectl apply -f deploy/kubernetes/traefik-example.yaml
```

Smoke-test `listen`, `status`, and `connect` through the public hostname. Confirm the public root does not render the management page, then query health through the internal entrypoint:

```bash
curl -i https://srp.qwerty-iot.com/

INTERNAL_TRAEFIK_ADDRESS=10.0.0.20
curl -H 'Host: srp.qwerty-iot.com' \
  "http://${INTERNAL_TRAEFIK_ADDRESS}:8082/healthz"
```

Because Traefik terminates the client transport, management statistics normally report the Traefik peer address rather than the connector or listener's original address.

### Troubleshooting

- **Certificate verification failed:** ensure the public hostname is in the certificate SAN and use `--ca-file` for a private CA.
- **Transport is closing or unavailable:** verify HTTP/2 support, TLS termination mode, load-balancer idle timeouts, and that the listener is still connected.
- **A connector cannot bind a route:** another local process already owns the port, or the chosen address is unavailable. No partial route set remains open.
- **A key stopped working after a pod restart:** this is expected for the in-memory v1 server; create a new listener session.
- **A tunnel opens but the target is unavailable:** test target DNS and routing from the `srp listen` machine, which is where target connections originate.

## 4. Build and run from source

Install Go 1.25 or newer, clone the repository, and build both applications:

```bash
git clone git@github.com:qwerty-iot/simple-relay-proxy.git
cd simple-relay-proxy
go build -o bin/srp ./cmd/srp
go build -o bin/srp-server ./cmd/srp-server
```

On Windows, use `bin/srp.exe` and `bin/srp-server.exe` as the output names.

You can run directly from source without installing either binary:

```bash
go run ./cmd/srp-server --plaintext \
  --grpc-listen 127.0.0.1:7443 \
  --management-listen 127.0.0.1:8080

go run ./cmd/srp listen \
  --server 127.0.0.1:7443 \
  --plaintext \
  --route tcp,127.0.0.1:9443,127.0.0.1:9000
```

Run those commands in separate terminals and use the quickstart's `status` and `connect` commands with `go run ./cmd/srp` if desired.

Build and run the development container with:

```bash
docker build -t srp-server:dev .
docker run --rm \
  -p 127.0.0.1:7443:7443 \
  -p 127.0.0.1:8080:8080 \
  srp-server:dev \
  --plaintext \
  --grpc-listen=:7443 \
  --management-listen=:8080
```

## 5. Developer details

### Repository layout

- `cmd/srp`: CLI entrypoint.
- `cmd/srp-server`: relay and management server entrypoint.
- `internal`: client, relay, configuration, transport, and web implementation.
- `api/srp/v1/relay.proto`: committed protobuf contract.
- `api/srp/v1/*.pb.go`: committed generated Go protobuf and gRPC stubs.
- `deploy/kubernetes`: standard SRP manifest and optional existing-Traefik example.
- `.github/workflows`: CI and tagged release automation.

### Validation commands

```bash
go test ./...
go test -race ./...
go vet ./...
go build ./cmd/srp ./cmd/srp-server
docker build -t srp-server:dev .
kubectl apply --dry-run=client --validate=false -f deploy/kubernetes/srp-server.yaml
```

CI also builds and tests Windows targets, validates the container build, and parses the Traefik sample without installing Traefik or its CRDs.

### Protobuf generation

The protobuf source and generated Go stubs are committed. Regenerate them with pinned compiler and plugin versions:

```bash
go run ./tools/protogen
```

On Windows, `tools/generate-proto.ps1` is a convenience wrapper. Tools are downloaded into the ignored `.tools` directory rather than installed system-wide.

### Releases

Pushing a `v*` tag runs the release workflow. It publishes separate `srp` and `srp-server` archives for Linux amd64, Linux arm64, and Windows amd64; a `SHA256SUMS` file; and the multi-architecture image:

```text
ghcr.io/qwerty-iot/simple-relay-proxy-server:<tag>
ghcr.io/qwerty-iot/simple-relay-proxy-server:latest
```

Version, Git commit, and build time are injected into both applications and can be read with `srp version` or `srp-server --version`.
