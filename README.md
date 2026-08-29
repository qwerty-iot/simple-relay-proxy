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

### Key features

- Multiple TCP routes per session.
- All sessions have a required expiry to ensure no long-lived remote connections.
- One target-side listener and multiple connector machines per session.
- A 256-bit bearer Connection Key; the server retains only its SHA-256 hash.
- gRPC/HTTP2 control and data streams on one client-facing port.
- Direct TLS or end-to-end TLS through a trusted PROXY v2 TCP load balancer.
- TCP half-close propagation, bounded data frames, connection limits, aggregate traffic quotas, idle expiry, and byte/tunnel statistics.
- No database, account system, installer, or cluster persistence.
- Windows amd64 and Linux amd64/arm64 binaries plus a multi-architecture server container.

### Security and operational model

- A Connection Key is a high-entropy bearer capability. Anyone who has it can attach as the listener, open connector routes, query status, or use the management lookup.
- The relay sees proxied bytes in memory. SRP does not add end-to-end encryption between the agents; application TLS, such as proxied HTTPS, remains end to end.
- The target sees the listener agent's network address, not the original connector application's source address.
- The management page exposes private topology and observed client addresses. It is plain HTTP and must remain on loopback or a protected private network or be otherwise exposed through an HTTPS proxy.
- An unexpected listener disconnect allows a 30-second reconnection window. New tunnels fail during that window. A graceful listener shutdown revokes the session immediately.
- Active tunnels end when the session expires, even if data is still flowing.
- Server restarts invalidate every session and Connection Key by design.
- The server manages all connections in memory. Payload is relayed over the configured network transports but is never logged or persisted by SRP.
- By default, one canonical source may create five validated, enrollment-authorized sessions per rolling minute. A session may admit 10 GiB across every tunnel and both directions; the next frame is rejected and the session is revoked.
- A quota violation cools down new session creation from the creator and current listener addresses for one hour. Existing unrelated sessions and connector addresses are unaffected.
- New sessions must attach their first listener within five minutes, and paired tunnels expire after 30 minutes without non-empty payload.
- Source IP is an abuse-control signal, not an authenticated identity. Clients sharing a NAT also share its admission history.

## 2. Insecure quickstart

This walkthrough runs everything on one machine without TLS or an enrollment key.  This lets you see the end to end flow of SRP in action, you should never use SRP over a public network without TLS.

### Download the binaries

Open the [latest GitHub release](https://github.com/qwerty-iot/simple-relay-proxy/releases/latest) and download both the `srp` and `srp-server` archives for your operating system and architecture, plus `SHA256SUMS`.

Verify the downloads before extracting them. On Linux:

```bash
VERSION=v0.2.0
ARCH=amd64
sha256sum --check SHA256SUMS --ignore-missing
tar -xzf "srp_${VERSION}_linux_${ARCH}.tar.gz"
tar -xzf "srp-server_${VERSION}_linux_${ARCH}.tar.gz"
```

Replace `v0.2.0` with the release you downloaded and use `arm64` when appropriate. On Windows, compare `Get-FileHash -Algorithm SHA256` for each downloaded archive with its entry in `SHA256SUMS` before extracting it.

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
  --tls-key /run/secrets/tls.key \
  --enrollment-key-file /run/secrets/srp-enrollment-key
```

Have clients connect directly to port 7443 in the default `--client-ip-mode=direct`, or use the trusted PROXY v2 deployment below. Keep the management listener private.

Register routes from the machine that can reach the private targets:

```bash
SRP_ENROLLMENT_KEY='the-enrollment-key' srp listen \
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

`srp listen` prints the Connection Key to stdout only because the operator explicitly selected that command. Treat stdout as secret-bearing output: do not route it to shared terminals, persistent container logs, or centralized log collectors.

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

The production-default Traefik topology is an exact-`HostSNI` TCP router with TLS passthrough and backend PROXY protocol v2. TLS flows from the SRP client to `srp-server`; only the server mounts the certificate. Configure the server with `--client-ip-mode=proxy-v2` and one or more exact `--trusted-proxy-cidr` values. In this strict mode, untrusted peers and missing, v1, `LOCAL`, malformed, or non-TCP PROXY headers are rejected before TLS.

Verified HTTPS/gRPC re-encryption is the fallback when TCP passthrough is unavailable. Traefik terminates the client TLS connection and opens a second certificate-verified TLS connection to `srp-server`; use `--client-ip-mode=forwarded` and trust only the Traefik source CIDRs. SRP ignores `X-Forwarded-For` from untrusted peers and validates the complete chain from right to left. Never enable globally insecure forwarded-header trust.

Plaintext h2c is a trusted-development-only fallback. It exposes Connection Keys and relayed payload on the Traefik-to-server hop and must not be the production default. An ordinary HTTP/1 reverse proxy is insufficient because SRP uses long-lived server and bidirectional gRPC streams.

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
| Tunnel first-frame and pairing timeout | `15s` |
| Valid session creations per canonical source | `5` per rolling `1m` |
| Aggregate admitted payload per session | `10GiB` |
| Source cooldown after quota violation | `1h` |
| First listener activation timeout | `5m` |
| Paired tunnel payload idle timeout | `30m` |
| Sessions | 1,000 |
| Routes per session | 16 |
| Connectors per session | 32 |
| Active tunnels per session | 128 |
| Active tunnels globally | 1,024 |

All limits and durations are configurable with server flags. Set `--session-create-limit-per-source=0`, `--session-byte-limit=0`, `--source-block-duration=0`, `--listener-activation-timeout=0`, or `--tunnel-idle-timeout=0` to disable that specific v0.2 control; the server emits a startup warning for every disabled security control. Rate and cooldown state is process-local, bounded to 65,536 canonical source records, fails closed on saturation rather than evicting live controls, and resets on restart.

Traffic quota accounting reserves each validated, non-empty payload frame before forwarding it. A total exactly equal to the limit is accepted; the next frame is not forwarded. The aggregate and directional status counters therefore describe admitted payload even if a later network send fails. Authenticated `Tunnel` RPCs are also bounded per session and globally while waiting for their first frame, and must send that frame within the tunnel-open timeout.

Security events are logged to stdout with a stable `event` field, canonical source address, attribution mode, relevant session/tunnel IDs, reason, totals, and expiry where applicable. Repetitive denials from one source for one reason are limited to one log per minute with a later suppressed-count summary. Enrollment keys, Connection Keys, authorization metadata, forwarding headers, and payload are never logged. `srp listen` also records connector lifecycle and relay-observed addresses; `srp connect` records the canonical IP and port of each accepted local TCP peer.

The binary retains open-enrollment support for simple private deployments, but emits a startup security warning when it is selected. Production deployments should restrict who can run `srp listen` with one server-wide enrollment key in a protected file:

```bash
srp-server ... --enrollment-key-file /run/secrets/srp-enrollment-key
SRP_ENROLLMENT_KEY='the-enrollment-key' srp listen ...
```

The enrollment key controls session creation only. The generated Connection Key remains the capability for listener attachment, connecting, status, and management lookup.

Open the private management page and submit a Connection Key to inspect its active session. The self-contained page includes the embedded SRP logo and shows the server build plus the reported version, role, observed address, and connection time of each active listener or connector agent. Older agents that predate version reporting appear as `unknown`. The page exposes no session list, uses POST so keys do not appear in URLs, and sends `Cache-Control: no-store`. Its HTTP server bounds headers and reads/writes, but the sample Traefik-to-server management hop remains plaintext; keep it on a protected network.

```bash
curl http://127.0.0.1:8080/healthz
curl http://127.0.0.1:8080/readyz
```

Observed addresses are canonicalized. In direct mode they are immediate peers; in the trusted proxy modes they are the validated original client address. NAT can still collapse multiple clients to one abuse-control source.

### Kubernetes

The supplied manifest creates a ClusterIP Service and a one-replica StatefulSet. It deliberately creates no public LoadBalancer, Ingress, PVC, or certificate:

```bash
kubectl create secret tls srp-server-tls \
  --cert=server.crt \
  --key=server.key

# Create the enrollment key as a file without placing it in shell history.
kubectl create secret generic srp-server-enrollment \
  --from-file=key=/protected/path/srp-enrollment-key

kubectl apply -f deploy/kubernetes/srp-server.yaml
kubectl rollout status statefulset/srp-server
```

The container runs as UID/GID 65532 with no Linux capabilities, no service-account token, disabled service-link injection, a read-only root filesystem, RuntimeDefault seccomp, and read-only group-readable Secret mounts. The example pins image `v0.2.0` with `IfNotPresent` and requires the enrollment Secret. Health and readiness probes use private port 8080.

The active manifest expects strict PROXY v2. Replace its documentation-only `192.0.2.0/24` trusted-proxy placeholder with the exact Traefik pod or node CIDR observed by the SRP pod before rollout. The mounted certificate must match the public hostname. Inspect management without exposing it publicly:

```bash
kubectl port-forward service/srp-server 8080:8080
```

[`network-policy-example.yaml`](deploy/kubernetes/network-policy-example.yaml) limits ingress on ports 7443 and 8080 to a labeled Traefik workload. Adapt its namespace and pod selectors, then verify both traffic and kubelet probes with your CNI before applying it.

The StatefulSet is intentionally fixed at one replica. Because there is no database or shared coordination, every server restart invalidates all sessions, keys, connectors, and active tunnels. The StatefulSet provides process restart behavior, not persistence or high availability.

#### Existing Traefik example

The repository includes a ready-to-adapt [Traefik 3.7 CRD example](deploy/kubernetes/traefik-example.yaml). It configures an exact-host `IngressRouteTCP`, `ServersTransportTCP` with PROXY protocol v2, and the separate internal management `IngressRoute`; it does not install or modify Traefik, CRDs, RBAC, entrypoints, Services, or load balancers.

The example assumes Traefik watches the SRP namespace and already provides:

- `https`: public TCP port 443, on which ``HostSNI(`srp.qwerty-iot.com`)`` owns the full SRP hostname and passes TLS through.
- `http-internal`: an internal-only HTTP listener for management.

The public TCP service prepends PROXY v2 and forwards the untouched client TLS stream to `srp-server:7443`; path routing is impossible while the stream remains encrypted. Keep server TLS enabled and configure the SRP pod with strict `proxy-v2` attribution. The management route sends the same host at `/` from `http-internal` to plaintext port 8080 and must remain protected.

If a load balancer sits in front of Traefik, configure PROXY protocol on that hop too and list only its exact CIDRs in the Traefik entrypoint's `proxyProtocol.trustedIPs`. Do not use Traefik's insecure PROXY or forwarded-header trust switches.

The manifest also documents two fallbacks without activating them: verified HTTPS/gRPC re-encryption with `--client-ip-mode=forwarded`, and plaintext h2c for isolated development only.

After reviewing the sample against the existing Traefik installation, apply it in the same namespace as the `srp-server` Service:

```bash
kubectl apply -f deploy/kubernetes/traefik-example.yaml
```

Smoke-test `listen`, `status`, and `connect` through the public hostname. Confirm the client receives the `srp-server` certificate, server logs show the original client rather than the Traefik pod, and a direct/headerless connection is rejected. Then query health through the internal entrypoint:

```bash
curl -i https://srp.qwerty-iot.com/

INTERNAL_TRAEFIK_ADDRESS=10.0.0.20
curl -H 'Host: srp.qwerty-iot.com' \
  "http://${INTERNAL_TRAEFIK_ADDRESS}:8082/healthz"
```

Six rapid, valid creations from one source should produce five successes and one `ResourceExhausted` response with retry timing. A forged PROXY header from an untrusted peer must be rejected.

### Upgrading to v0.2

Version 0.2 enables nonzero source-rate, session-byte, activation, and idle controls by default, so it is intentionally a minor-version hardening release. Review the limits table before upgrading long-lived or high-volume workflows. Each new control has the explicit zero-value escape hatch listed above, and every disabled control produces a startup warning. Rate limits and cooldowns are per process; keep the server at one replica.

The Kubernetes/Traefik example also changes from HTTP/h2c to strict TCP passthrough with PROXY v2 and requires an enrollment Secret. Update the trusted proxy CIDR before rollout or every public connection will fail closed.

### Troubleshooting

- **Certificate verification failed:** ensure the public hostname is in the certificate SAN and use `--ca-file` for a private CA.
- **Transport is closing or unavailable:** verify HTTP/2 support, TLS termination mode, load-balancer idle timeouts, and that the listener is still connected.
- **A connector cannot bind a route:** another local process already owns the port, or the chosen address is unavailable. No partial route set remains open.
- **A key stopped working after a pod restart:** this is expected for the in-memory server; create a new listener session.
- **TLS fails immediately behind Traefik:** verify the TCP transport sends PROXY v2 before the TLS stream and that the observed Traefik peer is inside an exact `--trusted-proxy-cidr`.
- **A forwarded deployment reports attribution failure:** the immediate proxy must be trusted and must supply a complete, valid `X-Forwarded-For` chain.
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

On Windows, `tools/generate-proto.ps1` is a convenience wrapper. Tools are downloaded into the ignored `.tools` directory rather than installed system-wide. Every supported protoc archive is pinned to a per-platform SHA-256 and verified before extraction, including cached archives that are about to be extracted.

### Releases

Pushing a `v*` tag runs the release workflow. It publishes separate `srp` and `srp-server` archives for Linux amd64, Linux arm64, and Windows amd64; a `SHA256SUMS` file; and the multi-architecture image:

```text
ghcr.io/qwerty-iot/simple-relay-proxy-server:<tag>
ghcr.io/qwerty-iot/simple-relay-proxy-server:latest
```

Version, Git commit, and build time are injected into both applications and can be read with `srp version` or `srp-server --version`. A running server also logs these build fields once at startup.
