# via-porta Architecture

## Overview

via-porta is a reverse proxy that sits between clients and backend servers. Incoming requests flow through a middleware stack, cheapest check first (IP filtering, per-IP rate limiting, JWT auth, request ID injection), get matched to a route, and are forwarded to a healthy backend. A TUI dashboard renders real-time stats on the main thread while Axum serves requests in the background.

```
                  config.yaml ──(inotify)──> Config Watcher ──> mpsc channel
                                                                    │
                  etcd (optional) ──────────────────────────────────┤
                                                                    ▼
Client ──> Axum Router (port 3000) ──> Middleware Stack ──> proxy_request
           │                           │                        │
           │  TraceLayer               │  RateLimit             │  match_route()
           │  BufferLayer              │  IP Filter             │
           │  Auth (JWT)               │  Request ID            ▼
           │                           │                   RouteState
           │                           │                   (per-route balancer)
           │                           │                        │
           ▼                           ▼                        ▼
      Metrics endpoint            Admin API               Backend servers
      (port 9090)                 (port 9000)             :4000, :4001, ...
                                                                │
                                                                ▼
                                                        DashboardState
                                                        (Arc<Mutex>)
                                                                │
                          ┌─────────────────────────────────────┤
                          ▼                 ▼                   ▼
                    Health Checker     Gossip Peers         Ratatui TUI
                    (tokio task)       (chitchat UDP)       (main thread)
```

## Routing

Routes are evaluated top-to-bottom in `config.yaml`. First match wins. The `"*"` catch-all must be last.

### Path-based

```yaml
routes:
  - match: "/api/*"        # glob prefix
    backends:
      - url: "http://127.0.0.1:4000"
  - match: "/health"       # exact match
    backends:
      - url: "http://127.0.0.1:4001"
  - match: "*"             # catch-all
    backends:
      - url: "http://127.0.0.1:4002"
```

### Header-based

```yaml
routes:
  - match_header:
      name: "X-Version"
      value: "v2"
    backends:
      - url: "http://127.0.0.1:4010"
```

### Canary / A-B split

```yaml
routes:
  - match: "/api/*"
    split:
      - backends: ["http://127.0.0.1:4000"]
        weight: 90
      - backends: ["http://127.0.0.1:4001"]
        weight: 10
```

## Load Balancing

Set `balancing:` in config:

| Value | Behaviour |
|-------|-----------|
| `round_robin` | Default. Even distribution across healthy backends |
| `weighted_round_robin` | `weight: N` per backend. Higher weight = more traffic |
| `least_connections` | Picks the backend with fewest active connections |
| `ip_hash` | Same client IP always hits the same backend (sticky sessions) |

## Health Checks and Circuit Breaker

```yaml
health_check_interval_secs: 5

circuit_breaker:
  failure_threshold: 5
  cooldown: 30
```

A background tokio task pings each backend's health path every N seconds. After `failure_threshold` consecutive failures, the circuit trips to Open (no traffic). After `cooldown` seconds it enters HalfOpen and sends one probe request. Success closes the circuit; failure re-opens it. Real traffic counts too (passive outlier detection): `failure_threshold` proxied requests in a row that fail with a 5xx or a connection error also trip the circuit to Open, and the health checker takes it from there.

| State | Traffic | Next transition |
|-------|---------|----------------|
| Closed | Normal | Trips to Open after N failures |
| Open | Blocked | Moves to HalfOpen after cooldown |
| HalfOpen | One probe | Success: Closed. Failure: Open |

## Security

### JWT Authentication

```yaml
auth:
  secret: "your-hmac-secret"
  required_claims: [sub, exp]
  issuer: "your-service"    # optional
```

All requests must include `Authorization: Bearer <token>`. Validates HS256 signature, expiry, issuer, and required claims.

### IP Rules

Global or per-route:

```yaml
ip_rules:
  mode: denylist            # or allowlist
  cidrs:
    - "192.168.1.0/24"

routes:
  - match: "/admin/*"
    ip_rules:
      mode: allowlist
      cidrs: ["10.0.0.0/8"]
    backends:
      - url: "http://127.0.0.1:4000"
```

Per-route rules replace the global rules for that route; routes without their own rules use the global ones, including after a hot reload. Both are checked at the door, before auth and before the body is read. IPv6-mapped addresses (e.g. `::ffff:192.168.1.5`) are automatically normalised to IPv4 before matching.

### Client IP and trusted proxies

```yaml
trusted_proxies:
  - "173.245.48.0/20"   # e.g. Cloudflare
```

IP rules, rate limiting and `ip_hash` all key on the client IP, worked out once at the door. The connection's peer address is the client unless the peer is in `trusted_proxies`. Only then is `X-Forwarded-For` read, right to left, skipping trusted hops; the first address that isn't a trusted proxy is the client, and anything left of it (which the client could have written) is ignored. With `trusted_proxies` empty, the default, the header is never read.

Before forwarding, via-porta rewrites `X-Forwarded-For` for the backend: from an untrusted peer it is replaced with the peer address, from a trusted proxy the peer address is appended.

### Rate Limiting

```yaml
rate_limit:
  requests: 100
  window_secs: 1
  per: ip
```

Sliding window per IP using DashMap. Stale entries are evicted every 60 seconds.

## TLS

```yaml
tls:
  cert_path: "./cert.pem"
  key_path: "./key.pem"
```

When TLS is configured, via-porta binds with rustls on port 3000. Cert files are polled every 5 seconds and reloaded automatically on change. Generate test certs with:

```bash
openssl req -x509 -newkey rsa:2048 -keyout key.pem -out cert.pem -days 365 -nodes -subj "/CN=localhost"
```

## HTTP/2

```yaml
http2: true
```

Configures the reqwest client with HTTP/2 prior knowledge for upstream connections to backends.

## Observability

### Prometheus Metrics (port 9090)

- `request_count{backend, status}` - counter
- `request_duration{backend, status}` - histogram (ms)
- `active_connections{backend}` - gauge

### Access Logs

```yaml
access_log:
  path: "./access.log"
  enabled: true
```

One JSON line per request written via a background channel (non-blocking).

### Request ID

Every request gets an `X-Request-ID` header. If the client sends one, it's forwarded as-is. Otherwise a UUID v4 is generated.

## Admin API (port 9000)

```yaml
admin:
  port: 9000
  token: "your-admin-token"
```

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/admin/backends` | GET | List all backends with status |
| `/admin/backends` | POST | Add a backend at runtime |
| `/admin/backends/:url/disable` | POST | Disable a backend |
| `/admin/backends/:url/enable` | POST | Enable a backend |
| `/admin/drain` | POST | Graceful shutdown |

## What changes without a restart

| Setting | Without a restart? |
|---|---|
| `backends` (top-level list) | Yes, from `config.yaml` or etcd |
| A route's `backends` | Yes, from `config.yaml`, for routes that already exist (matched by `match` and `match_header`) |
| Global `ip_rules` | Yes |
| TLS cert and key files | Yes, polled every 5 s |
| Adding or removing routes, `split` groups, per-route `ip_rules` | No, restart |
| `balancing`, `rate_limit`, `auth`, `circuit_breaker`, `trusted_proxies`, ports, `admin`, `gossip`, `etcd` | No, restart |

A config file that fails to parse is ignored and logged; the running config stays in effect. The dashboard always lists exactly the backends some route can reach, plus the top-level list, so every one of them is health checked; a backend removed from the config stops getting traffic.

## Persistence

Backend stats (request_count, error_count, failed_count, circuit_state) are saved to `via_porta_state.db` (SQLite) every 30 seconds, on Ctrl+C and when the TUI exits, each time in one transaction, and restored on startup. A crash loses at most the last 30 seconds. An Open circuit is restored as Closed, since its trip time can't be carried over.

## Centralised Config (etcd)

```yaml
etcd:
  endpoint: "http://localhost:2379"
  key: "/via-porta/backends"
```

Watches the etcd key and hot-reloads the top-level backend list (etcd doesn't hold routes). If etcd is unreachable at startup or the watch drops later, via-porta keeps running on the local YAML and reconnects with backoff (1 s doubling to 30 s). The value in etcd should be a YAML backend list:

```
[{url: "http://127.0.0.1:4000", weight: 3}, {url: "http://127.0.0.1:4001", weight: 1}]
```

## Gossip Peer Sync

```yaml
gossip:
  node_id: "node-1"
  listen_port: 7946
  seed_nodes: ["127.0.0.1:7947"]
```

Uses the chitchat crate (scuttlebutt gossip over UDP) to share backend health state across via-porta instances. When a peer reports a backend as unhealthy that this instance still thinks is healthy, this instance probes it immediately and its own result decides, so one peer with a bad network path can't take a backend out. Each run uses its start time as the chitchat generation, so peers drop a restarted node's stale state.

To test with two instances, use separate config files with different gossip ports and point each instance's seed_nodes at the other.

## Key Dependencies

| Crate | Purpose |
|-------|---------|
| `axum` | Web framework and router |
| `tokio` | Async runtime |
| `reqwest` | HTTP client for backend forwarding |
| `tower` / `tower-http` | Middleware composition |
| `notify` | Filesystem watcher for hot-reload |
| `serde` / `serde_yaml` | Config parsing |
| `ratatui` / `crossterm` | Terminal UI |
| `jsonwebtoken` | JWT validation |
| `ipnetwork` | CIDR matching |
| `dashmap` | Concurrent per-IP rate limiting |
| `metrics` / `metrics-exporter-prometheus` | Prometheus export |
| `uuid` | Request ID generation |
| `axum-server` | TLS termination via rustls |
| `sqlx` | SQLite persistence |
| `etcd-client` | etcd config watcher |
| `chitchat` | Gossip peer sync |
| `arc-swap` | Lock-free hot-reload for IP rules |
