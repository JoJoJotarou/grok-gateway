# grok-gateway

Lightweight, zero-CGO static Go sidecar reverse proxy and quota dashboard built to sit in front of an isolated [`CLIProxyAPI`](https://github.com/router-for-me/CLIProxyAPI) instance. Safely share a Grok Build / SuperGrok quota pool via revocable virtual API keys without exposing account OAuth credentials or logging prompt plaintext.

## Features

- **Single Static Binary & Tiny Footprint**: Pure Go (`CGO_ENABLED=0`, `modernc.org/sqlite` WAL dual-pool, embedded zero-build UI), ~11.5 MB `scratch` Docker image, ~15 MB RSS.
- **Zero-Buffering Multi-Protocol Proxy**: Pass-through streaming (`FlushInterval: -1`) for OpenAI Chat (`/v1/chat/completions`), OpenAI Responses & Compact (`/v1/responses*`), Anthropic Messages (`/v1/messages`), multipart/binary media (STT/TTS/image), and native WebSocket hijack (`/v1/realtime`).
- **Accurate Token Normalization**: Extracts and normalizes uncached input, cached input, output, and reasoning tokens across streaming SSE and non-streaming responses without double counting.
- **Strict Privacy & Per-Key Isolation**:
  - Virtual API keys (`sk-gsk-...`) are hashed with SHA-256; plaintext is shown once at creation.
  - Zero prompt or completion content is ever persisted to SQLite or stdout logs.
  - Each friend dashboard strictly scopes usage metrics and recent request logs to the authenticated key, while blocking upstream `/management/*` routes.
- **Upstream Quota & Anti-Abuse Limiter**: Fetches sanitized Grok Build quota windows via `CLIProxyAPI` Management API (stripping account PII, billing balances, and unrelated chat pools), protected by a global loose-then-tight token bucket (`2` bursts -> `60s` / `180s` / `600s` escalating cooldowns) with singleflight deduplication.
- **Built-In Dual Web UI**:
  - `/` — Friend quota dashboard with `#key=` hash auto-login (immediately erased via `history.replaceState`), model pills, hover token breakdowns, and one-click setup generator for Grok Build CLI, Claude Code, and Cursor/OpenAI clients.
  - `/admin` — Lightweight admin console protected by constant-time password auth and bounded per-IP brute-force lockout.

## Architecture

```text
[ Grok Build CLI / Claude Code / Cursor / Browser ]
                    │ HTTPS
                    ▼
           [ Nginx / Caddy (:443) ]
                    │ HTTP (127.0.0.1:8090)
                    ▼
             [ grok-gateway ]
       │ proxy traffic    │ /v0/management/* (server-side only)
       ▼                  ▼
      [ CLIProxyAPI (127.0.0.1:8318) ]
                    │
                    ▼
              [ xAI / Grok ]
```

## Quick Start

### Docker Compose (Recommended)

```bash
cp .env.example .env
# Edit .env: set ADMIN_PASSWORD, CLIPROXY_BASE_URL, CLIPROXY_API_KEY, and CLIPROXY_MGMT_SECRET
docker compose up -d --build
```

> **Linux VPS note**: If `CLIProxyAPI` listens strictly on host `127.0.0.1:8318`, uncomment `network_mode: host` (and comment out `ports` / `extra_hosts`) in [`docker-compose.yml`](./docker-compose.yml) so the container shares host loopback directly.

### Binary / Bare-Metal

```bash
# Build static binaries (TARGET=all|linux|darwin|windows)
make build TARGET=linux

# Or run directly
ADMIN_PASSWORD="strong-password" \
CLIPROXY_BASE_URL="http://127.0.0.1:8318" \
CLIPROXY_MGMT_SECRET="your-mgmt-secret" \
./dist/grok-gateway-linux-amd64
```

Production templates for Nginx (`deploy/nginx.conf.example`) and systemd (`deploy/grok-gateway.service`) are included in [`deploy/`](./deploy/).

## Configuration

| Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `ADMIN_PASSWORD` | **Yes** | — | Password for `/admin` and `/api/admin/*` |
| `LISTEN_ADDR` | No | `127.0.0.1:8090` | HTTP listen address |
| `PUBLIC_BASE_URL` | No | Request `Host` | Public base URL used in setup snippets & share links |
| `DB_PATH` | No | `./data/gateway.db` | SQLite database file path |
| `CLIPROXY_BASE_URL` | No | `http://127.0.0.1:8318` | Upstream `CLIProxyAPI` URL (`http://` or `https://`) |
| `CLIPROXY_API_KEY` | No | `""` | Internal API key injected toward `CLIProxyAPI` |
| `CLIPROXY_MGMT_SECRET` | Recommended | `""` | `CLIProxyAPI` management secret (empty runs in degraded mode without upstream quota) |
| `DISPLAY_TIMEZONE` | No | `Asia/Shanghai` | Timezone for daily cumulative stats |
| `LOG_RETENTION_DAYS` | No | `30` | Retention period for `request_logs` |
| `XAI_QUOTA_URL` | No | `https://cli-chat-proxy.grok.com/v1/billing?format=credits` | Upstream billing/quota endpoint override |
| `XAI_CATALOG_URL` | No | `https://cli-chat-proxy.grok.com/v1/models` | Upstream model catalog endpoint override |
| `XAI_CLIENT_VERSION` | No | `1.0.13` | `x-grok-client-version` header override |
| `MAX_INFERENCE_BODY_BYTES` | No | `16777216` | Max JSON request size inspected before lossless stream pass-through |

## Development

```bash
make ci           # golangci-lint (v2) + go test -race -count=1 ./...
make build        # Cross-compile linux/amd64, darwin/arm64, windows/amd64
make docker-build # Build ~11.5 MB scratch image
```
