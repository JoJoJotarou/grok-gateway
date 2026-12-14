# TECH_STACK.md — `grok-gateway`

## 1. Hard Constraints
- **Module & Binary**: Go module `grok-gateway`, single static binary `grok-gateway` (`CGO_ENABLED=0`), embedded web assets (`embed.FS`), target RSS `< 25MB` (1C1G Linux VPS).
- **Zero-Buffering**: All SSE, multipart/media streams, and WebSockets must stream pass-through without full-body memory buffering.
- **Allowed Runtime Go Dependency (Whitelist)**: ONLY `modernc.org/sqlite` (`v1.34+`).
- **Banned Dependencies**:
  - NO CGO drivers (`mattn/go-sqlite3`).
  - NO web frameworks (`gin`, `echo`, `fiber`, `chi`) — use Go 1.23+ stdlib `net/http.ServeMux`.
  - NO ORMs (`gorm`, `ent`, `sqlx`) — use stdlib `database/sql` prepared statements.
  - NO 3rd-party WS libs (`gorilla/websocket`, `nhooyr`) — use `httputil.ReverseProxy` native WebSocket hijack.
  - NO frontend build chain (`npm`, `vite`, `webpack`, `typescript`).

## 2. Stack & Stdlib Mapping
- **Go `>= 1.23`**:
  - Routing: `net/http.ServeMux` (`GET /api/dashboard`, `PATCH /api/admin/keys/{id}`, `r.PathValue`).
  - Proxy: `net/http/httputil.ReverseProxy` (`FlushInterval: -1`; `Transport` with `MaxIdleConnsPerHost: 64`, `IdleConnTimeout: 90s`, no response timeout; `Accept-Encoding: identity` on inference upstream calls; explicit `/management/` blocklist; `Unwrap()`-preserving `ResponseWriter`; bounded `map[string]json.RawMessage` body inspection; streaming large-line SSE parser).
  - Concurrency: `sync.RWMutex` (in-memory API key cache), `sync.Mutex` + lightweight singleflight (quota rate-limiter state machine).
  - Crypto: `crypto/rand` (key gen), `crypto/sha256` (key & admin password digest), `crypto/subtle.ConstantTimeCompare` (constant-time auth checks) + per-IP admin brute-force limiter.
  - Logging: `log/slog` to `stdout` (managed by `systemd-journald`; NEVER log request/response bodies).
- **SQLite (`modernc.org/sqlite`)**:
  - Init PRAGMAs via DSN `?_pragma=` on **every pooled connection** (not one-off `db.Exec`):
    ```sql
    PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000;
    PRAGMA foreign_keys=ON;  PRAGMA temp_store=MEMORY;  PRAGMA cache_size=-8000;
    ```
  - Dual Pool Pattern (prevents `SQLITE_BUSY`):
    - `writerDB`: `SetMaxOpenConns(1)`. Usage logs pushed via non-blocking buffered chan (`cap=512`, warn on overflow) to a single micro-batching background writer goroutine; graceful shutdown drains `last_used_at` + remaining logs before closing DBs.
    - `readerDB`: `SetMaxOpenConns(4)` for concurrent dashboard aggregations.
- **Frontend (`web/*.html` via `web/embed.go` `//go:embed *.html`)**:
  - HTML5 + **self-contained embedded CSS** (strictly enforcing `DESIGN.md`, zero external CDN dependencies, zero FOUC) + Vanilla ES2022 (`fetch`, `location.hash` + `history.replaceState`, `navigator.clipboard`, `setInterval` cooldown timer, monospace tabular numerals).
- **Runtime Sidecars**:
  - Upstream sidecar: `CLIProxyAPI` on `127.0.0.1:8318` (isolated auth dir; optional local WARP `socks5://127.0.0.1:40000`).
  - Edge TLS: Caddy `v2.8+` (`flush_interval -1`, `read_timeout 15m`, `write_timeout 15m`, Cloudflare DNS-Only).

## 3. Quality Gate & Formatting (`golangci-lint` v2)
- **Tooling Rule**: `golangci-lint` (`v2.x`) is a CLI dev/CI gate ONLY — never import lint packages into runtime code.
- **Schema Guard**: Must use `version: "2"` schema in `.golangci.yml` (v1 keys like `linters-settings` fail/ignore in v2; always validate with `golangci-lint config verify`).
- **Required `.golangci.yml`**:
  ```yaml
  version: "2"
  formatters:
    enable: [gofumpt, goimports]
  linters:
    default: standard
    enable:
      - bodyclose       # Prevent leaked upstream HTTP response bodies in proxy
      - sqlclosecheck   # Prevent leaked sql.Rows / sql.Stmt in SQLite pools
      - rowserrcheck    # Enforce rows.Err() check after iteration
      - errorlint       # Enforce Go 1.13+ %w / errors.Is / errors.As
      - copyloopvar
      - gocritic
      - misspell
  ```

## 4. Verification & Release Build
```bash
# 1. Lint, format & race-detector tests (all must exit 0)
golangci-lint config verify
golangci-lint fmt
golangci-lint run
go test -race ./...

# 2. Static Linux amd64 release binary
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o dist/grok-gateway ./cmd/server
ldd dist/grok-gateway # Expected: not a dynamic executable
```