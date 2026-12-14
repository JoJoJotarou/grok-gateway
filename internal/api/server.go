package api

import (
	"container/list"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"grok-gateway/internal/config"
	"grok-gateway/internal/proxy"
	"grok-gateway/internal/quota"
	"grok-gateway/internal/store"
	"grok-gateway/internal/syncer"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	adminMaxFailures    = 10
	adminFailureWindow  = 5 * time.Minute
	adminLockoutPeriod  = 15 * time.Minute
	adminMaxTrackedIPs  = 4096
	maxJSONRequestBytes = 64 << 10
)

// Dependencies bundles runtime collaborators needed by the HTTP API server.
type Dependencies struct {
	Config   *config.Config
	Store    *store.Store
	Catalog  *syncer.Catalog
	Upstream *quota.UpstreamClient
	Limiter  *quota.Limiter
	Proxy    *proxy.Handler
	WebFS    fs.FS
	Logger   *slog.Logger
	Now      func() time.Time
}

// Server exposes the embedded Web UI, user dashboard API, admin API, /v1/models, and reverse proxy.
type Server struct {
	cfg           *config.Config
	store         *store.Store
	catalog       *syncer.Catalog
	upstream      *quota.UpstreamClient
	limiter       *quota.Limiter
	proxy         *proxy.Handler
	webFS         fs.FS
	logger        *slog.Logger
	now           func() time.Time
	adminPassHash [32]byte
	adminRL       *ipBruteLimiter
}

// NewServer constructs the assembled HTTP server router.
func NewServer(deps Dependencies) *Server {
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}
	nowFn := deps.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Server{
		cfg:           deps.Config,
		store:         deps.Store,
		catalog:       deps.Catalog,
		upstream:      deps.Upstream,
		limiter:       deps.Limiter,
		proxy:         deps.Proxy,
		webFS:         deps.WebFS,
		logger:        logger,
		now:           nowFn,
		adminPassHash: sha256.Sum256([]byte(deps.Config.AdminPassword)),
		adminRL:       newIPBruteLimiter(nowFn),
	}
}

// Handler returns the complete http.Handler ready to be mounted on http.Server.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /{$}", s.serveEmbeddedFile("index.html", "text/html; charset=utf-8", "no-cache"))
	mux.HandleFunc("GET /admin", s.serveEmbeddedFile("admin.html", "text/html; charset=utf-8", "no-cache"))
	mux.HandleFunc("GET /admin/{$}", s.serveEmbeddedFile("admin.html", "text/html; charset=utf-8", "no-cache"))
	mux.HandleFunc("GET /assets/lucide-icons.js", s.serveEmbeddedFile("lucide-icons.js", "application/javascript; charset=utf-8", "public, max-age=3600"))

	mux.HandleFunc("GET /api/dashboard", s.handleDashboard)

	mux.HandleFunc("GET /api/admin/status", s.requireAdmin(s.handleAdminStatus))
	mux.HandleFunc("POST /api/admin/sync", s.requireAdmin(s.handleAdminSync))
	mux.HandleFunc("POST /api/admin/quota/refresh", s.requireAdmin(s.handleAdminQuotaRefresh))
	mux.HandleFunc("POST /api/admin/limiter/reset", s.requireAdmin(s.handleAdminLimiterReset))
	mux.HandleFunc("GET /api/admin/logs", s.requireAdmin(s.handleAdminLogs))
	mux.HandleFunc("GET /api/admin/analytics", s.requireAdmin(s.handleAdminAnalytics))
	mux.HandleFunc("GET /api/admin/keys", s.requireAdmin(s.handleAdminListKeys))
	mux.HandleFunc("POST /api/admin/keys", s.requireAdmin(s.handleAdminCreateKey))
	mux.HandleFunc("PATCH /api/admin/keys/{id}", s.requireAdmin(s.handleAdminUpdateKey))
	mux.HandleFunc("DELETE /api/admin/keys/{id}", s.requireAdmin(s.handleAdminDeleteKey))

	mux.HandleFunc("GET /v1/models", s.handleModels)

	// Delegate remaining API/media/WS routes to the reverse proxy (which enforces path allowlist + virtual key auth).
	mux.Handle("/", s.proxy)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Defense in depth: block any attempt to reach upstream CLIProxyAPI management routes.
		if proxy.IsManagementPath(r.URL.Path, r.URL.RawPath) {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "forbidden"})
			return
		}
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		mux.ServeHTTP(w, r)
	})
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) serveEmbeddedFile(filename, contentType, cacheControl string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		data, err := fs.ReadFile(s.webFS, filename)
		if err != nil {
			s.logger.Error("missing embedded asset", "file", filename, "err", err)
			http.Error(w, "asset not found", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", contentType)
		w.Header().Set("Cache-Control", cacheControl)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
	}
}

func (s *Server) handleModels(w http.ResponseWriter, r *http.Request) {
	rawKey, _ := proxy.ExtractVirtualKey(r)
	if _, ok := s.store.Authenticate(rawKey); !ok {
		writeJSON(w, http.StatusUnauthorized, map[string]any{
			"error": map[string]string{
				"message": "invalid or revoked api key",
				"type":    "authentication_error",
			},
		})
		return
	}

	if r.URL.Query().Get("all") == "1" {
		body, statusCode, err := s.catalog.FetchAllUpstreamModels(r.Context())
		if err != nil {
			s.logger.Warn("fetch all upstream models failed", "err", err)
			writeJSON(w, http.StatusBadGateway, map[string]any{
				"error": map[string]string{
					"message": "failed to fetch upstream models",
					"type":    "gateway_error",
				},
			})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(statusCode)
		_, _ = w.Write(body)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(s.catalog.OpenAIListPayload())
}

func (s *Server) requireAdmin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ip := extractClientIP(r)
		if locked, retryAfter := s.adminRL.isLocked(ip); locked {
			w.Header().Set("Retry-After", strconv.FormatInt(retryAfter, 10))
			writeJSON(w, http.StatusTooManyRequests, map[string]any{
				"error":           "too many failed attempts, try again later",
				"retry_after_sec": retryAfter,
			})
			return
		}

		token := extractBearerToken(r.Header.Get("Authorization"))
		candidateHash := sha256.Sum256([]byte(token))
		if token == "" || subtle.ConstantTimeCompare(candidateHash[:], s.adminPassHash[:]) != 1 {
			s.adminRL.recordFailure(ip)
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}

		s.adminRL.recordSuccess(ip)
		next(w, r)
	}
}

func (s *Server) resolvePublicBaseURL(r *http.Request) string {
	if s.cfg.PublicBaseURL != "" {
		return s.cfg.PublicBaseURL
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	if xfProto := strings.TrimSpace(strings.Split(r.Header.Get("X-Forwarded-Proto"), ",")[0]); xfProto == "https" || xfProto == "http" {
		scheme = xfProto
	}
	host := r.Host
	if xfHost := strings.TrimSpace(strings.Split(r.Header.Get("X-Forwarded-Host"), ",")[0]); xfHost != "" && isLoopbackRemote(r.RemoteAddr) {
		host = xfHost
	}
	if host == "" {
		return ""
	}
	return scheme + "://" + host
}

func extractBearerToken(authHeader string) string {
	h := strings.TrimSpace(authHeader)
	if len(h) > 7 && strings.EqualFold(h[:7], "Bearer ") {
		return strings.TrimSpace(h[7:])
	}
	return ""
}

func extractClientIP(r *http.Request) string {
	remoteHost, _, err := net.SplitHostPort(strings.TrimSpace(r.RemoteAddr))
	if err != nil {
		remoteHost = strings.TrimSpace(r.RemoteAddr)
	}
	// Trust X-Forwarded-For only when behind loopback reverse proxy (Caddy/Nginx).
	// Use the rightmost entry (appended by the trusted local proxy) so attackers cannot
	// bypass brute-force lockout by prepending arbitrary X-Forwarded-For values.
	if isLoopbackIP(remoteHost) {
		if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
			parts := strings.Split(xff, ",")
			for i := len(parts) - 1; i >= 0; i-- {
				candidate := strings.TrimSpace(parts[i])
				if candidate != "" {
					return candidate
				}
			}
		}
	}
	return remoteHost
}

func isLoopbackRemote(remoteAddr string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(remoteAddr))
	if err != nil {
		host = strings.TrimSpace(remoteAddr)
	}
	return isLoopbackIP(host)
}

func isLoopbackIP(raw string) bool {
	ip := net.ParseIP(raw)
	return ip != nil && ip.IsLoopback()
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

type bruteRecord struct {
	ip          string
	failures    int
	windowStart time.Time
	lockedUntil time.Time
	elem        *list.Element
}

type ipBruteLimiter struct {
	mu      sync.Mutex
	now     func() time.Time
	maxSize int
	records map[string]*bruteRecord
	order   *list.List // front = most recently seen, back = oldest for O(1) eviction
}

func newIPBruteLimiter(now func() time.Time) *ipBruteLimiter {
	return &ipBruteLimiter{
		now:     now,
		maxSize: adminMaxTrackedIPs,
		records: make(map[string]*bruteRecord),
		order:   list.New(),
	}
}

func (l *ipBruteLimiter) isLocked(ip string) (bool, int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	rec, ok := l.records[ip]
	if !ok {
		return false, 0
	}
	now := l.now()
	if !rec.lockedUntil.IsZero() && now.Before(rec.lockedUntil) {
		sec := int64(rec.lockedUntil.Sub(now).Seconds())
		if sec < 1 {
			sec = 1
		}
		return true, sec
	}
	return false, 0
}

func (l *ipBruteLimiter) recordFailure(ip string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()

	rec, ok := l.records[ip]
	if !ok {
		// Evict oldest entry in O(1) when at hard capacity cap (prevents unbounded RSS growth).
		for len(l.records) >= l.maxSize {
			oldest := l.order.Back()
			if oldest == nil {
				break
			}
			evicted := oldest.Value.(*bruteRecord)
			l.order.Remove(oldest)
			delete(l.records, evicted.ip)
		}
		rec = &bruteRecord{ip: ip, windowStart: now}
		rec.elem = l.order.PushFront(rec)
		l.records[ip] = rec
	} else {
		l.order.MoveToFront(rec.elem)
		if now.Sub(rec.windowStart) > adminFailureWindow {
			rec.failures = 0
			rec.windowStart = now
		}
	}

	rec.failures++
	if rec.failures >= adminMaxFailures {
		rec.lockedUntil = now.Add(adminLockoutPeriod)
		rec.failures = 0
	}
}

func (l *ipBruteLimiter) recordSuccess(ip string) {
	l.mu.Lock()
	if rec, ok := l.records[ip]; ok {
		l.order.Remove(rec.elem)
		delete(l.records, ip)
	}
	l.mu.Unlock()
}
