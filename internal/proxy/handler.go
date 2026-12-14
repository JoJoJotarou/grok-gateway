package proxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"grok-gateway/internal/store"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"path"
	"strings"
	"time"
)

// KeyAuthenticator validates virtual API keys.
type KeyAuthenticator interface {
	Authenticate(rawKey string) (store.APIKey, bool)
}

const maxTokenizeBodyBytes = 4 << 20

// LogRecorder asynchronously persists metadata-only request logs.
type LogRecorder interface {
	EnqueueLog(entry store.RequestLog)
}

// TokenizeBridge forwards POST /v1/tokenize-text requests through an upstream credential bridge
// when CLIProxyAPI does not natively expose the xAI tokenize-text route.
type TokenizeBridge interface {
	MgmtConfigured() bool
	TokenizeText(ctx context.Context, rawBody []byte) (statusCode int, body []byte, err error)
}

// Options configures the reverse proxy handler.
type Options struct {
	UpstreamBaseURL       string
	UpstreamAPIKey        string
	MaxInferenceBodyBytes int64
	Authenticator         KeyAuthenticator
	Recorder              LogRecorder
	TokenizeBridge        TokenizeBridge
	Logger                *slog.Logger
}

// Handler implements virtual-key authenticated, zero-buffering multi-protocol reverse proxying.
type Handler struct {
	upstreamURL           *url.URL
	upstreamAPIKey        string
	maxInferenceBodyBytes int64
	auth                  KeyAuthenticator
	recorder              LogRecorder
	tokenizeBridge        TokenizeBridge
	logger                *slog.Logger
	rp                    *httputil.ReverseProxy
}

type proxyMetaKey struct{}

type proxyMeta struct {
	keyID       int64
	endpoint    string
	model       string
	trafficType string
	viaXAPIKey  bool
	tap         *UsageTap
	statusCode  int
}

// NewHandler builds a zero-buffering ReverseProxy handler targeting the configured CLIProxyAPI.
func NewHandler(opts Options) (*Handler, error) {
	if opts.Authenticator == nil {
		return nil, errors.New("proxy authenticator is required")
	}
	if opts.Recorder == nil {
		return nil, errors.New("proxy log recorder is required")
	}
	u, err := url.Parse(strings.TrimRight(opts.UpstreamBaseURL, "/"))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("invalid upstream base URL %q", opts.UpstreamBaseURL)
	}
	if opts.MaxInferenceBodyBytes <= 0 {
		opts.MaxInferenceBodyBytes = 16 << 20
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}

	h := &Handler{
		upstreamURL:           u,
		upstreamAPIKey:        opts.UpstreamAPIKey,
		maxInferenceBodyBytes: opts.MaxInferenceBodyBytes,
		auth:                  opts.Authenticator,
		recorder:              opts.Recorder,
		tokenizeBridge:        opts.TokenizeBridge,
		logger:                opts.Logger,
	}

	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   15 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     false,
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		DisableCompression:    true, // Prevent automatic gzip injection on inference streams.
	}

	h.rp = &httputil.ReverseProxy{
		FlushInterval:  -1,
		Transport:      transport,
		Rewrite:        h.rewriteRequest,
		ModifyResponse: h.modifyResponse,
		ErrorHandler:   h.handleProxyError,
	}

	return h, nil
}

// IsManagementPath returns true if raw or cleaned path targets any management route.
func IsManagementPath(rawPath, escapedRawPath string) bool {
	candidates := []string{rawPath, escapedRawPath}
	for _, c := range candidates {
		if c == "" {
			continue
		}
		if unescaped, err := url.PathUnescape(c); err == nil {
			c = unescaped
		}
		cleaned := strings.ToLower(path.Clean("/" + c))
		if strings.Contains(cleaned, "/management/") || strings.HasSuffix(cleaned, "/management") {
			return true
		}
		lowerRaw := strings.ToLower(c)
		if strings.Contains(lowerRaw, "/management/") || strings.HasSuffix(lowerRaw, "/management") {
			return true
		}
	}
	return false
}

// IsAllowedProxyPath returns true for permitted AI inference, media, and realtime endpoints.
func IsAllowedProxyPath(rawPath string) bool {
	cleaned := path.Clean("/" + rawPath)
	allowedExact := []string{
		"/responses",
		"/chat/completions",
		"/messages",
		"/realtime",
		"/embeddings",
		"/tokenize-text",
	}
	for _, exact := range allowedExact {
		if cleaned == exact {
			return true
		}
	}
	allowedPrefixes := []string{
		"/v1/",
		"/responses/",
		"/realtime/",
		"/audio/",
		"/images/",
		"/videos/",
	}
	for _, prefix := range allowedPrefixes {
		if strings.HasPrefix(cleaned, prefix) {
			return true
		}
	}
	return false
}

// ExtractVirtualKey extracts a virtual API key from Authorization: Bearer or x-api-key.
func ExtractVirtualKey(r *http.Request) (key string, viaXAPIKey bool) {
	if auth := strings.TrimSpace(r.Header.Get("Authorization")); auth != "" {
		if len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
			token := strings.TrimSpace(auth[7:])
			if token != "" {
				return token, false
			}
		}
	}
	if xKey := strings.TrimSpace(r.Header.Get("x-api-key")); xKey != "" {
		return xKey, true
	}
	return "", false
}

// ServeHTTP authenticates the virtual key, classifies the traffic lane, proxies without buffering,
// and records normalized metadata into the async SQLite store.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if IsManagementPath(r.URL.Path, r.URL.RawPath) {
		writeJSONError(w, http.StatusForbidden, "management endpoints are forbidden via proxy")
		return
	}
	if !IsAllowedProxyPath(r.URL.Path) {
		writeJSONError(w, http.StatusNotFound, "endpoint not found")
		return
	}

	rawKey, viaXAPIKey := ExtractVirtualKey(r)
	apiKey, ok := h.auth.Authenticate(rawKey)
	if !ok {
		writeJSONError(w, http.StatusUnauthorized, "invalid or revoked api key")
		return
	}

	start := time.Now()
	cleanEndpoint := path.Clean("/" + r.URL.Path)
	if r.Method == http.MethodPost && isTokenizeTextPath(cleanEndpoint) && h.tokenizeBridge != nil && h.tokenizeBridge.MgmtConfigured() {
		h.handleTokenizeText(w, r, apiKey.ID, cleanEndpoint, start)
		return
	}

	meta := &proxyMeta{
		keyID:      apiKey.ID,
		endpoint:   cleanEndpoint,
		viaXAPIKey: viaXAPIKey,
	}

	switch {
	case isWebSocketUpgrade(r):
		meta.trafficType = store.TrafficWebSocket
	case isJSONMediaType(r.Header.Get("Content-Type")):
		meta.trafficType = store.TrafficInference
		if err := h.prepareInferenceBody(r, meta); err != nil {
			writeJSONError(w, http.StatusBadRequest, "failed to read request body")
			return
		}
	case r.Header.Get("Content-Type") != "":
		meta.trafficType = store.TrafficMedia
	default:
		// Bodyless GET/DELETE requests (e.g. GET /v1/responses/{id}) default to inference metadata.
		meta.trafficType = store.TrafficInference
	}

	outReq := r.WithContext(context.WithValue(r.Context(), proxyMetaKey{}, meta))
	tw := &trackingResponseWriter{
		ResponseWriter: w,
		meta:           meta,
	}

	h.rp.ServeHTTP(tw, outReq)

	statusCode := meta.statusCode
	if statusCode == 0 {
		statusCode = tw.statusCode
	}
	if statusCode == 0 {
		statusCode = http.StatusOK
	}

	entry := store.RequestLog{
		KeyID:       meta.keyID,
		CreatedAt:   time.Now().Unix(),
		Endpoint:    meta.endpoint,
		Model:       meta.model,
		TrafficType: meta.trafficType,
		StatusCode:  statusCode,
		LatencyMs:   time.Since(start).Milliseconds(),
	}

	if meta.trafficType == store.TrafficInference && meta.tap != nil {
		u := meta.tap.Result()
		if entry.Model == "" && u.Model != "" {
			entry.Model = u.Model
		}
		if u.Found {
			entry.UncachedInputTokens = u.UncachedInputTokens
			entry.CachedInputTokens = u.CachedInputTokens
			entry.OutputTokens = u.OutputTokens
			entry.ReasoningTokens = u.ReasoningTokens
		}
	}

	h.recorder.EnqueueLog(entry)
}

func (h *Handler) rewriteRequest(pr *httputil.ProxyRequest) {
	pr.SetURL(h.upstreamURL)
	pr.Out.Host = h.upstreamURL.Host

	// Preserve client IP headers while stripping virtual credentials completely.
	pr.SetXForwarded()
	pr.Out.Header.Del("Authorization")
	pr.Out.Header.Del("x-api-key")

	meta, _ := pr.In.Context().Value(proxyMetaKey{}).(*proxyMeta)
	if h.upstreamAPIKey != "" {
		if meta != nil && meta.viaXAPIKey && strings.HasSuffix(strings.ToLower(meta.endpoint), "/messages") {
			pr.Out.Header.Set("x-api-key", h.upstreamAPIKey)
			pr.Out.Header.Set("Authorization", "Bearer "+h.upstreamAPIKey)
		} else {
			pr.Out.Header.Set("Authorization", "Bearer "+h.upstreamAPIKey)
		}
	}

	if meta != nil && meta.trafficType == store.TrafficInference {
		// Prevent upstream gzip/br encoding from scrambling streaming SSE/JSON usage extraction.
		pr.Out.Header.Set("Accept-Encoding", "identity")
	}
}

func (h *Handler) modifyResponse(resp *http.Response) error {
	meta, _ := resp.Request.Context().Value(proxyMetaKey{}).(*proxyMeta)
	if meta == nil {
		return nil
	}

	meta.statusCode = resp.StatusCode
	if meta.trafficType != store.TrafficInference {
		return nil
	}

	ct := resp.Header.Get("Content-Type")
	if isBinaryMediaType(ct) {
		meta.trafficType = store.TrafficMedia
		return nil
	}

	mediaType, _, _ := mime.ParseMediaType(ct)
	if strings.EqualFold(mediaType, "text/event-stream") {
		ensureNoTransformCacheControl(resp.Header)
	}

	// Only attach usage tap to text/event-stream or JSON responses.
	if strings.EqualFold(mediaType, "text/event-stream") || isJSONMediaType(ct) || mediaType == "" {
		meta.tap = NewUsageTap(meta.endpoint, ct)
	}
	return nil
}

func (h *Handler) handleProxyError(w http.ResponseWriter, r *http.Request, err error) {
	meta, _ := r.Context().Value(proxyMetaKey{}).(*proxyMeta)
	if errors.Is(err, context.Canceled) {
		if meta != nil {
			meta.statusCode = 499
		}
		return
	}

	status := http.StatusBadGateway
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		status = http.StatusGatewayTimeout
	}
	if meta != nil {
		meta.statusCode = status
	}
	h.logger.Warn("upstream proxy error", "endpoint", r.URL.Path, "status", status, "err", err)
	writeJSONError(w, status, "upstream gateway error")
}

// prepareInferenceBody peeks up to MaxInferenceBodyBytes+1 bytes from a JSON inference request.
// Within limit: parses only top-level keys via map[string]json.RawMessage to extract model and
// inject stream_options.include_usage=true on streaming chat completions.
// Over limit: skips parsing and reconstructs a lossless streaming reader.
func (h *Handler) prepareInferenceBody(r *http.Request, meta *proxyMeta) error {
	if r.Body == nil || r.Body == http.NoBody {
		return nil
	}

	origBody := r.Body
	limit := h.maxInferenceBodyBytes
	buf, err := io.ReadAll(io.LimitReader(origBody, limit+1))
	if err != nil {
		return err
	}

	if int64(len(buf)) > limit {
		// Oversized body: pass through completely untouched without buffering the rest.
		r.Body = &compositeReadCloser{
			Reader: io.MultiReader(bytes.NewReader(buf), origBody),
			Closer: origBody,
		}
		return nil
	}
	_ = origBody.Close()

	if len(bytes.TrimSpace(buf)) > 0 {
		var top map[string]json.RawMessage
		if err := json.Unmarshal(buf, &top); err == nil && top != nil {
			if rawModel, ok := top["model"]; ok {
				var m string
				if err := json.Unmarshal(rawModel, &m); err == nil {
					meta.model = m
				}
			}

			if isChatCompletionsPath(meta.endpoint) && shouldInjectStreamOptions(top) {
				top["stream_options"] = json.RawMessage(`{"include_usage":true}`)
				if rewritten, err := json.Marshal(top); err == nil {
					buf = rewritten
				}
			}
		}
	}

	r.Body = io.NopCloser(bytes.NewReader(buf))
	r.ContentLength = int64(len(buf))
	r.Header.Del("Transfer-Encoding")
	r.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(buf)), nil
	}
	return nil
}

type compositeReadCloser struct {
	io.Reader
	io.Closer
}

type trackingResponseWriter struct {
	http.ResponseWriter
	meta       *proxyMeta
	statusCode int
}

func (tw *trackingResponseWriter) Unwrap() http.ResponseWriter {
	return tw.ResponseWriter
}

func (tw *trackingResponseWriter) WriteHeader(code int) {
	if tw.statusCode == 0 {
		tw.statusCode = code
	}
	if tw.meta != nil && tw.meta.statusCode == 0 {
		tw.meta.statusCode = code
	}
	tw.ResponseWriter.WriteHeader(code)
}

func (tw *trackingResponseWriter) Write(p []byte) (int, error) {
	if tw.statusCode == 0 {
		tw.statusCode = http.StatusOK
	}
	n, err := tw.ResponseWriter.Write(p)
	if n > 0 && tw.meta != nil && tw.meta.tap != nil {
		_, _ = tw.meta.tap.Write(p[:n])
	}
	return n, err
}

func (tw *trackingResponseWriter) Flush() {
	if fl, ok := tw.ResponseWriter.(http.Flusher); ok {
		fl.Flush()
	}
}

func (tw *trackingResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hj, ok := tw.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, errors.New("underlying ResponseWriter does not support hijacking")
	}
	return hj.Hijack()
}

func isWebSocketUpgrade(r *http.Request) bool {
	return strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), "websocket")
}

func isJSONMediaType(contentType string) bool {
	if contentType == "" {
		return false
	}
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return false
	}
	return strings.EqualFold(mediaType, "application/json") || strings.HasSuffix(strings.ToLower(mediaType), "+json")
}

func isBinaryMediaType(contentType string) bool {
	if contentType == "" {
		return false
	}
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return false
	}
	mt := strings.ToLower(mediaType)
	return strings.HasPrefix(mt, "audio/") ||
		strings.HasPrefix(mt, "image/") ||
		strings.HasPrefix(mt, "video/") ||
		mt == "application/octet-stream"
}

func isChatCompletionsPath(cleanEndpoint string) bool {
	p := strings.ToLower(strings.TrimRight(cleanEndpoint, "/"))
	return p == "/v1/chat/completions" || p == "/chat/completions"
}

func isTokenizeTextPath(cleanEndpoint string) bool {
	p := strings.ToLower(strings.TrimRight(cleanEndpoint, "/"))
	return p == "/v1/tokenize-text" || p == "/tokenize-text"
}

func (h *Handler) handleTokenizeText(w http.ResponseWriter, r *http.Request, keyID int64, cleanEndpoint string, start time.Time) {
	record := func(model string, status int) {
		h.recorder.EnqueueLog(store.RequestLog{
			KeyID:       keyID,
			CreatedAt:   time.Now().Unix(),
			Endpoint:    cleanEndpoint,
			Model:       model,
			TrafficType: store.TrafficInference,
			StatusCode:  status,
			LatencyMs:   time.Since(start).Milliseconds(),
		})
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, maxTokenizeBodyBytes+1))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "failed to read request body")
		record("", http.StatusBadRequest)
		return
	}
	if int64(len(body)) > maxTokenizeBodyBytes {
		writeJSONError(w, http.StatusRequestEntityTooLarge, "tokenize request body too large")
		record("", http.StatusRequestEntityTooLarge)
		return
	}

	var model string
	if len(bytes.TrimSpace(body)) > 0 {
		var top map[string]json.RawMessage
		if err := json.Unmarshal(body, &top); err == nil && top != nil {
			if rawModel, ok := top["model"]; ok {
				_ = json.Unmarshal(rawModel, &model)
			}
		}
	}

	statusCode, respBody, err := h.tokenizeBridge.TokenizeText(r.Context(), body)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			record(model, 499)
			return
		}
		status := http.StatusBadGateway
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			status = http.StatusGatewayTimeout
		}
		h.logger.Warn("tokenize-text bridge error", "endpoint", cleanEndpoint, "status", status, "err", err)
		writeJSONError(w, status, "upstream tokenize bridge error")
		record(model, status)
		return
	}
	if statusCode <= 0 {
		statusCode = http.StatusBadGateway
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(statusCode)
	_, _ = w.Write(respBody)
	record(model, statusCode)
}

func shouldInjectStreamOptions(top map[string]json.RawMessage) bool {
	rawStream, ok := top["stream"]
	if !ok {
		return false
	}
	var isStream bool
	if err := json.Unmarshal(rawStream, &isStream); err != nil || !isStream {
		return false
	}
	rawOpts, exists := top["stream_options"]
	if !exists || bytes.Equal(bytes.TrimSpace(rawOpts), []byte("null")) {
		return true
	}
	return false
}

func ensureNoTransformCacheControl(hdr http.Header) {
	existing := hdr.Get("Cache-Control")
	if existing == "" {
		hdr.Set("Cache-Control", "no-cache, no-transform")
		return
	}
	lower := strings.ToLower(existing)
	if !strings.Contains(lower, "no-transform") {
		hdr.Set("Cache-Control", existing+", no-transform")
	}
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{
			"message": msg,
			"type":    "gateway_error",
		},
	})
}
