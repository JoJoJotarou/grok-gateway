package proxy_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"grok-gateway/internal/proxy"
	"grok-gateway/internal/store"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func setupProxyTestEnv(t *testing.T, upstreamHandler http.Handler, internalKey string, maxBodyBytes int64) (*httptest.Server, *store.Store, string, store.APIKey, string) {
	t.Helper()
	upstream := httptest.NewServer(upstreamHandler)
	t.Cleanup(upstream.Close)

	dbPath := filepath.Join(t.TempDir(), "proxy-test.db")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	st, err := store.Open(dbPath, logger)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = st.Close(ctx)
	})

	rawKey, key, err := st.CreateKey(context.Background(), "Test-Client")
	if err != nil {
		t.Fatalf("CreateKey: %v", err)
	}

	h, err := proxy.NewHandler(proxy.Options{
		UpstreamBaseURL:       upstream.URL,
		UpstreamAPIKey:        internalKey,
		MaxInferenceBodyBytes: maxBodyBytes,
		Authenticator:         st,
		Recorder:              st,
		Logger:                logger,
	})
	if err != nil {
		t.Fatalf("proxy.NewHandler: %v", err)
	}

	gw := httptest.NewServer(h)
	t.Cleanup(gw.Close)
	return gw, st, rawKey, key, dbPath
}

func TestProxy_AuthSwapManagementBlockAndInferenceStreaming(t *testing.T) {
	t.Parallel()

	var upstreamHits atomic.Int32
	secretPrompt := "TOP_SECRET_PROMPT_DO_NOT_LOG_12345"
	secretReply := "TOP_SECRET_COMPLETION_DO_NOT_LOG_67890"

	upstreamHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)

		// Verify virtual key is NEVER forwarded and internal key IS injected.
		if auth := r.Header.Get("Authorization"); auth != "Bearer sk-internal-upstream" {
			t.Errorf("upstream Authorization = %q, want Bearer sk-internal-upstream", auth)
		}
		if r.URL.Path == "/v1/messages" {
			if xk := r.Header.Get("x-api-key"); xk != "sk-internal-upstream" {
				t.Errorf("upstream x-api-key on /v1/messages = %q, want sk-internal-upstream", xk)
			}
		} else if r.Header.Get("x-api-key") != "" {
			t.Errorf("unexpected x-api-key forwarded to OpenAI endpoint: %q", r.Header.Get("x-api-key"))
		}
		if ae := r.Header.Get("Accept-Encoding"); ae != "identity" {
			t.Errorf("upstream Accept-Encoding = %q, want identity", ae)
		}

		switch r.URL.Path {
		case "/v1/chat/completions":
			bodyBytes, err := io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("read body: %v", err)
				return
			}
			var payload map[string]any
			if err := json.Unmarshal(bodyBytes, &payload); err != nil {
				t.Errorf("unmarshal body: %v", err)
				return
			}
			streamOpts, ok := payload["stream_options"].(map[string]any)
			if !ok || streamOpts["include_usage"] != true {
				t.Errorf("expected injected stream_options.include_usage=true, got %#v", payload["stream_options"])
			}

			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			flusher, _ := w.(http.Flusher)
			_, _ = fmt.Fprintf(w, "data: {\"id\":\"1\",\"model\":\"grok-4.7-build-fast\",\"choices\":[{\"delta\":{\"content\":%q}}]}\n\n", secretReply)
			if flusher != nil {
				flusher.Flush()
			}
			_, _ = io.WriteString(w, "data: {\"id\":\"1\",\"model\":\"grok-4.7-build-fast\",\"choices\":[],\"usage\":{\"prompt_tokens\":1000,\"completion_tokens\":220,\"prompt_tokens_details\":{\"cached_tokens\":800},\"completion_tokens_details\":{\"reasoning_tokens\":70}}}\n\n")
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
			if flusher != nil {
				flusher.Flush()
			}

		case "/v1/messages":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"id":"msg_1","model":"grok-4.7","content":[{"type":"text","text":"ok"}],"usage":{"input_tokens":300,"cache_creation_input_tokens":50,"cache_read_input_tokens":950,"output_tokens":180}}`)

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})

	gw, st, rawKey, key, dbPath := setupProxyTestEnv(t, upstreamHandler, "sk-internal-upstream", 16<<20)

	// 1. Management paths MUST be blocked (403) even with valid virtual key.
	for _, blockedPath := range []string{
		"/v0/management/auth-files",
		"/v8/management/requests/api-call",
		"/v1/../v0/management/auth-files",
	} {
		req, _ := http.NewRequest(http.MethodGet, gw.URL+blockedPath, nil)
		req.Header.Set("Authorization", "Bearer "+rawKey)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("blocked path %s request failed: %v", blockedPath, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("blocked path %s status = %d, want 403", blockedPath, resp.StatusCode)
		}
	}
	if upstreamHits.Load() != 0 {
		t.Fatalf("management probes hit upstream %d times!", upstreamHits.Load())
	}

	// 2. Unrelated path returns 404 without hitting upstream.
	respFav, err := http.Get(gw.URL + "/favicon.ico")
	if err != nil {
		t.Fatalf("favicon request: %v", err)
	}
	_ = respFav.Body.Close()
	if respFav.StatusCode != http.StatusNotFound {
		t.Fatalf("/favicon.ico status = %d, want 404", respFav.StatusCode)
	}

	// 3. Missing/invalid key returns 401 without hitting upstream.
	reqUnauth, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/chat/completions", strings.NewReader(`{"model":"grok-4.7"}`))
	reqUnauth.Header.Set("Content-Type", "application/json")
	respUnauth, err := http.DefaultClient.Do(reqUnauth)
	if err != nil {
		t.Fatalf("unauth request: %v", err)
	}
	_ = respUnauth.Body.Close()
	if respUnauth.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauth status = %d, want 401", respUnauth.StatusCode)
	}
	if upstreamHits.Load() != 0 {
		t.Fatalf("unauth request hit upstream!")
	}

	// 4. Valid streaming chat completion injects stream_options, sets no-transform, logs normalized usage.
	reqBody := fmt.Sprintf(`{"model":"grok-4.7-build-fast","stream":true,"messages":[{"role":"user","content":%q}]}`, secretPrompt)
	reqChat, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/chat/completions", strings.NewReader(reqBody))
	reqChat.Header.Set("Authorization", "Bearer "+rawKey)
	reqChat.Header.Set("Content-Type", "application/json; charset=utf-8")
	reqChat.Header.Set("Accept-Encoding", "gzip")
	respChat, err := http.DefaultClient.Do(reqChat)
	if err != nil {
		t.Fatalf("chat request: %v", err)
	}
	chatBytes, err := io.ReadAll(respChat.Body)
	_ = respChat.Body.Close()
	if err != nil {
		t.Fatalf("read chat response: %v", err)
	}
	if respChat.StatusCode != http.StatusOK {
		t.Fatalf("chat status = %d, want 200", respChat.StatusCode)
	}
	if !strings.Contains(respChat.Header.Get("Cache-Control"), "no-transform") {
		t.Fatalf("expected Cache-Control to include no-transform, got %q", respChat.Header.Get("Cache-Control"))
	}
	if !strings.Contains(string(chatBytes), secretReply) {
		t.Fatalf("chat response missing upstream payload: %q", string(chatBytes))
	}

	// 5. Anthropic x-api-key auth works and normalizes non-streaming usage.
	reqAnthropic, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/messages", strings.NewReader(`{"model":"grok-4.7","messages":[{"role":"user","content":"hi"}]}`))
	reqAnthropic.Header.Set("x-api-key", rawKey)
	reqAnthropic.Header.Set("Content-Type", "application/json")
	respAnth, err := http.DefaultClient.Do(reqAnthropic)
	if err != nil {
		t.Fatalf("anthropic request: %v", err)
	}
	_, _ = io.Copy(io.Discard, respAnth.Body)
	_ = respAnth.Body.Close()
	if respAnth.StatusCode != http.StatusOK {
		t.Fatalf("anthropic status = %d, want 200", respAnth.StatusCode)
	}

	// Flush logs and verify SQLite records + ZERO prompt/response plaintext residue.
	if err := st.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	logs, err := st.ListRecentLogsByKey(context.Background(), key.ID, 10)
	if err != nil {
		t.Fatalf("ListRecentLogsByKey: %v", err)
	}
	if len(logs) != 2 {
		t.Fatalf("len(logs) = %d, want 2", len(logs))
	}
	// logs[0] is most recent (/v1/messages), logs[1] is /v1/chat/completions.
	if logs[0].Endpoint != "/v1/messages" || logs[0].UncachedInputTokens != 350 || logs[0].CachedInputTokens != 950 || logs[0].OutputTokens != 180 {
		t.Fatalf("unexpected Anthropic log: %+v", logs[0])
	}
	if logs[1].Endpoint != "/v1/chat/completions" || logs[1].UncachedInputTokens != 200 || logs[1].CachedInputTokens != 800 || logs[1].OutputTokens != 220 || logs[1].ReasoningTokens != 70 {
		t.Fatalf("unexpected OpenAI Chat log: %+v", logs[1])
	}

	// Scan main DB + WAL + SHM files and positively verify logged metadata exists so the privacy check is non-vacuous.
	var dbScan strings.Builder
	for _, p := range []string{dbPath, dbPath + "-wal", dbPath + "-shm"} {
		b, err := os.ReadFile(p)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			t.Fatalf("read db file %s: %v", p, err)
		}
		dbScan.Write(b)
	}
	dbContent := dbScan.String()
	if !strings.Contains(dbContent, "/v1/chat/completions") {
		t.Fatal("expected /v1/chat/completions in SQLite/WAL files (test sanity check failed)")
	}
	if strings.Contains(dbContent, secretPrompt) || strings.Contains(dbContent, secretReply) {
		t.Fatal("privacy violation: prompt or response plaintext found in SQLite/WAL files!")
	}

	// 6. Revoke key -> immediate 401 on subsequent call.
	revoked := store.KeyStatusRevoked
	if _, err := st.UpdateKey(context.Background(), key.ID, &revoked, nil, nil); err != nil {
		t.Fatalf("revoke key: %v", err)
	}
	reqAfterRevoke, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/chat/completions", strings.NewReader(`{"model":"grok-4.7"}`))
	reqAfterRevoke.Header.Set("Authorization", "Bearer "+rawKey)
	reqAfterRevoke.Header.Set("Content-Type", "application/json")
	respRev, err := http.DefaultClient.Do(reqAfterRevoke)
	if err != nil {
		t.Fatalf("revoked request: %v", err)
	}
	_ = respRev.Body.Close()
	if respRev.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status after revoke = %d, want 401", respRev.StatusCode)
	}
}

func TestProxy_MediaPassThroughOversizedBodyAndWebSocketHijack(t *testing.T) {
	t.Parallel()

	audioBinary := []byte{0x49, 0x44, 0x33, 0x03, 0x00, 0x01, 0x02, 0x03, 0xFF, 0xFE}
	multipartPayload := "--boundary\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.wav\"\r\n\r\nRAW_AUDIO_BYTES\r\n--boundary--\r\n"

	upstreamHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/audio/transcriptions":
			b, _ := io.ReadAll(r.Body)
			if string(b) != multipartPayload {
				t.Errorf("multipart body mutated: got %q", string(b))
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"text":"hello"}`)

		case "/v1/audio/speech":
			w.Header().Set("Content-Type", "audio/mpeg")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(audioBinary)

		case "/v1/responses":
			// Verify oversized JSON body streamed intact without truncation.
			b, _ := io.ReadAll(r.Body)
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"received_len":%d,"usage":{"input_tokens":10,"output_tokens":5}}`, len(b))

		case "/v1/realtime":
			if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			hj, ok := w.(http.Hijacker)
			if !ok {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			conn, rw, err := hj.Hijack()
			if err != nil {
				return
			}
			defer func() { _ = conn.Close() }()
			_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
			_ = rw.Flush()
			// Echo one line back and close.
			line, err := rw.ReadString('\n')
			if err == nil {
				_, _ = rw.WriteString("echo:" + line)
				_ = rw.Flush()
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})

	// Set tiny 128-byte inference body cap to test oversized streaming pass-through!
	gw, st, rawKey, key, _ := setupProxyTestEnv(t, upstreamHandler, "", 128)

	// 1. Multipart upload -> traffic_type=media, tokens=0.
	reqMulti, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/audio/transcriptions", strings.NewReader(multipartPayload))
	reqMulti.Header.Set("Authorization", "Bearer "+rawKey)
	reqMulti.Header.Set("Content-Type", "multipart/form-data; boundary=boundary")
	respMulti, err := http.DefaultClient.Do(reqMulti)
	if err != nil {
		t.Fatalf("multipart request: %v", err)
	}
	_, _ = io.Copy(io.Discard, respMulti.Body)
	_ = respMulti.Body.Close()
	if respMulti.StatusCode != http.StatusOK {
		t.Fatalf("multipart status = %d", respMulti.StatusCode)
	}

	// 2. JSON request -> binary audio/mpeg response -> reclassified as traffic_type=media, tokens=0.
	reqTTS, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/audio/speech", strings.NewReader(`{"model":"grok-tts","input":"hello"}`))
	reqTTS.Header.Set("Authorization", "Bearer "+rawKey)
	reqTTS.Header.Set("Content-Type", "application/json")
	respTTS, err := http.DefaultClient.Do(reqTTS)
	if err != nil {
		t.Fatalf("tts request: %v", err)
	}
	gotAudio, _ := io.ReadAll(respTTS.Body)
	_ = respTTS.Body.Close()
	if !bytes.Equal(gotAudio, audioBinary) {
		t.Fatalf("audio binary mismatch: got %x, want %x", gotAudio, audioBinary)
	}

	// 3. Oversized JSON inference request (> 128 bytes) streams verbatim without error.
	bigJSON := fmt.Sprintf(`{"model":"grok-4.7","input":%q}`, strings.Repeat("Z", 512))
	reqBig, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/responses", strings.NewReader(bigJSON))
	reqBig.Header.Set("Authorization", "Bearer "+rawKey)
	reqBig.Header.Set("Content-Type", "application/json")
	respBig, err := http.DefaultClient.Do(reqBig)
	if err != nil {
		t.Fatalf("oversized request: %v", err)
	}
	bigRespBytes, _ := io.ReadAll(respBig.Body)
	_ = respBig.Body.Close()
	wantFragment := fmt.Sprintf(`"received_len":%d`, len(bigJSON))
	if !strings.Contains(string(bigRespBytes), wantFragment) {
		t.Fatalf("oversized body truncated! got %s, want %s", string(bigRespBytes), wantFragment)
	}

	// 4. Real WebSocket raw upgrade handshake + bidirectional echo.
	parsedGW, _ := url.Parse(gw.URL)
	conn, err := net.DialTimeout("tcp", parsedGW.Host, 3*time.Second)
	if err != nil {
		t.Fatalf("dial gw: %v", err)
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	wsReq := fmt.Sprintf(
		"GET /v1/realtime HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
		parsedGW.Host,
		rawKey,
	)
	if _, err := io.WriteString(conn, wsReq); err != nil {
		t.Fatalf("write ws upgrade: %v", err)
	}
	br := bufio.NewReader(conn)
	statusLine, err := br.ReadString('\n')
	if err != nil || !strings.Contains(statusLine, "101") {
		t.Fatalf("expected 101 status line, got %q (err=%v)", statusLine, err)
	}
	for {
		hdr, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read upgrade headers: %v", err)
		}
		if hdr == "\r\n" {
			break
		}
	}
	if _, err := io.WriteString(conn, "ping-voice\n"); err != nil {
		t.Fatalf("write ws frame: %v", err)
	}
	echoed, err := br.ReadString('\n')
	if err != nil || echoed != "echo:ping-voice\n" {
		t.Fatalf("ws echo = %q (err=%v), want echo:ping-voice\\n", echoed, err)
	}
	_ = conn.Close()

	// Wait briefly for server-side hijack goroutine to record log, then flush.
	time.Sleep(50 * time.Millisecond)
	if err := st.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	logs, err := st.ListRecentLogsByKey(context.Background(), key.ID, 10)
	if err != nil {
		t.Fatalf("ListRecentLogsByKey: %v", err)
	}
	if len(logs) != 4 {
		t.Fatalf("len(logs) = %d, want 4: %+v", len(logs), logs)
	}

	byEndpoint := make(map[string]store.RequestLog, len(logs))
	for _, lg := range logs {
		byEndpoint[lg.Endpoint] = lg
	}
	if lg := byEndpoint["/v1/audio/transcriptions"]; lg.TrafficType != store.TrafficMedia || lg.OutputTokens != 0 {
		t.Fatalf("unexpected multipart log: %+v", lg)
	}
	if lg := byEndpoint["/v1/audio/speech"]; lg.TrafficType != store.TrafficMedia || lg.Model != "grok-tts" || lg.OutputTokens != 0 {
		t.Fatalf("unexpected tts log: %+v", lg)
	}
	if lg := byEndpoint["/v1/responses"]; lg.TrafficType != store.TrafficInference || lg.UncachedInputTokens != 10 || lg.OutputTokens != 5 {
		t.Fatalf("unexpected oversized inference log: %+v", lg)
	}
	if lg := byEndpoint["/v1/realtime"]; lg.TrafficType != store.TrafficWebSocket || lg.StatusCode != http.StatusSwitchingProtocols || lg.OutputTokens != 0 {
		t.Fatalf("unexpected websocket log: %+v", lg)
	}
}
