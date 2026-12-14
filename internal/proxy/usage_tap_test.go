package proxy_test

import (
	"fmt"
	"grok-gateway/internal/proxy"
	"strings"
	"testing"
)

func TestUsageTap_OpenAIChatNormalization(t *testing.T) {
	t.Parallel()

	t.Run("non-streaming subtracts cached from prompt_tokens", func(t *testing.T) {
		t.Parallel()
		tap := proxy.NewUsageTap("/v1/chat/completions", "application/json")
		body := `{"id":"chatcmpl-1","model":"grok-4.7","choices":[{"message":{"content":"hi"}}],"usage":{"prompt_tokens":1200,"completion_tokens":350,"prompt_tokens_details":{"cached_tokens":900},"completion_tokens_details":{"reasoning_tokens":120}}}`
		if _, err := tap.Write([]byte(body)); err != nil {
			t.Fatalf("Write: %v", err)
		}
		u := tap.Result()
		if u.UncachedInputTokens != 300 || u.CachedInputTokens != 900 || u.OutputTokens != 350 || u.ReasoningTokens != 120 {
			t.Fatalf("unexpected usage: %+v", u)
		}
		if u.Model != "grok-4.7" {
			t.Fatalf("model = %q, want grok-4.7", u.Model)
		}
	})

	t.Run("cached greater than prompt clamps uncached to zero", func(t *testing.T) {
		t.Parallel()
		tap := proxy.NewUsageTap("/chat/completions", "application/json")
		body := `{"usage":{"prompt_tokens":100,"completion_tokens":50,"prompt_tokens_details":{"cached_tokens":200}}}`
		_, _ = tap.Write([]byte(body))
		u := tap.Result()
		if u.UncachedInputTokens != 0 || u.CachedInputTokens != 200 || u.OutputTokens != 50 {
			t.Fatalf("unexpected clamped usage: %+v", u)
		}
	})

	t.Run("streaming SSE captures usage chunk across arbitrary TCP splits", func(t *testing.T) {
		t.Parallel()
		tap := proxy.NewUsageTap("/v1/chat/completions", "text/event-stream; charset=utf-8")
		sse := strings.Join([]string{
			`data: {"id":"1","model":"grok-4.7-build-fast","choices":[{"delta":{"content":"hello"}}]}`,
			"",
			`data: {"id":"1","model":"grok-4.7-build-fast","choices":[],"usage":{"prompt_tokens":2500,"completion_tokens":400,"prompt_tokens_details":{"cached_tokens":2000},"completion_tokens_details":{"reasoning_tokens":150}}}`,
			"",
			`data: [DONE]`,
			"",
		}, "\n")

		// Feed in tiny 7-byte slices to simulate arbitrary TCP fragmentation.
		for i := 0; i < len(sse); i += 7 {
			end := min(i+7, len(sse))
			_, _ = tap.Write([]byte(sse[i:end]))
		}
		u := tap.Result()
		if u.UncachedInputTokens != 500 || u.CachedInputTokens != 2000 || u.OutputTokens != 400 || u.ReasoningTokens != 150 {
			t.Fatalf("unexpected SSE chat usage: %+v", u)
		}
		if u.Model != "grok-4.7-build-fast" {
			t.Fatalf("model = %q", u.Model)
		}
	})
}

func TestUsageTap_OpenAIResponsesNormalizationAndLargeSSELine(t *testing.T) {
	t.Parallel()

	t.Run("SSE response.completed over 128KB does not truncate usage", func(t *testing.T) {
		t.Parallel()
		tap := proxy.NewUsageTap("/v1/responses", "text/event-stream")
		// Build a 160KB response.completed line (exceeds standard 64KB bufio.Scanner limit).
		bigPayload := strings.Repeat("x", 160*1024)
		line := fmt.Sprintf(
			"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"model\":\"grok-4.7\",\"output_text\":\"%s\",\"usage\":{\"input_tokens\":12400,\"output_tokens\":1100,\"input_tokens_details\":{\"cached_tokens\":9800},\"output_tokens_details\":{\"reasoning_tokens\":450}}}}\n\n",
			bigPayload,
		)
		_, _ = tap.Write([]byte(line))

		u := tap.Result()
		if u.UncachedInputTokens != 2600 || u.CachedInputTokens != 9800 || u.OutputTokens != 1100 || u.ReasoningTokens != 450 {
			t.Fatalf("unexpected large SSE responses usage: %+v", u)
		}
		if u.Model != "grok-4.7" {
			t.Fatalf("model = %q", u.Model)
		}
	})

	t.Run("non-streaming responses compact endpoint", func(t *testing.T) {
		t.Parallel()
		tap := proxy.NewUsageTap("/responses/compact", "application/json")
		body := `{"id":"resp_cmp","model":"grok-4.6","usage":{"input_tokens":8000,"output_tokens":900,"input_tokens_details":{"cached_tokens":6000},"output_tokens_details":{"reasoning_tokens":0}}}`
		_, _ = tap.Write([]byte(body))
		u := tap.Result()
		if u.UncachedInputTokens != 2000 || u.CachedInputTokens != 6000 || u.OutputTokens != 900 || u.ReasoningTokens != 0 {
			t.Fatalf("unexpected compact usage: %+v", u)
		}
	})

	t.Run("huge non-streaming JSON larger than buffer still extracts trailing usage", func(t *testing.T) {
		t.Parallel()
		tap := proxy.NewUsageTap("/v1/responses", "application/json")
		bigText := strings.Repeat("a", 5*1024*1024) // 5 MiB > typical 2-4 MiB cap
		body := fmt.Sprintf(
			`{"id":"resp_big","output":"%s","usage":{"input_tokens":4000,"output_tokens":600,"input_tokens_details":{"cached_tokens":3000},"output_tokens_details":{"reasoning_tokens":100}}}`,
			bigText,
		)
		_, _ = tap.Write([]byte(body))
		u := tap.Result()
		if u.UncachedInputTokens != 1000 || u.CachedInputTokens != 3000 || u.OutputTokens != 600 || u.ReasoningTokens != 100 {
			t.Fatalf("unexpected huge JSON usage: %+v", u)
		}
	})
}

func TestUsageTap_AnthropicMessagesNormalization(t *testing.T) {
	t.Parallel()

	t.Run("SSE combines message_start and message_delta without double counting", func(t *testing.T) {
		t.Parallel()
		tap := proxy.NewUsageTap("/v1/messages", "text/event-stream")
		sse := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_1","model":"grok-4.7","usage":{"input_tokens":400,"cache_creation_input_tokens":150,"cache_read_input_tokens":3200,"output_tokens":1}}}`,
			``,
			`event: content_block_delta`,
			`data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"world"}}`,
			``,
			`event: message_delta`,
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":280}}`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
		}, "\n")
		_, _ = tap.Write([]byte(sse))

		u := tap.Result()
		if u.UncachedInputTokens != 550 || u.CachedInputTokens != 3200 || u.OutputTokens != 280 || u.ReasoningTokens != 0 {
			t.Fatalf("unexpected Anthropic SSE usage: %+v", u)
		}
		if u.Model != "grok-4.7" {
			t.Fatalf("model = %q", u.Model)
		}
	})

	t.Run("non-streaming top-level usage", func(t *testing.T) {
		t.Parallel()
		tap := proxy.NewUsageTap("/messages", "application/json; charset=utf-8")
		body := `{"id":"msg_2","model":"grok-4.5","content":[{"type":"text","text":"ok"}],"usage":{"input_tokens":210,"cache_creation_input_tokens":90,"cache_read_input_tokens":1500,"output_tokens":75}}`
		_, _ = tap.Write([]byte(body))

		u := tap.Result()
		if u.UncachedInputTokens != 300 || u.CachedInputTokens != 1500 || u.OutputTokens != 75 || u.ReasoningTokens != 0 {
			t.Fatalf("unexpected Anthropic non-SSE usage: %+v", u)
		}
	})
}
