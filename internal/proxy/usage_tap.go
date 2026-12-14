package proxy

import (
	"bytes"
	"encoding/json"
	"mime"
	"strings"
)

const (
	maxTapBufferBytes = 2 << 20 // 2 MiB direct parse cap; above this we scan head/tail slices
	tapTailWindowSize = 32 << 10
	tapHeadWindowSize = 4 << 10
)

type protocolKind int

const (
	protoAuto protocolKind = iota
	protoOpenAIChat
	protoOpenAIResponses
	protoAnthropic
)

// NormalizedUsage holds protocol-normalized token counts extracted from an inference response.
type NormalizedUsage struct {
	Model               string
	UncachedInputTokens int64
	CachedInputTokens   int64
	OutputTokens        int64
	ReasoningTokens     int64
	Found               bool
}

// UsageTap is a non-blocking, bounded-memory io.Writer that extracts normalized usage
// metadata from streaming SSE or non-streaming JSON LLM responses without buffering full bodies.
type UsageTap struct {
	proto protocolKind
	isSSE bool

	// SSE line accumulator
	lineBuf      []byte
	lineTail     []byte
	lineOverflow bool

	// Non-streaming JSON accumulator
	jsonBuf      []byte
	jsonHead     []byte
	jsonTail     []byte
	jsonOverflow bool

	// Accumulated state (needed for Anthropic multi-event SSE)
	model           string
	found           bool
	uncachedIn      int64
	cachedIn        int64
	output          int64
	reasoning       int64
	anthInput       int64
	anthCacheCreate int64
	anthCacheRead   int64
	anthOutput      int64
	anthFound       bool
}

// NewUsageTap constructs a streaming usage extractor for the given endpoint and response Content-Type.
func NewUsageTap(endpoint, contentType string) *UsageTap {
	mediaType, _, _ := mime.ParseMediaType(contentType)
	return &UsageTap{
		proto: detectProtocol(endpoint),
		isSSE: strings.EqualFold(mediaType, "text/event-stream"),
	}
}

func detectProtocol(endpoint string) protocolKind {
	p := strings.ToLower(strings.TrimRight(endpoint, "/"))
	switch {
	case strings.HasSuffix(p, "/chat/completions"):
		return protoOpenAIChat
	case strings.HasSuffix(p, "/messages"):
		return protoAnthropic
	case strings.Contains(p, "/responses"):
		return protoOpenAIResponses
	default:
		return protoAuto
	}
}

// Write consumes response body bytes incrementally without ever blocking or returning an error.
func (t *UsageTap) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if t.isSSE {
		t.writeSSE(p)
	} else {
		t.writeJSON(p)
	}
	return len(p), nil
}

func (t *UsageTap) writeSSE(p []byte) {
	for len(p) > 0 {
		idx := bytes.IndexByte(p, '\n')
		if idx < 0 {
			t.appendSSELine(p)
			return
		}
		t.appendSSELine(p[:idx])
		t.finishSSELine()
		p = p[idx+1:]
	}
}

func (t *UsageTap) appendSSELine(chunk []byte) {
	if len(chunk) == 0 {
		return
	}
	if !t.lineOverflow {
		if len(t.lineBuf)+len(chunk) <= maxTapBufferBytes {
			t.lineBuf = append(t.lineBuf, chunk...)
			return
		}
		// Switch to bounded tail mode for extraordinarily long single SSE lines (> 2 MiB).
		t.lineOverflow = true
		t.lineTail = appendTail(t.lineTail, t.lineBuf, tapTailWindowSize)
		t.lineBuf = t.lineBuf[:0]
	}
	t.lineTail = appendTail(t.lineTail, chunk, tapTailWindowSize)
}

func (t *UsageTap) finishSSELine() {
	if t.lineOverflow {
		t.parseOverflowLine(t.lineTail)
		t.lineTail = t.lineTail[:0]
		t.lineOverflow = false
		return
	}
	if len(t.lineBuf) > 0 {
		t.parseSSELine(t.lineBuf)
		t.lineBuf = t.lineBuf[:0]
	}
}

func (t *UsageTap) writeJSON(p []byte) {
	if len(t.jsonHead) < tapHeadWindowSize {
		need := tapHeadWindowSize - len(t.jsonHead)
		take := min(need, len(p))
		t.jsonHead = append(t.jsonHead, p[:take]...)
	}
	if !t.jsonOverflow {
		if len(t.jsonBuf)+len(p) <= maxTapBufferBytes {
			t.jsonBuf = append(t.jsonBuf, p...)
			return
		}
		t.jsonOverflow = true
		t.jsonTail = appendTail(t.jsonTail, t.jsonBuf, tapTailWindowSize)
		t.jsonBuf = nil
	}
	t.jsonTail = appendTail(t.jsonTail, p, tapTailWindowSize)
}

// Result finalizes parsing and returns normalized token usage.
func (t *UsageTap) Result() NormalizedUsage {
	if t.isSSE {
		if len(t.lineBuf) > 0 || t.lineOverflow {
			t.finishSSELine()
		}
	} else {
		if t.jsonOverflow {
			t.parseOverflowJSON(t.jsonHead, t.jsonTail)
		} else if len(t.jsonBuf) > 0 {
			t.parseJSONPayload(t.jsonBuf)
		}
	}

	if t.proto == protoAnthropic && t.anthFound {
		return NormalizedUsage{
			Model:               t.model,
			UncachedInputTokens: max(0, t.anthInput+t.anthCacheCreate),
			CachedInputTokens:   max(0, t.anthCacheRead),
			OutputTokens:        max(0, t.anthOutput),
			ReasoningTokens:     0,
			Found:               true,
		}
	}

	return NormalizedUsage{
		Model:               t.model,
		UncachedInputTokens: max(0, t.uncachedIn),
		CachedInputTokens:   max(0, t.cachedIn),
		OutputTokens:        max(0, t.output),
		ReasoningTokens:     max(0, t.reasoning),
		Found:               t.found,
	}
}

func (t *UsageTap) parseSSELine(rawLine []byte) {
	line := bytes.TrimSpace(rawLine)
	if !bytes.HasPrefix(line, []byte("data:")) {
		return
	}
	payload := bytes.TrimSpace(line[len("data:"):])
	if len(payload) == 0 || bytes.Equal(payload, []byte("[DONE]")) {
		return
	}
	// Quick prefilter: skip chunks that carry neither model nor usage metadata.
	hasUsage := bytes.Contains(payload, []byte(`"usage"`))
	hasModel := t.model == "" && bytes.Contains(payload, []byte(`"model"`))
	if !hasUsage && !hasModel {
		return
	}
	t.parseJSONPayload(payload)
}

func (t *UsageTap) parseOverflowLine(tail []byte) {
	if usageObj := extractLastUsageObject(tail); len(usageObj) > 0 {
		t.applyUsageObject(usageObj, "")
	}
}

func (t *UsageTap) parseOverflowJSON(head, tail []byte) {
	if t.model == "" {
		if m := extractStringField(head, "model"); m != "" {
			t.model = m
		}
	}
	if usageObj := extractLastUsageObject(tail); len(usageObj) > 0 {
		t.applyUsageObject(usageObj, "")
	}
}

type genericEnvelope struct {
	Type     string          `json:"type"`
	Model    string          `json:"model"`
	Usage    json.RawMessage `json:"usage"`
	Response *struct {
		Model string          `json:"model"`
		Usage json.RawMessage `json:"usage"`
	} `json:"response"`
	Message *struct {
		Model string          `json:"model"`
		Usage json.RawMessage `json:"usage"`
	} `json:"message"`
}

func (t *UsageTap) parseJSONPayload(payload []byte) {
	var env genericEnvelope
	if err := json.Unmarshal(payload, &env); err != nil {
		return
	}
	if t.model == "" {
		switch {
		case env.Model != "":
			t.model = env.Model
		case env.Response != nil && env.Response.Model != "":
			t.model = env.Response.Model
		case env.Message != nil && env.Message.Model != "":
			t.model = env.Message.Model
		}
	}

	// OpenAI Responses SSE: response.completed (or nested response.usage).
	if env.Response != nil && isValidJSONObject(env.Response.Usage) {
		t.applyUsageObject(env.Response.Usage, env.Type)
		return
	}

	// Anthropic SSE: message_start -> message.usage.
	if env.Message != nil && isValidJSONObject(env.Message.Usage) {
		t.applyUsageObject(env.Message.Usage, env.Type)
		return
	}

	// Top-level usage (OpenAI Chat streaming/non-streaming, Responses non-streaming, Anthropic non-streaming & message_delta).
	if isValidJSONObject(env.Usage) {
		t.applyUsageObject(env.Usage, env.Type)
	}
}

type rawUsagePayload struct {
	// OpenAI Chat
	PromptTokens        *int64 `json:"prompt_tokens"`
	CompletionTokens    *int64 `json:"completion_tokens"`
	PromptTokensDetails *struct {
		CachedTokens int64 `json:"cached_tokens"`
	} `json:"prompt_tokens_details"`
	CompletionTokensDetails *struct {
		ReasoningTokens int64 `json:"reasoning_tokens"`
	} `json:"completion_tokens_details"`

	// OpenAI Responses & Anthropic shared names
	InputTokens        *int64 `json:"input_tokens"`
	OutputTokens       *int64 `json:"output_tokens"`
	InputTokensDetails *struct {
		CachedTokens int64 `json:"cached_tokens"`
	} `json:"input_tokens_details"`
	OutputTokensDetails *struct {
		ReasoningTokens int64 `json:"reasoning_tokens"`
	} `json:"output_tokens_details"`

	// Anthropic cache fields
	CacheReadInputTokens     *int64 `json:"cache_read_input_tokens"`
	CacheCreationInputTokens *int64 `json:"cache_creation_input_tokens"`
}

func (t *UsageTap) applyUsageObject(raw json.RawMessage, eventType string) {
	var u rawUsagePayload
	if err := json.Unmarshal(raw, &u); err != nil {
		return
	}

	kind := t.proto
	if kind == protoAuto {
		switch {
		case u.PromptTokens != nil || u.CompletionTokens != nil:
			kind = protoOpenAIChat
		case u.CacheReadInputTokens != nil || u.CacheCreationInputTokens != nil || eventType == "message_start" || eventType == "message_delta":
			kind = protoAnthropic
		case u.InputTokens != nil || u.OutputTokens != nil:
			kind = protoOpenAIResponses
		default:
			return
		}
	}

	switch kind {
	case protoOpenAIChat:
		if u.PromptTokens == nil && u.CompletionTokens == nil {
			return
		}
		var prompt, completion, cached, reasoning int64
		if u.PromptTokens != nil {
			prompt = *u.PromptTokens
		}
		if u.CompletionTokens != nil {
			completion = *u.CompletionTokens
		}
		if u.PromptTokensDetails != nil {
			cached = u.PromptTokensDetails.CachedTokens
		}
		if u.CompletionTokensDetails != nil {
			reasoning = u.CompletionTokensDetails.ReasoningTokens
		}
		t.cachedIn = max(0, cached)
		t.uncachedIn = max(0, prompt-t.cachedIn)
		t.output = max(0, completion)
		t.reasoning = max(0, reasoning)
		t.found = true

	case protoOpenAIResponses:
		if u.InputTokens == nil && u.OutputTokens == nil {
			return
		}
		var input, output, cached, reasoning int64
		if u.InputTokens != nil {
			input = *u.InputTokens
		}
		if u.OutputTokens != nil {
			output = *u.OutputTokens
		}
		if u.InputTokensDetails != nil {
			cached = u.InputTokensDetails.CachedTokens
		}
		if u.OutputTokensDetails != nil {
			reasoning = u.OutputTokensDetails.ReasoningTokens
		}
		t.cachedIn = max(0, cached)
		t.uncachedIn = max(0, input-t.cachedIn)
		t.output = max(0, output)
		t.reasoning = max(0, reasoning)
		t.found = true

	case protoAnthropic:
		if u.InputTokens != nil {
			t.anthInput = *u.InputTokens
			t.anthFound = true
		}
		if u.CacheCreationInputTokens != nil {
			t.anthCacheCreate = *u.CacheCreationInputTokens
			t.anthFound = true
		}
		if u.CacheReadInputTokens != nil {
			t.anthCacheRead = *u.CacheReadInputTokens
			t.anthFound = true
		}
		if u.OutputTokens != nil {
			t.anthOutput = *u.OutputTokens
			t.anthFound = true
		}
	}
}

func isValidJSONObject(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) >= 2 && trimmed[0] == '{' && trimmed[len(trimmed)-1] == '}'
}

func appendTail(tail, chunk []byte, limit int) []byte {
	if len(chunk) >= limit {
		return append(tail[:0], chunk[len(chunk)-limit:]...)
	}
	if len(tail)+len(chunk) <= limit {
		return append(tail, chunk...)
	}
	keep := limit - len(chunk)
	copy(tail[:keep], tail[len(tail)-keep:])
	tail = tail[:keep]
	return append(tail, chunk...)
}

// extractLastUsageObject scans backward for `"usage":{...}` in a tail slice and extracts
// the balanced JSON object, tolerating truncated prefixes in huge responses.
func extractLastUsageObject(buf []byte) json.RawMessage {
	key := []byte(`"usage"`)
	idx := bytes.LastIndex(buf, key)
	if idx < 0 {
		return nil
	}
	rest := buf[idx+len(key):]
	colon := bytes.IndexByte(rest, ':')
	if colon < 0 {
		return nil
	}
	rest = bytes.TrimSpace(rest[colon+1:])
	if len(rest) == 0 || rest[0] != '{' {
		return nil
	}
	depth := 0
	inString := false
	escaped := false
	for i, b := range rest {
		if inString {
			if escaped {
				escaped = false
				continue
			}
			switch b {
			case '\\':
				escaped = true
			case '"':
				inString = false
			}
			continue
		}
		switch b {
		case '"':
			inString = true
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				candidate := rest[:i+1]
				if json.Valid(candidate) {
					return candidate
				}
				return nil
			}
		}
	}
	return nil
}

func extractStringField(buf []byte, field string) string {
	needle := []byte(`"` + field + `"`)
	idx := bytes.Index(buf, needle)
	if idx < 0 {
		return ""
	}
	rest := buf[idx+len(needle):]
	colon := bytes.IndexByte(rest, ':')
	if colon < 0 {
		return ""
	}
	rest = bytes.TrimSpace(rest[colon+1:])
	if len(rest) == 0 || rest[0] != '"' {
		return ""
	}
	for i := 1; i < len(rest); i++ {
		if rest[i] == '\\' {
			i++
			continue
		}
		if rest[i] == '"' {
			var out string
			if err := json.Unmarshal(rest[:i+1], &out); err == nil {
				return out
			}
			return ""
		}
	}
	return ""
}
