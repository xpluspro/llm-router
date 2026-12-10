// Package observation extracts lightweight signals from provider responses without
// retaining response content. It is intentionally independent of the router so it
// can be used by both complete-response and streaming paths.
package observation

import (
	"bytes"
	"encoding/json"
	"strings"
)

// JSON is one decoded JSON object from a response or an SSE data event.
type JSON map[string]any

// Sample is the aggregate observation for one provider response. A Sample is
// deliberately small: Add counts text, and never stores the response itself.
type Sample struct {
	InputTokens  float64
	OutputTokens float64

	// Add accepts an arbitrary chunk. The buffer is only used for incomplete
	// SSE lines and is bounded so a malformed stream cannot grow memory.
	pending        []byte
	seenOutput     float64
	hasOutputUsage bool
	billed         struct {
		input, output, cached, created float64
		hasInput, hasOutput            bool
	}
}

// BilledUsage excludes heuristic output counts and similarly named tool payload fields.
func (s Sample) BilledUsage() (input, output, cached, created float64, ok bool) {
	u := s.billed
	return u.input, u.output, u.cached, u.created, u.hasInput && u.hasOutput
}

const maxPending = 256 << 10

// Add consumes a complete JSON response, a JSON object, or one or more SSE
// data lines. It returns the last object decoded from data. Invalid or control
// lines return nil and do not change the sample.
func (s *Sample) Add(data []byte) JSON {
	if s == nil || len(data) == 0 {
		return nil
	}
	// A complete JSON body is common for non-streaming responses. Try it before
	// line handling because JSON strings and whitespace are valid input too.
	if j := decodeObject(bytes.TrimSpace(data)); j != nil {
		s.observeJSON(j)
		return j
	}

	if len(s.pending)+len(data) > maxPending {
		// Keep the most recent bounded suffix. A line prefix is not useful once
		// the stream has exceeded the limit.
		keep := maxPending - len(data)
		if keep < 0 {
			keep = 0
		}
		if keep > len(s.pending) {
			keep = len(s.pending)
		}
		s.pending = append(s.pending[len(s.pending)-keep:], data...)
	} else {
		s.pending = append(s.pending, data...)
	}

	var last JSON
	for {
		i := bytes.IndexByte(s.pending, '\n')
		if i < 0 {
			break
		}
		line := bytes.TrimSpace(s.pending[:i])
		s.pending = s.pending[i+1:]
		line = bytes.TrimSuffix(line, []byte("\r"))
		if !bytes.HasPrefix(line, []byte("data:")) {
			continue
		}
		payload := bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
		if j := decodeObject(payload); j != nil {
			s.observeJSON(j)
			last = j
		}
	}
	// A caller may provide a single data line without the SSE blank-line
	// terminator. Decode it eagerly while retaining a real partial JSON chunk.
	if len(s.pending) > 0 {
		line := bytes.TrimSpace(s.pending)
		if bytes.HasPrefix(line, []byte("data:")) {
			payload := bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
			if j := decodeObject(payload); j != nil {
				s.observeJSON(j)
				last = j
				s.pending = s.pending[:0]
			}
		}
	}
	return last
}

func decodeObject(data []byte) JSON {
	if len(data) == 0 || bytes.Equal(data, []byte("[DONE]")) {
		return nil
	}
	var j JSON
	if json.Unmarshal(data, &j) != nil || j == nil {
		return nil
	}
	return j
}

func (s *Sample) observeJSON(j JSON) {
	if usage, ok := j["usage"].(map[string]any); ok {
		s.readBilledUsage(usage)
	}
	for _, k := range []string{"message", "response"} {
		if envelope, ok := j[k].(map[string]any); ok {
			if usage, ok := envelope["usage"].(map[string]any); ok {
				s.readBilledUsage(usage)
			}
		}
	}
	s.walk(j)
}

func (s *Sample) walk(j JSON) {
	if usage, ok := j["usage"].(map[string]any); ok {
		s.readUsage(usage)
	}
	for k, v := range j {
		norm := strings.ToLower(strings.ReplaceAll(strings.ReplaceAll(k, "-", "_"), " ", "_"))
		if n, ok := number(v); ok {
			s.readMetric(norm, n)
		}
		switch x := v.(type) {
		case map[string]any:
			s.walk(x)
		case JSON:
			s.walk(x)
		case []any:
			for _, item := range x {
				if obj, ok := item.(map[string]any); ok {
					s.walk(obj)
				}
			}
		case string:
			if isOutputKey(norm) && x != "" {
				s.seenOutput += estimateTokens(x)
			}
		}
	}
	if !s.hasOutputUsage {
		s.OutputTokens = s.seenOutput
	}
}

func (s *Sample) readBilledUsage(u map[string]any) {
	for k, v := range u {
		n, ok := number(v)
		if !ok || n < 0 {
			continue
		}
		switch k {
		case "input_tokens", "prompt_tokens":
			s.billed.input = n
			s.billed.hasInput = true
		case "output_tokens", "completion_tokens":
			s.billed.output = n
			s.billed.hasOutput = true
		case "cache_read_input_tokens", "cache_read_tokens", "cached_tokens", "prompt_cached_tokens":
			s.billed.cached = n
		case "cache_creation_input_tokens", "cache_creation_tokens", "cache_write_tokens":
			s.billed.created = n
		}
	}
	for _, key := range []string{"input_tokens_details", "prompt_tokens_details"} {
		if d, ok := u[key].(map[string]any); ok {
			if n, ok := number(d["cached_tokens"]); ok && n >= 0 {
				s.billed.cached = n
			}
			if n, ok := number(d["cache_creation_input_tokens"]); ok && n >= 0 {
				s.billed.created = n
			}
			if n, ok := number(d["cache_write_tokens"]); ok && n >= 0 {
				s.billed.created = n
			}
		}
	}
}

func (s *Sample) readUsage(u map[string]any) {
	for k, raw := range u {
		if v, ok := number(raw); ok {
			s.readMetric(strings.ToLower(strings.ReplaceAll(strings.ReplaceAll(k, "-", "_"), " ", "_")), v)
		}
	}
}

func (s *Sample) readMetric(k string, v float64) {
	switch k {
	case "input_tokens", "prompt_tokens", "prompt_token_count":
		s.InputTokens = v
	case "output_tokens", "completion_tokens", "candidates_token_count":
		s.OutputTokens = v
		s.hasOutputUsage = true
	}
}

func number(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

func isOutputKey(k string) bool {
	return k == "content" || k == "text" || k == "delta" || strings.HasSuffix(k, "_text")
}

func estimateTokens(text string) float64 {
	// Four UTF-8 bytes is a conservative provider-independent token estimate.
	// It is used only for streams that omit usage.
	if text == "" {
		return 0
	}
	return float64((len(text) + 3) / 4)
}
