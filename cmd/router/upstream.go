package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"llm-router/internal/observation"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type result struct {
	strategy                                string
	sample                                  observation.Sample
	ok                                      bool
	committed                               bool
	status                                  int
	reason, channel                         string
	ttft, tps                               float64
	epoch                                   uint64
	hardOpen, completed                     bool
	neutral                                 bool
	inputTokens, outputTokens               int
	requestStart, firstTokenAt, lastTokenAt time.Time
	retryAfter                              time.Duration
}

// call preserves the single-attempt API used by probes and management calls.
func (g *gateway) call(parent context.Context, w http.ResponseWriter, original *http.Request, p Provider, logical string, body []byte, stream bool) *result {
	return g.callAttempt(parent, w, original, p, logical, body, stream)
}

func (g *gateway) callAttempt(parent context.Context, w http.ResponseWriter, original *http.Request, p Provider, logical string, body []byte, stream bool) *result {

	started := time.Now()
	out := &result{channel: p.Name, inputTokens: estimateInputTokens(body)}
	var obj map[string]json.RawMessage
	if json.Unmarshal(body, &obj) != nil {
		out.reason = "invalid JSON body"
		return out
	}
	model, _ := json.Marshal(p.Models[logical])
	obj["model"] = model
	payload, _ := json.Marshal(obj)
	path := original.URL.Path
	base := strings.TrimRight(p.BaseURL, "/")
	if strings.HasSuffix(base, "/v1") && strings.HasPrefix(path, "/v1/") {
		path = strings.TrimPrefix(path, "/v1")
	}
	isResponses := original.URL.Path == "/v1/responses"
	ttftTimeout, idleTimeout := g.timeouts(p, logical)
	if configured := g.cfg.firstTokenTimeout(logical, body); configured > 0 {
		ttftTimeout = configured
	}
	if p.TTFT != nil {
		ttftTimeout, _ = g.timeouts(p, logical)
	} else if override, ok := p.ModelOverrides[logical]; ok && override.TTFT != nil {
		ttftTimeout = time.Duration(*override.TTFT) * time.Second
	}
	var ctx context.Context
	var cancel context.CancelFunc
	if stream {
		ctx, cancel = context.WithCancel(parent)
	} else {
		ctx, cancel = context.WithTimeout(parent, ttftTimeout)
	}
	defer cancel()
	target := base + path
	if original.URL.RawQuery != "" {
		target += "?" + original.URL.RawQuery
	}
	req, err := http.NewRequestWithContext(ctx, "POST", target, bytes.NewReader(payload))
	if err != nil {
		out.reason = err.Error()
		return out
	}
	copyRequestHeaders(req.Header, original.Header)
	if p.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+p.APIKey)
	}
	if p.Protocol == "anthropic" {
		req.Header.Set("x-api-key", p.APIKey)
		req.Header.Set("anthropic-version", "2023-06-01")
	}
	req.Header.Set("Content-Type", "application/json")
	started = time.Now()
	out.requestStart = started
	headerWait := g.cfg.Routing.ConnectHeaderTimeout
	if headerWait <= 0 {
		headerWait = 10 * time.Second
	}
	headerTimedOut := make(chan struct{})
	headerTimer := time.AfterFunc(headerWait, func() { close(headerTimedOut); cancel() })
	resp, err := g.client.Do(req)
	if !headerTimer.Stop() {
		<-headerTimedOut
		if resp != nil {
			_ = resp.Body.Close()
		}
		out.hardOpen = true
		out.reason = "response header timeout"
		return out
	}
	if err != nil {
		out.hardOpen = errors.Is(err, context.DeadlineExceeded)
		out.reason = err.Error()
		out.neutral = errors.Is(err, context.Canceled) && errors.Is(parent.Err(), context.Canceled)
		return out
	}
	defer resp.Body.Close()
	out.status = resp.StatusCode
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		out.reason = fmt.Sprintf("HTTP %d", resp.StatusCode)
		out.hardOpen = resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500
		if resp.StatusCode == http.StatusTooManyRequests {
			out.retryAfter = parseRetryAfter(resp.Header.Get("Retry-After"), time.Now())
		}
		return out
	}
	if !stream {
		b, e := io.ReadAll(resp.Body)
		if e != nil {
			out.hardOpen = errors.Is(e, context.DeadlineExceeded)
			out.reason = e.Error()
			out.neutral = errors.Is(e, context.Canceled) && errors.Is(parent.Err(), context.Canceled)
			return out
		}
		if upstreamSSEError(string(b)) || !validNonStream(b, p.Protocol, isResponses) {
			out.hardOpen = true
			out.reason = "no data: empty or invalid response"
			return out
		}
		var event observation.JSON
		_ = json.Unmarshal(b, &event)
		out.sample.Add(b)
		out.firstTokenAt = time.Now()
		out.lastTokenAt = out.firstTokenAt
		out.outputTokens = int(out.sample.OutputTokens)
		if out.outputTokens <= 0 {
			out.outputTokens = max(1, (deltaBytes(event)+3)/4)
		}
		out.ttft = out.firstTokenAt.Sub(started).Seconds()
		copyResponseHeaders(w, resp.Header)
		w.WriteHeader(resp.StatusCode)
		if gate, ok := w.(interface{ attemptWon() bool }); ok && !gate.attemptWon() {
			out.neutral = true
			out.reason = "hedged loser"
			return out
		}
		_, _ = w.Write(b)
		out.ok = true
		out.committed = true
		out.completed = true
		return out
	}
	type lineResult struct {
		line string
		err  error
	}
	lines := make(chan lineResult, 1)
	go func() {
		br := bufio.NewReader(resp.Body)
		for {
			line, e := br.ReadString('\n')
			select {
			case lines <- lineResult{line, e}:
			case <-ctx.Done():
				return
			}
			if e != nil {
				return
			}
		}
	}()
	remainingTTFT := ttftTimeout - time.Since(started)
	if remainingTTFT < 0 {
		remainingTTFT = 0
	}
	timer := time.NewTimer(remainingTTFT)
	defer timer.Stop()
	var buffered bytes.Buffer
	var valid bool
	var firstErr error
	var generationStarted time.Time
	var generatedBytes int
	for !valid {
		select {
		case <-parent.Done():
			if errors.Is(parent.Err(), context.DeadlineExceeded) {
				out.hardOpen = true
				out.reason = "first-token deadline exceeded"
			} else {
				out.reason = "client cancelled"
				out.neutral = true
			}
			return out
		case <-timer.C:
			out.hardOpen = true
			out.reason = "TTFT timeout"
			return out
		case lr := <-lines:
			buffered.WriteString(lr.line)
			if buffered.Len() > 1<<20 {
				out.reason = "precommit response exceeds 1 MiB"
				return out
			}
			if upstreamSSEError(buffered.String()) {
				out.reason = "upstream error JSON"
				return out
			}
			if strings.HasPrefix(lr.line, "data:") {
				data := strings.TrimSpace(strings.TrimPrefix(lr.line, "data:"))
				if data == "[DONE]" || terminalSSEEvent(data) && !validDelta(data, p.Protocol, isResponses) {
					out.reason = "no data: stream ended before first content"
					return out
				}
				event := out.sample.Add([]byte(data))
				n := deltaBytes(event)
				generatedBytes += n
				if n > 0 {
					out.lastTokenAt = time.Now()
				}
				if upstreamSSEError(data) {
					out.reason = "upstream error event"
					return out
				}
				if validDelta(data, p.Protocol, isResponses) {
					valid = true
					generationStarted = time.Now()
					out.firstTokenAt = generationStarted
					if n > 0 {
						out.lastTokenAt = generationStarted
					}
					out.completed = terminalSSEEvent(data)
				}
			}
			if lr.err != nil {
				if !valid {
					if lr.err == io.EOF {
						out.reason = "EOF before first content"
					} else {
						out.reason = lr.err.Error()
						out.neutral = errors.Is(lr.err, context.Canceled) && errors.Is(parent.Err(), context.Canceled)
					}
					return out
				}
				firstErr = lr.err
			}
		}
	}
	out.ttft = time.Since(started).Seconds()
	copyResponseHeaders(w, resp.Header)
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(resp.StatusCode)
	if gate, ok := w.(interface{ attemptWon() bool }); ok && !gate.attemptWon() {
		out.neutral = true
		out.reason = "hedged loser"
		return out
	}
	out.committed = true
	flusher, _ := w.(http.Flusher)
	_, _ = w.Write(buffered.Bytes())
	if flusher != nil {
		flusher.Flush()
	}
	out.ok = true
	streamStart := generationStarted
	defer func() {
		if !streamStart.IsZero() {
			if out.lastTokenAt.IsZero() {
				out.lastTokenAt = out.firstTokenAt
			}
			out.outputTokens = max(1, (generatedBytes+3)/4)
			if _, output, _, _, reported := out.sample.BilledUsage(); reported && output > 0 {
				out.outputTokens = int(output)
			}
			seconds := out.lastTokenAt.Sub(streamStart).Seconds()
			if seconds > 0 {
				out.tps = float64(out.outputTokens) / seconds
			}
		}
	}()
	finished := out.completed
	if firstErr != nil && out.completed {
		return out
	}
	if firstErr != nil {
		out.ok = false
		out.hardOpen = true
		out.reason = "unexpected EOF after first content"
		out.neutral = errors.Is(firstErr, context.Canceled) && errors.Is(parent.Err(), context.Canceled)
		writeStreamError(w, p.Protocol, isResponses, flusher)
		return out
	}
	idle := time.NewTimer(idleTimeout)
	defer idle.Stop()
	for {
		select {
		case <-parent.Done():
			if errors.Is(parent.Err(), context.DeadlineExceeded) {
				out.ok = false
				out.hardOpen = true
				out.reason = "request deadline exceeded"
				writeStreamError(w, p.Protocol, isResponses, flusher)
			} else if !finished {
				out.reason = "client disconnected"
				out.neutral = true
			}
			return out
		case <-idle.C:
			out.ok = false
			out.reason = "stream idle timeout"
			out.completed = true
			writeStreamError(w, p.Protocol, isResponses, flusher)
			return out
		case lr := <-lines:
			if !idle.Stop() {
				select {
				case <-idle.C:
				default:
				}
			}
			idle.Reset(idleTimeout)
			if lr.line != "" {
				if strings.HasPrefix(lr.line, "data:") {
					data := strings.TrimSpace(strings.TrimPrefix(lr.line, "data:"))
					event := out.sample.Add([]byte(data))
					n := deltaBytes(event)
					generatedBytes += n
					if n > 0 {
						out.lastTokenAt = time.Now()
					}
					if data == "[DONE]" || event["type"] == "response.completed" || event["type"] == "message_stop" {
						finished = true
					} else if choices, ok := event["choices"].([]any); ok && len(choices) == 1 {
						choice, _ := choices[0].(map[string]any)
						if reason, _ := choice["finish_reason"].(string); reason != "" {
							finished = true
						}
					}
					if finished {
						out.completed = true
					}
				}
				if strings.HasPrefix(lr.line, "data:") && upstreamSSEError(strings.TrimSpace(strings.TrimPrefix(lr.line, "data:"))) {
					_, _ = io.WriteString(w, lr.line)
					_, _ = io.WriteString(w, "\n")
					if flusher != nil {
						flusher.Flush()
					}
					out.ok = false
					out.reason = "upstream error event"
					return out
				}
				_, _ = io.WriteString(w, lr.line)
				if flusher != nil {
					flusher.Flush()
				}
			}
			if lr.err != nil {
				if lr.err != io.EOF {
					out.ok = false
					out.hardOpen = true
					out.reason = lr.err.Error()
					out.neutral = errors.Is(lr.err, context.Canceled) && errors.Is(parent.Err(), context.Canceled)
					writeStreamError(w, p.Protocol, isResponses, flusher)
					return out
				}
				if !finished {
					out.ok = false
					out.hardOpen = true
					out.reason = "unexpected EOF after first content"
					writeStreamError(w, p.Protocol, isResponses, flusher)
				} else {
					out.completed = true
				}
				return out
			}
		}
	}
}

// Count incremental output only. Responses terminal snapshots repeat earlier text.
func deltaBytes(event observation.JSON) int {
	var delta map[string]any
	switch typ, _ := event["type"].(string); {
	case strings.HasPrefix(typ, "response.") && strings.HasSuffix(typ, ".delta"):
		text, _ := event["delta"].(string)
		return len(text)
	case typ == "content_block_delta":
		delta, _ = event["delta"].(map[string]any)
	default:
		choices, _ := event["choices"].([]any)
		if len(choices) > 0 {
			choice, _ := choices[0].(map[string]any)
			delta, _ = choice["delta"].(map[string]any)
		}
	}
	n := 0
	for _, k := range []string{"content", "reasoning_content", "reasoning", "text", "thinking", "partial_json"} {
		text, _ := delta[k].(string)
		n += len(text)
	}
	calls, _ := delta["tool_calls"].([]any)
	for _, item := range calls {
		call, _ := item.(map[string]any)
		fn, _ := call["function"].(map[string]any)
		args, _ := fn["arguments"].(string)
		n += len(args)
	}
	return n
}

func validNonStream(data []byte, protocol string, responses bool) bool {
	var event map[string]any
	if json.Unmarshal(data, &event) != nil || upstreamSSEError(string(data)) {
		return false
	}
	if responses {
		response, _ := event["output"].([]any)
		for _, raw := range response {
			item, _ := raw.(map[string]any)
			switch item["type"] {
			case "function_call":
				if item["name"] != nil || item["arguments"] != nil {
					return true
				}
			case "message":
				content, _ := item["content"].([]any)
				for _, partRaw := range content {
					part, _ := partRaw.(map[string]any)
					text, _ := part["text"].(string)
					if text != "" && (part["type"] == "output_text" || part["type"] == "refusal") {
						return true
					}
				}
			}
		}
		return false
	}
	if protocol == "anthropic" {
		content, _ := event["content"].([]any)
		for _, raw := range content {
			part, _ := raw.(map[string]any)
			switch part["type"] {
			case "text", "thinking":
				if thinking, _ := part["thinking"].(string); thinking != "" {
					return true
				}
				if text, _ := part["text"].(string); text != "" {
					return true
				}
			case "tool_use":
				if name, _ := part["name"].(string); name != "" {
					return true
				}
			}
		}
		return false
	}
	choices, _ := event["choices"].([]any)
	if len(choices) == 0 {
		return false
	}
	choice, _ := choices[0].(map[string]any)
	message, _ := choice["message"].(map[string]any)
	if text, _ := message["content"].(string); text != "" {
		return true
	}
	if text, _ := message["reasoning_content"].(string); text != "" {
		return true
	}
	if text, _ := message["reasoning"].(string); text != "" {
		return true
	}
	tools, _ := message["tool_calls"].([]any)
	for _, raw := range tools {
		tool, _ := raw.(map[string]any)
		if tool["function"] != nil || tool["id"] != nil {
			return true
		}
	}
	return false
}

func parseRetryAfter(value string, now time.Time) time.Duration {
	if seconds, err := strconv.Atoi(strings.TrimSpace(value)); err == nil && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	if at, err := http.ParseTime(value); err == nil && at.After(now) {
		return at.Sub(now)
	}
	return 0
}

func terminalSSEEvent(data string) bool {
	var event map[string]any
	if json.Unmarshal([]byte(data), &event) != nil {
		return false
	}
	typ, _ := event["type"].(string)
	if typ == "response.completed" || typ == "response.incomplete" || typ == "message_stop" {
		return true
	}
	if choices, ok := event["choices"].([]any); ok && len(choices) > 0 {
		choice, _ := choices[0].(map[string]any)
		if choice["finish_reason"] != nil && choice["finish_reason"] != "" {
			return true
		}
	}
	return false
}
func validDelta(data, protocol string, responses bool) bool {
	var event map[string]any
	if json.Unmarshal([]byte(data), &event) != nil {
		return false
	}
	if upstreamSSEError(data) {
		return false
	}
	if responses {
		typ, _ := event["type"].(string)
		switch typ {
		case "response.output_text.delta", "response.reasoning_summary_text.delta", "response.reasoning_text.delta", "response.function_call_arguments.delta", "response.output_text.done", "response.function_call_arguments.done":
			delta, _ := event["delta"].(string)
			if delta == "" {
				delta, _ = event["text"].(string)
			}
			if delta == "" {
				delta, _ = event["arguments"].(string)
			}
			return delta != ""
		case "response.output_item.added":
			item, _ := event["item"].(map[string]any)
			itemType, _ := item["type"].(string)
			if itemType == "function_call" {
				name, _ := item["name"].(string)
				return name != ""
			}
			if itemType == "message" {
				content, _ := item["content"].([]any)
				for _, part := range content {
					block, _ := part.(map[string]any)
					kind, _ := block["type"].(string)
					text, _ := block["text"].(string)
					if (kind == "output_text" || kind == "refusal") && text != "" {
						return true
					}
				}
			}
		}
		return false
	}
	if protocol == "anthropic" {
		typ, _ := event["type"].(string)
		if typ == "content_block_start" {
			block, _ := event["content_block"].(map[string]any)
			name, _ := block["name"].(string)
			return block["type"] == "tool_use" && name != ""
		}
		if typ != "content_block_delta" {
			return false
		}
		delta, _ := event["delta"].(map[string]any)
		for _, key := range []string{"text", "thinking"} {
			if text, _ := delta[key].(string); text != "" {
				return true
			}
		}
		text, _ := delta["partial_json"].(string)
		return text != ""
	}
	choices, _ := event["choices"].([]any)
	if len(choices) == 0 {
		return false
	}
	choice, _ := choices[0].(map[string]any)
	delta, _ := choice["delta"].(map[string]any)
	if text, _ := delta["content"].(string); text != "" {
		return true
	}
	if text, _ := delta["reasoning_content"].(string); text != "" {
		return true
	}
	if text, _ := delta["reasoning"].(string); text != "" {
		return true
	}
	tools, _ := delta["tool_calls"].([]any)
	for _, raw := range tools {
		call, _ := raw.(map[string]any)
		fn, _ := call["function"].(map[string]any)
		name, _ := fn["name"].(string)
		arguments, _ := fn["arguments"].(string)
		if name != "" || arguments != "" {
			return true
		}
	}
	return false
}

func upstreamSSEError(data string) bool {
	var event struct {
		Type     string          `json:"type"`
		Error    json.RawMessage `json:"error"`
		Response struct {
			Error json.RawMessage `json:"error"`
		} `json:"response"`
	}
	if json.Unmarshal([]byte(data), &event) != nil {
		return false
	}
	if event.Type == "error" || event.Type == "response.failed" || event.Type == "response.incomplete" {
		return true
	}
	return (len(event.Error) > 0 && string(event.Error) != "null") || (len(event.Response.Error) > 0 && string(event.Response.Error) != "null")
}

func writeStreamError(w http.ResponseWriter, protocol string, responses bool, flusher http.Flusher) {
	var event string
	switch {
	case responses:
		event = "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"code\":\"upstream_stream_error\",\"message\":\"upstream stream ended unexpectedly\"}}}\n\n"
	case protocol == "anthropic":
		event = "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"upstream stream ended unexpectedly\"}}\n\n"
	default:
		event = "data: {\"error\":{\"type\":\"server_error\",\"message\":\"upstream stream ended unexpectedly\"}}\n\n"
	}
	_, _ = io.WriteString(w, event)
	if flusher != nil {
		flusher.Flush()
	}
}
func copyRequestHeaders(dst, src http.Header) {
	for k, v := range src {
		if strings.EqualFold(k, "X-Router-Strategy") {
			continue
		}
		if strings.EqualFold(k, "Authorization") || strings.EqualFold(k, "Host") || strings.EqualFold(k, "Content-Length") || strings.EqualFold(k, "Connection") || strings.EqualFold(k, "User-Agent") {
			continue
		}
		dst[k] = append([]string(nil), v...)
	}
}
func copyResponseHeaders(dst http.ResponseWriter, src http.Header) {
	for _, k := range []string{"Content-Type", "Cache-Control", "X-Request-Id"} {
		if v := src.Values(k); len(v) > 0 {
			dst.Header()[k] = v
		}
	}
}
