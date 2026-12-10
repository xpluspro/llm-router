package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"llm-router/internal/fingerprint"
)

func suspect(status string) bool { return status == "Injected" || status == "Degraded" }

func (g *gateway) reserve(model, channel, strategy string) bool {
	s := g.state(model, channel)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Disabled || s.State == "open" || (suspect(s.Fingerprint.Status) && (g.cfg.Fingerprint.OnDegraded == "quarantine" || strategy == "quality_first" || strategy == "strict_priority")) {
		return false
	}
	if s.State == "half-open" {
		if s.ProbeInFlight {
			return false
		}
		s.ProbeInFlight = true
	}
	return true
}

func (g *gateway) setPin(w http.ResponseWriter, model, session, channel string) {
	if session == "" || model == "" {
		http.Error(w, "model and session_id required", 400)
		return
	}
	key := session + "\x00" + model
	g.mu.Lock()
	if channel == "" {
		delete(g.pins, key)
	} else {
		if g.pins == nil {
			g.pins = make(map[string]string)
		}
		g.pins[key] = channel
	}
	g.mu.Unlock()
	g.events.Publish(map[string]any{"type": "update", "model": model, "channel": channel, "session_id": session})
	jsonResponse(w, 200, map[string]bool{"ok": true})
}

func (g *gateway) publishRoute(model, channel, session string, out *result) {
	s := g.state(model, channel)
	s.mu.Lock()
	status := s.Fingerprint.Status
	s.mu.Unlock()
	g.events.Publish(map[string]any{"type": "route", "model": model, "channel": channel, "session_id": session, "strategy": out.strategy, "effective_cost_cny": g.quote(model, g.provider(channel)), "ttft": out.ttft, "tps": out.tps, "fingerprint_status": status})
}

func (g *gateway) observe(model string, p Provider, session string, out *result) {
	if g.engine == nil {
		return
	}
	s := g.state(model, p.Name)
	s.mu.Lock()
	reason := s.Observation.Observe(out.sample, p.Models[model], session, out.ttft, out.tps, 0)
	s.mu.Unlock()
	if reason != "" {
		g.events.Publish(map[string]any{"type": "fingerprint", "model": model, "channel": p.Name, "session_id": session, "reason": reason})
		g.scheduleCheck(model, p)
	}
}

func (g *gateway) fingerprintLoop() {
	t := time.NewTicker(time.Duration(g.cfg.Fingerprint.IntervalMin) * time.Minute)
	defer t.Stop()
	for now := range t.C {
		g.mu.Lock()
		active := now.Sub(g.lastTraffic) <= time.Hour
		g.mu.Unlock()
		if g.cfg.Fingerprint.OnlyWhenActive && !active {
			continue
		}
		for _, p := range g.cfg.Providers {
			for model := range p.Models {
				g.scheduleCheck(model, p)
			}
		}
	}
}

// A provider outage or a burst of anomalous completions should start only one sampling run.
func (g *gateway) scheduleCheck(model string, p Provider) {
	if !g.fingerprintEnabled(p) {
		return
	}
	s := g.state(model, p.Name)
	s.mu.Lock()
	if s.Checking || s.Disabled || time.Now().Before(s.NextCheck) {
		s.mu.Unlock()
		return
	}
	s.Checking = true
	s.NextCheck = time.Now().Add(time.Minute)
	s.mu.Unlock()
	go func() { _, _ = g.runCheck(context.Background(), model, p, false) }()
}

func (g *gateway) manualCheck(w http.ResponseWriter, r *http.Request, model string, p Provider, calibrate bool) {
	if g.engine == nil {
		http.Error(w, "fingerprinting disabled", 409)
		return
	}
	s := g.state(model, p.Name)
	s.mu.Lock()
	if s.Checking {
		s.mu.Unlock()
		http.Error(w, "check already in progress", 409)
		return
	}
	s.Checking = true
	s.mu.Unlock()
	res, err := g.runCheck(r.Context(), model, p, calibrate)
	if err != nil {
		http.Error(w, err.Error(), 502)
		return
	}
	jsonResponse(w, 200, res)
}

func (g *gateway) runCheck(ctx context.Context, model string, p Provider, calibrate bool) (fingerprint.Result, error) {
	s := g.state(model, p.Name)
	timeout, _ := g.timeouts(p, model)
	res, err := g.engine.Run(ctx, model, calibrate, func(ctx context.Context, prompt string) (int, string, error) {
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return g.sampleFingerprint(ctx, p, model, prompt)
	})
	s.mu.Lock()
	s.Checking = false
	if err == nil {
		s.Fingerprint = res
	}
	status := s.Fingerprint.Status
	s.mu.Unlock()
	event := map[string]any{"type": "fingerprint", "model": model, "channel": p.Name, "fingerprint_status": status}
	if err != nil {
		event["reason"] = err.Error()
	} else {
		event["reason"] = res.FailReason
	}
	g.events.Publish(event)
	return res, err
}

// Probe the configured channel directly. Routing these requests through the proxy would sample backups.
func (g *gateway) sampleFingerprint(ctx context.Context, p Provider, logical, prompt string) (int, string, error) {
	path := "/chat/completions"
	payload := map[string]any{"model": p.Models[logical], "temperature": 1.0, "max_tokens": 1, "messages": []map[string]string{{"role": "user", "content": prompt}}}
	if p.Protocol == "anthropic" {
		path = "/messages"
	}
	if p.FingerprintAPI == "responses" {
		path = "/responses"
		delete(payload, "messages")
		delete(payload, "max_tokens")
		payload["input"] = prompt
		payload["max_output_tokens"] = 1
	}
	base := strings.TrimRight(p.BaseURL, "/")
	if !strings.HasSuffix(base, "/v1") {
		base += "/v1"
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return 0, "", err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", base+path, bytes.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	if p.Protocol == "anthropic" {
		req.Header.Set("anthropic-version", "2023-06-01")
		req.Header.Set("x-api-key", p.APIKey)
	} else if p.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+p.APIKey)
	}
	resp, err := g.client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return 0, "", fmt.Errorf("fingerprint upstream HTTP %d", resp.StatusCode)
	}
	var v struct {
		Error json.RawMessage
		Usage struct {
			Prompt int `json:"prompt_tokens"`
			Input  int `json:"input_tokens"`
		}
		Choices []struct{ Message struct{ Content string } }
		Content []struct{ Text string }
		Output  []struct{ Content []struct{ Text string } }
	}
	if err = json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&v); err != nil {
		return 0, "", err
	}
	if len(v.Error) > 0 && string(v.Error) != "null" {
		return 0, "", errors.New("upstream reported probe error")
	}
	tokens := v.Usage.Prompt
	if tokens == 0 {
		tokens = v.Usage.Input
	}
	var text string
	switch {
	case len(v.Choices) > 0:
		text = v.Choices[0].Message.Content
	case len(v.Content) > 0:
		text = v.Content[0].Text
	default:
		for _, item := range v.Output {
			for _, part := range item.Content {
				text += part.Text
			}
		}
	}
	return tokens, text, nil
}
