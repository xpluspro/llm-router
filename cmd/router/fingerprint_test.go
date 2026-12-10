package main

import (
	"context"
	"encoding/json"
	"llm-router/internal/fingerprint"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func TestCalibrationPolicyAndSessionPin(t *testing.T) {
	server := func(text string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				Max int `json:"max_tokens"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Max != 1 {
				t.Error("invalid probe")
			}
			json.NewEncoder(w).Encode(map[string]any{"usage": map[string]int{"prompt_tokens": 19}, "choices": []any{map[string]any{"message": map[string]string{"content": text}}}})
		}))
	}
	a, b := server("1"), server("9")
	defer a.Close()
	defer b.Close()
	g := testGateway(t, Provider{Name: "trusted", BaseURL: a.URL, Protocol: "openai", Models: map[string]string{"m": "up"}}, Provider{Name: "fast", BaseURL: b.URL, Protocol: "openai", Priority: 50, Models: map[string]string{"m": "up"}})
	cfg := fingerprint.Defaults()
	cfg.BaselineFile = filepath.Join(t.TempDir(), "baselines.yaml")
	g.cfg.Fingerprint = cfg
	var err error
	g.engine, err = fingerprint.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	action := func(channel, op string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("POST", "/api/channel/action", strings.NewReader(`{"model":"m","session_id":"s","channel":"`+channel+`","action":"`+op+`"}`))
		w := httptest.NewRecorder()
		g.action(w, r)
		if w.Code != 200 {
			t.Fatalf("%s %s", op, w.Body.String())
		}
		return w
	}
	candidates := func(session string) []Provider { return g.candidates("m", session, "/v1/chat/completions", "adaptive") }
	action("trusted", "calibrate")
	v := action("fast", "fingerprint")
	if !strings.Contains(v.Body.String(), `"Degraded"`) {
		t.Fatal(v.Body.String())
	}
	if cs := candidates("s"); len(cs) != 1 || cs[0].Name != "trusted" {
		t.Fatal(cs)
	}
	action("fast", "pin")
	if cs := candidates("s"); len(cs) != 0 {
		t.Fatal(cs)
	}
	if cs := candidates("other"); len(cs) != 1 {
		t.Fatal(cs)
	}
	action("", "unpin")
	g.bind("s", "m", "fast", "adaptive")
	g.cfg.Fingerprint.OnDegraded = "demote"
	if cs := candidates("s"); len(cs) != 2 || cs[1].Name != "fast" {
		t.Fatal(cs)
	}
	g.cfg.Fingerprint.OnDegraded = "warn_only"
	if cs := candidates("s"); cs[0].Name != "fast" {
		t.Fatal(cs)
	}
	action("fast", "recover")
	g.cfg.Fingerprint.OnDegraded = "quarantine"
	if cs := candidates("s"); len(cs) != 2 {
		t.Fatal(cs)
	}
}

func TestFailedCalibrationPreservesFingerprintState(t *testing.T) {
	text := "7"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"usage": map[string]int{"prompt_tokens": 19}, "choices": []any{map[string]any{"message": map[string]string{"content": text}}}})
	}))
	defer server.Close()
	p := Provider{Name: "channel", BaseURL: server.URL, Protocol: "openai", Models: map[string]string{"m": "up"}}
	g := testGateway(t, p)
	cfg := fingerprint.Defaults()
	cfg.BaselineFile = filepath.Join(t.TempDir(), "baselines.yaml")
	cfg.TokenizerRepeats = 1
	cfg.DistSampleCount = 1
	g.cfg.Fingerprint = cfg
	var err error
	g.engine, err = fingerprint.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.runCheck(context.Background(), "m", p, true); err != nil {
		t.Fatal(err)
	}
	s := g.state("m", p.Name)
	text = ""
	for _, previous := range []string{"Verified", "Degraded"} {
		s.mu.Lock()
		s.Fingerprint.Status = previous
		s.mu.Unlock()
		if _, err := g.runCheck(context.Background(), "m", p, true); err == nil {
			t.Fatal("empty calibration unexpectedly succeeded")
		}
		s.mu.Lock()
		status := s.Fingerprint.Status
		s.mu.Unlock()
		if status != previous {
			t.Fatalf("failed calibration changed status from %q to %q", previous, status)
		}
	}
	if tokens, _, ok := g.engine.Baseline("m"); !ok || tokens != 19 {
		t.Fatalf("failed calibration changed baseline: tokens=%v ok=%v", tokens, ok)
	}
}
