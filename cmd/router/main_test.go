package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func testGateway(t *testing.T, providers ...Provider) *gateway {
	t.Helper()
	cfg := Config{Providers: providers}
	cfg.Routing.TTFT = 1
	cfg.Routing.Retries = 2
	cfg.Routing.Circuit.Threshold = 2
	cfg.Routing.Circuit.Cooldown = 30
	cfg.defaults()
	return &gateway{cfg: cfg, client: &http.Client{Transport: &http.Transport{ResponseHeaderTimeout: time.Second}}, states: map[string]*stats{}, sticky: map[string]stickyItem{}, logs: make([]record, 100)}
}
func TestProxyDoesNotForwardClientUserAgentToProvider(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.UserAgent(); got != "Go-http-client/1.1" {
			t.Errorf("upstream User-Agent=%q, want Go HTTP client's default", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"ok"}}]}`)
	}))
	defer upstream.Close()
	g := testGateway(t, Provider{Name: "up", Protocol: "openai", BaseURL: upstream.URL, Models: map[string]string{"m": "m"}})
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","stream":false,"messages":[]}`))
	req.Header.Set("User-Agent", "Python-urllib/3.11")
	rec := httptest.NewRecorder()
	g.proxy(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%q", rec.Code, rec.Body.String())
	}
}

func TestStreamingFalse200FailsOverBeforeWritingHeaders(t *testing.T) {
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"error":{"message":"upstream overloaded"}}`)
	}))
	defer bad.Close()
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n")
	}))
	defer good.Close()
	g := testGateway(t, Provider{Name: "bad", Protocol: "openai", BaseURL: bad.URL, Priority: 10, Models: map[string]string{"m": "m"}}, Provider{Name: "good", Protocol: "openai", BaseURL: good.URL, Priority: 5, Models: map[string]string{"m": "m"}})
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true,"messages":[]}`))
	rec := httptest.NewRecorder()
	g.proxy(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"content":"ok"`) {
		t.Fatalf("status=%d body=%q", rec.Code, rec.Body.String())
	}
	if len(g.getLogRecords()) != 1 || g.getLogRecords()[0].Retries != 1 || g.getLogRecords()[0].Channel != "good" {
		t.Fatalf("unexpected log: %+v", g.getLogRecords())
	}
}

func TestSessionStickyAcrossRequests(t *testing.T) {
	var first, second atomic.Int32
	makeServer := func(counter *atomic.Int32) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			counter.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n")
		}))
	}
	a, b := makeServer(&first), makeServer(&second)
	defer a.Close()
	defer b.Close()
	g := testGateway(t, Provider{Name: "a", Protocol: "openai", BaseURL: a.URL, Priority: 10, Models: map[string]string{"m": "m"}}, Provider{Name: "b", Protocol: "openai", BaseURL: b.URL, Priority: 5, Models: map[string]string{"m": "m"}})
	for range 3 {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true,"messages":[]}`))
		req.Header.Set("X-Session-Id", "conversation-1")
		rec := httptest.NewRecorder()
		g.proxy(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%q", rec.Code, rec.Body.String())
		}
	}
	if first.Load() != 3 || second.Load() != 0 {
		t.Fatalf("requests a=%d b=%d", first.Load(), second.Load())
	}
}

func TestCancelPropagatesToUpstream(t *testing.T) {
	connected := make(chan struct{})
	cancelled := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		close(connected)
		<-r.Context().Done()
		close(cancelled)
	}))
	defer upstream.Close()
	g := testGateway(t, Provider{Name: "up", Protocol: "openai", BaseURL: upstream.URL, Models: map[string]string{"m": "m"}})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true,"messages":[]}`)).WithContext(ctx)
	done := make(chan struct{})
	go func() { g.proxy(httptest.NewRecorder(), req); close(done) }()
	select {
	case <-connected:
	case <-time.After(time.Second):
		t.Fatal("upstream request did not start")
	}
	cancel()
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("upstream request was not cancelled")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("proxy did not return after client cancel")
	}
}

func (g *gateway) getLogRecords() []record {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := []record{}
	for _, v := range g.logs {
		if !v.Time.IsZero() {
			out = append(out, v)
		}
	}
	return out
}

func (g *gateway) lastLog() record {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.logs[(g.index+len(g.logs)-1)%len(g.logs)]
}
func TestStreamIdleTimeoutCutsOffUpstreamAndRecordsSoftFailure(t *testing.T) {
	upstreamCancelled := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		if _, err := io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n"); err != nil {
			return
		}
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		<-r.Context().Done()
		close(upstreamCancelled)
	}))
	defer upstream.Close()
	g := testGateway(t, Provider{Name: "up", Protocol: "openai", BaseURL: upstream.URL, Models: map[string]string{"m": "m"}})
	g.cfg.Routing.StreamIdleTimeout = 1
	g.cfg.Routing.Circuit.Threshold = 1
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true,"messages":[]}`))
	rec := httptest.NewRecorder()
	g.proxy(rec, req)
	if !strings.Contains(rec.Body.String(), "partial") || !strings.Contains(rec.Body.String(), `"server_error"`) || strings.Contains(rec.Body.String(), "[DONE]") {
		t.Fatalf("expected partial output followed by an explicit stream error, got %q", rec.Body.String())
	}
	if log := g.lastLog(); log.Status != 598 || log.Error != "stream idle timeout" {
		t.Fatalf("unexpected idle-timeout log: %+v", log)
	}
	if got := g.state("m", "up").State; got != "open" {
		t.Fatalf("state=%q, want open", got)
	}
	select {
	case <-upstreamCancelled:
	case <-time.After(time.Second):
		t.Fatal("upstream request was not cancelled after idle timeout")
	}
}

func TestResponsesRouteAndFirstContentGate(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/responses" || r.URL.RawQuery != "mode=stream" {
			t.Errorf("upstream URL=%q", r.URL.String())
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if body["model"] != "upstream-model" {
			t.Errorf("upstream model=%v", body["model"])
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: response.created\ndata: {\"type\":\"response.created\"}\n\nevent: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"ready\"}\n\nevent: response.completed\ndata: {\"type\":\"response.completed\"}\n\n")
	}))
	defer upstream.Close()
	g := testGateway(t, Provider{Name: "responses", Protocol: "openai", BaseURL: upstream.URL + "/v1", Models: map[string]string{"m": "upstream-model"}})
	req := httptest.NewRequest(http.MethodPost, "/v1/responses?mode=stream", strings.NewReader(`{"model":"m","stream":true,"input":"hello"}`))
	rec := httptest.NewRecorder()
	g.proxy(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"delta":"ready"`) {
		t.Fatalf("status=%d body=%q", rec.Code, rec.Body.String())
	}
	if got := g.lastLog().Channel; got != "responses" {
		t.Fatalf("channel=%q", got)
	}
}

func TestResponsesToolEventIsAValidFirstChunk(t *testing.T) {
	if !validDelta(`{"type":"response.function_call_arguments.delta","delta":"{\"x\":"}`, "openai", true) {
		t.Fatal("function-call argument delta should pass the first-content gate")
	}
	if validDelta(`{"type":"response.output_item.added","item":{"type":"message","content":[]}}`, "openai", true) {
		t.Fatal("empty output item must not pass the first-content gate")
	}
	if !upstreamSSEError(`{"type":"response.failed","response":{"status":"failed"}}`) {
		t.Fatal("failed Responses event must be classified as an upstream error")
	}
}

func TestTimeoutDefaultsAndModelOverrides(t *testing.T) {
	cfg := Config{}
	cfg.defaults()
	if cfg.Routing.TTFT != 60 || cfg.Routing.StreamIdleTimeout != 60 || cfg.Routing.MinTPS != 15 {
		t.Fatalf("TTFT=%d idle=%d min_tps=%g", cfg.Routing.TTFT, cfg.Routing.StreamIdleTimeout, cfg.Routing.MinTPS)
	}
	g := testGateway(t)
	g.cfg.Routing.TTFT = 30
	g.cfg.Routing.StreamIdleTimeout = 60
	ttft, idle := 45, 90
	modelTTFT, modelIdle := 75, 120
	p := Provider{TTFT: &ttft, StreamIdleTimeout: &idle, ModelOverrides: map[string]ModelOverride{"m": {TTFT: &modelTTFT, StreamIdleTimeout: &modelIdle}}}
	gotTTFT, gotIdle := g.timeouts(p, "m")
	providerTTFT, providerIdle := g.timeouts(Provider{TTFT: &ttft, StreamIdleTimeout: &idle}, "other")
	if providerTTFT != 45*time.Second || providerIdle != 90*time.Second {
		t.Fatalf("provider TTFT=%s idle=%s", providerTTFT, providerIdle)
	}
	if gotTTFT != 75*time.Second || gotIdle != 120*time.Second {
		t.Fatalf("TTFT=%s idle=%s", gotTTFT, gotIdle)
	}
}
func TestStatusJSONUsesDashboardFieldNames(t *testing.T) {
	g := testGateway(t, Provider{Name: "up", Protocol: "openai", BaseURL: "http://127.0.0.1", Models: map[string]string{"m": "m"}})
	rec := httptest.NewRecorder()
	g.status(rec, httptest.NewRequest(http.MethodGet, "/api/status", nil))
	var got map[string][]map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got["m"][0]["channel"] != "up" || got["m"][0]["state"] != "closed" {
		t.Fatalf("unexpected status JSON: %s", rec.Body.String())
	}
}
