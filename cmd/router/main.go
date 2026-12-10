package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"llm-router/internal/admin"
	"llm-router/internal/fingerprint"
	"llm-router/internal/observation"
	"llm-router/internal/pricing"
	"llm-router/internal/router"
	routerui "llm-router/ui"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Pricing     pricing.Config     `yaml:"pricing"`
	Fingerprint fingerprint.Config `yaml:"fingerprint"`
	Server      struct {
		Listen string `yaml:"listen"`
		APIKey string `yaml:"api_key"`
	} `yaml:"server"`
	Routing struct {
		TTFT              int               `yaml:"ttft_timeout_sec"`
		DefaultStrategy   string            `yaml:"default_strategy"`
		ModelStrategies   map[string]string `yaml:"model_strategies"`
		PriceWeight       float64           `yaml:"price_weight"`
		Probing           probeConfig       `yaml:"probing"`
		StreamIdleTimeout int               `yaml:"stream_idle_timeout_sec"`
		Retries           int               `yaml:"max_retries"`
		StickyTTL         int               `yaml:"sticky_ttl_min"`
		MinTPS            float64           `yaml:"min_tps_threshold"`
		Circuit           struct {
			Threshold int `yaml:"failure_threshold"`
			Cooldown  int `yaml:"base_cooldown_sec"`
		} `yaml:"circuit_breaker"`
	} `yaml:"routing"`
	Providers []Provider `yaml:"providers"`
}

type Provider struct {
	PriceMultiplier        *float64                 `yaml:"price_multiplier,omitempty"`
	RechargeRate           float64                  `yaml:"recharge_rate"`
	ModelMultipliers       map[string]float64       `yaml:"model_multipliers"`
	OutputMultipliers      map[string]float64       `yaml:"output_multipliers"`
	ActiveHealthProbe      *bool                    `yaml:"active_health_probe"`
	ActiveFingerprintProbe *bool                    `yaml:"active_fingerprint_probe"`
	Name                   string                   `yaml:"name"`
	Protocol               string                   `yaml:"protocol"`
	FingerprintAPI         string                   `yaml:"fingerprint_api"`
	BaseURL                string                   `yaml:"base_url"`
	APIKey                 string                   `yaml:"api_key"`
	Priority               int                      `yaml:"priority"`
	TTFT                   *int                     `yaml:"ttft_timeout_sec"`
	StreamIdleTimeout      *int                     `yaml:"stream_idle_timeout_sec"`
	Models                 map[string]string        `yaml:"models"`
	ModelOverrides         map[string]ModelOverride `yaml:"model_overrides"`
}
type ModelOverride struct {
	TTFT              *int `yaml:"ttft_timeout_sec"`
	StreamIdleTimeout *int `yaml:"stream_idle_timeout_sec"`
}
type stats struct {
	Fingerprint   fingerprint.Result
	Observation   observation.Tracker
	Checking      bool
	NextCheck     time.Time
	mu            sync.Mutex
	State         string    `json:"state"`
	Disabled      bool      `json:"disabled"`
	Failures      int       `json:"-"`
	Opens         int       `json:"-"`
	Until         time.Time `json:"-"`
	TTFT          float64   `json:"ttft"`
	TPS           float64   `json:"tps"`
	Recent        []bool    `json:"-"`
	Sticky        int       `json:"sticky"`
	ProbeInFlight bool      `json:"-"`
}
type entry struct {
	fingerprint.Result
	DefaultStrategy  string   `json:"default_strategy"`
	ModelStrategy    string   `json:"model_strategy"`
	Price            *float64 `json:"effective_cost_cny"`
	HealthProbe      bool     `json:"active_health_probe"`
	FingerprintProbe bool     `json:"active_fingerprint_probe"`
	Today            float64  `json:"today_cost_cny"`
	Model            string   `json:"model"`
	Channel          string   `json:"channel"`
	State            string   `json:"state"`
	Disabled         bool     `json:"disabled"`
	Cooldown         int      `json:"cooldown"`
	TTFT             float64  `json:"ttft"`
	TPS              float64  `json:"tps"`
	Success          float64  `json:"success"`
	Sticky           int      `json:"sticky"`
}
type record struct {
	Cost     *float64  `json:"estimated_cost_cny"`
	Strategy string    `json:"strategy"`
	Time     time.Time `json:"time"`
	Model    string    `json:"model"`
	Channel  string    `json:"channel"`
	Retries  int       `json:"retries"`
	Trace    []string  `json:"trace"`
	TTFT     float64   `json:"ttft"`
	TPS      float64   `json:"tps"`
	Duration float64   `json:"duration"`
	Status   int       `json:"status"`
	Error    string    `json:"error,omitempty"`
}
type gateway struct {
	pricingState
	modes       strategyState
	costDate    string
	dailyCost   float64
	engine      *fingerprint.Engine
	events      admin.Broker
	pins        map[string]string
	lastTraffic time.Time
	cfg         Config
	client      *http.Client
	mu          sync.Mutex
	states      map[string]*stats
	sticky      map[string]stickyItem
	logs        []record
	index       int
	ui          []byte
}

func (g *gateway) state(model, channel string) *stats {
	key := model + "\x00" + channel
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.states[key] == nil {
		g.states[key] = &stats{State: "closed", Fingerprint: fingerprint.Result{Status: "Unknown"}}
	}
	return g.states[key]
}

type stickyItem struct {
	channel  string
	strategy string
	expires  time.Time
	touched  time.Time
}

func main() {
	configDefault := "config.yaml"
	if executable, err := os.Executable(); err == nil {
		configDefault = filepath.Join(filepath.Dir(executable), "config.yaml")
	}
	if len(os.Args) > 1 && os.Args[1] == "provider" {
		if len(os.Args) < 3 || os.Args[2] != "add" {
			log.Fatal("usage: llm-router provider add [options]")
		}
		if err := addProvider(os.Args[3:], configDefault); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return
			}
			log.Fatal(err)
		}
		fmt.Println("Provider added. Restart the router to load the configuration.")
		return
	}
	configPath := flag.String("config", configDefault, "configuration file")
	flag.Parse()
	b, err := os.ReadFile(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	var cfg Config
	cfg.Fingerprint = fingerprint.Defaults()
	cfg.Routing.Retries = 2
	if err = yaml.Unmarshal(b, &cfg); err != nil {
		log.Fatal(err)
	}
	cfg.defaults()
	for i := range cfg.Providers {
		cfg.Providers[i].APIKey = os.ExpandEnv(cfg.Providers[i].APIKey)
	}
	cfg.Server.APIKey = os.ExpandEnv(cfg.Server.APIKey)
	if err = cfg.validate(); err != nil {
		log.Fatal(err)
	}
	ui, err := routerui.Files.ReadFile("index.html")
	if err != nil {
		log.Fatal(err)
	}
	g := &gateway{cfg: cfg, client: &http.Client{Transport: &http.Transport{Proxy: http.ProxyFromEnvironment, MaxIdleConns: 64, IdleConnTimeout: 90 * time.Second}}, states: map[string]*stats{}, sticky: map[string]stickyItem{}, logs: make([]record, 100), ui: ui}
	if err := g.initPricing(*configPath); err != nil {
		log.Fatal(err)
	}
	if cfg.Fingerprint.Enabled {
		if !filepath.IsAbs(cfg.Fingerprint.BaselineFile) {
			cfg.Fingerprint.BaselineFile = filepath.Join(filepath.Dir(*configPath), cfg.Fingerprint.BaselineFile)
		}
		g.engine, err = fingerprint.Open(cfg.Fingerprint)
		if err != nil {
			log.Fatal(err)
		}
		go g.fingerprintLoop()
	}
	go g.probeLoop()
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/models", g.models)
	mux.HandleFunc("/v1/chat/completions", g.proxy)
	mux.HandleFunc("/v1/responses", g.proxy)
	mux.HandleFunc("/v1/messages", g.proxy)
	mux.HandleFunc("/api/status", g.status)
	mux.HandleFunc("POST /api/strategy", g.setStrategy)
	mux.HandleFunc("POST /api/pricing/import", g.importPricing)
	mux.HandleFunc("/api/logs", g.getLogs)
	mux.HandleFunc("/api/events", func(w http.ResponseWriter, r *http.Request) {
		if g.authorized(w, r) {
			g.events.ServeHTTP(w, r)
		}
	})
	mux.HandleFunc("/api/channel/action", g.action)
	mux.HandleFunc("/ui", g.serveUI)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) })
	log.Printf("LLM router listening on %s", cfg.Server.Listen)
	log.Fatal(http.ListenAndServe(cfg.Server.Listen, mux))
}
func (c *Config) defaults() {
	if c.Routing.DefaultStrategy == "" {
		c.Routing.DefaultStrategy = "adaptive"
	}
	if c.Server.Listen == "" {
		c.Server.Listen = "127.0.0.1:8080"
	}
	if c.Routing.TTFT <= 0 {
		c.Routing.TTFT = 30
	}
	if c.Routing.StreamIdleTimeout <= 0 {
		c.Routing.StreamIdleTimeout = 60
	}
	if c.Routing.Retries < 0 {
		c.Routing.Retries = 0
	}
	if c.Routing.StickyTTL <= 0 {
		c.Routing.StickyTTL = 30
	}
	if c.Routing.MinTPS <= 0 {
		c.Routing.MinTPS = 10
	}
	if c.Routing.Circuit.Threshold <= 0 {
		c.Routing.Circuit.Threshold = 2
	}
	if c.Routing.Circuit.Cooldown <= 0 {
		c.Routing.Circuit.Cooldown = 60
	}
}
func (c Config) validate() error {
	if err := c.validateStrategies(); err != nil {
		return err
	}
	if c.Fingerprint.Enabled {
		if err := c.Fingerprint.Validate(); err != nil {
			return err
		}
	}
	if len(c.Providers) == 0 {
		return errors.New("at least one provider is required")
	}
	seen := map[string]bool{}
	for _, p := range c.Providers {
		if p.Name == "" || p.BaseURL == "" || len(p.Models) == 0 {
			return fmt.Errorf("provider requires name, base_url, and models")
		}
		if seen[p.Name] {
			return fmt.Errorf("duplicate provider %q", p.Name)
		}
		seen[p.Name] = true
		if p.Protocol != "openai" && p.Protocol != "anthropic" {
			return fmt.Errorf("provider %s has unsupported protocol", p.Name)
		}
		if p.TTFT != nil && *p.TTFT <= 0 {
			return fmt.Errorf("provider %s ttft_timeout_sec must be positive", p.Name)
		}
		if p.StreamIdleTimeout != nil && *p.StreamIdleTimeout <= 0 {
			return fmt.Errorf("provider %s stream_idle_timeout_sec must be positive", p.Name)
		}
		for model, override := range p.ModelOverrides {
			if _, ok := p.Models[model]; !ok {
				return fmt.Errorf("provider %s timeout override references unknown model %q", p.Name, model)
			}
			if override.TTFT != nil && *override.TTFT <= 0 {
				return fmt.Errorf("provider %s model %s ttft_timeout_sec must be positive", p.Name, model)
			}
			if override.StreamIdleTimeout != nil && *override.StreamIdleTimeout <= 0 {
				return fmt.Errorf("provider %s model %s stream_idle_timeout_sec must be positive", p.Name, model)
			}
		}
	}
	return nil
}

func (g *gateway) timeouts(p Provider, model string) (time.Duration, time.Duration) {
	ttft := g.cfg.Routing.TTFT
	idle := g.cfg.Routing.StreamIdleTimeout
	if p.TTFT != nil {
		ttft = *p.TTFT
	}
	if p.StreamIdleTimeout != nil {
		idle = *p.StreamIdleTimeout
	}
	if override, ok := p.ModelOverrides[model]; ok {
		if override.TTFT != nil {
			ttft = *override.TTFT
		}
		if override.StreamIdleTimeout != nil {
			idle = *override.StreamIdleTimeout
		}
	}
	return time.Duration(ttft) * time.Second, time.Duration(idle) * time.Second
}
func (g *gateway) models(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !g.authorized(w, r) {
		return
	}
	ids := map[string]bool{}
	for _, p := range g.cfg.Providers {
		for id := range p.Models {
			ids[id] = true
		}
	}
	data := make([]map[string]any, 0, len(ids))
	names := make([]string, 0, len(ids))
	for id := range ids {
		names = append(names, id)
	}
	sort.Strings(names)
	for _, id := range names {
		data = append(data, map[string]any{"id": id, "object": "model", "created": 0, "owned_by": "local-router"})
	}
	jsonResponse(w, 200, map[string]any{"object": "list", "data": data})
}
func (g *gateway) authorized(w http.ResponseWriter, r *http.Request) bool {
	if g.cfg.Server.APIKey != "" && r.Header.Get("Authorization") != "Bearer "+g.cfg.Server.APIKey {
		http.Error(w, "unauthorized", 401)
		return false
	}
	return true
}
func (g *gateway) proxy(w http.ResponseWriter, r *http.Request) {
	if !g.authorized(w, r) {
		return
	}
	if r.Method != "POST" {
		http.Error(w, "method not allowed", 405)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 32<<20))
	if err != nil {
		http.Error(w, "invalid request body", 400)
		return
	}
	var req struct {
		Model    string `json:"model"`
		Stream   bool   `json:"stream"`
		Messages []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
		System json.RawMessage `json:"system"`
	}
	if json.Unmarshal(body, &req) != nil || req.Model == "" {
		http.Error(w, "invalid JSON or missing model", 400)
		return
	}
	start := time.Now()
	session := sessionKey(r, body, req)
	g.mu.Lock()
	g.lastTraffic = start
	g.mu.Unlock()
	strategy := g.resolveStrategy(req.Model, r.Header.Get("X-Session-Id"), r.Header.Get("X-Router-Strategy"))
	if !router.Valid(strategy) {
		http.Error(w, "invalid X-Router-Strategy", 400)
		return
	}
	candidates := g.candidates(req.Model, session, r.URL.Path, strategy)
	trace := []string{}
	retried := 0
	var final *result
	previous, failure := "", ""
	for _, p := range candidates {
		if !g.reserve(req.Model, p.Name, strategy) {
			continue
		}
		if previous != "" {
			retried++
			g.events.Publish(map[string]any{"type": "retry", "model": req.Model, "channel": p.Name, "from": previous, "reason": failure, "session_id": r.Header.Get("X-Session-Id")})
		}
		out := g.call(context.WithValue(r.Context(), strategyKey{}, strategy), w, r, p, req.Model, body, req.Stream)
		out.strategy = strategy
		trace = append(trace, p.Name+"("+out.reason+")")
		g.finish(req.Model, p.Name, out.ok, out.status, out.ttft, out.tps)
		if r.Context().Err() == nil && out.ok {
			g.observe(req.Model, p, r.Header.Get("X-Session-Id"), out)
		}
		previous, failure = p.Name, out.reason
		if out.ok || out.committed {
			final = out
			if out.ok {
				g.bind(session, req.Model, p.Name, strategy)
				g.publishRoute(req.Model, p.Name, r.Header.Get("X-Session-Id"), out)
			}
			break
		}
		if r.Context().Err() != nil || retried >= g.cfg.Routing.Retries {
			break
		}
	}
	if final == nil {
		status := 502
		msg := "all upstreams failed"
		if len(candidates) == 0 {
			status = 503
			msg = "no healthy provider"
		}
		if len(trace) > 0 {
			msg = strings.Join(trace, " -> ")
		}
		g.addLog(record{Strategy: strategy, Time: time.Now(), Model: req.Model, Retries: retried, Trace: trace, Duration: time.Since(start).Seconds(), Status: status, Error: msg})
		http.Error(w, msg, status)
		return
	}
	logStatus := final.status
	if final.committed && !final.ok {
		logStatus = 598
	}
	g.addLog(record{Strategy: strategy, Cost: g.estimate(req.Model, g.provider(final.channel), final.sample), Time: time.Now(), Model: req.Model, Channel: final.channel, Retries: retried, Trace: trace, TTFT: final.ttft, TPS: final.tps, Duration: time.Since(start).Seconds(), Status: logStatus, Error: final.reason})
}

type result struct {
	strategy        string
	sample          observation.Sample
	ok              bool
	committed       bool
	status          int
	reason, channel string
	ttft, tps       float64
}

func (g *gateway) call(parent context.Context, w http.ResponseWriter, original *http.Request, p Provider, logical string, body []byte, stream bool) *result {
	started := time.Now()
	out := &result{channel: p.Name}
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
	if parent.Value(strategyKey{}) == "speed_first" {
		ttftTimeout = ttftTimeout * 3 / 5
	}
	ctx, cancel := context.WithCancel(parent)
	if !stream {
		cancel()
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
	var headerTimer *time.Timer
	var headerTimedOut chan struct{}
	if stream {
		headerTimedOut = make(chan struct{})
		headerWait := ttftTimeout - time.Since(started)
		if headerWait < 0 {
			headerWait = 0
		}
		headerTimer = time.AfterFunc(headerWait, func() { close(headerTimedOut); cancel() })
	}
	resp, err := g.client.Do(req)
	if headerTimer != nil && !headerTimer.Stop() {
		<-headerTimedOut
		if resp != nil {
			_ = resp.Body.Close()
		}
		out.reason = "TTFT timeout waiting for response headers"
		return out
	}
	if err != nil {
		out.reason = err.Error()
		return out
	}
	defer resp.Body.Close()
	out.status = resp.StatusCode
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		out.reason = fmt.Sprintf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
		return out
	}
	if !stream {
		b, e := io.ReadAll(resp.Body)
		if e != nil {
			out.reason = e.Error()
			return out
		}
		var v struct {
			Error json.RawMessage `json:"error"`
		}
		if json.Unmarshal(b, &v) != nil || (len(v.Error) > 0 && string(v.Error) != "null") {
			out.reason = "upstream error JSON"
			return out
		}
		out.sample.Add(b)
		copyResponseHeaders(w, resp.Header)
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(b)
		out.ok = true
		out.ttft = time.Since(started).Seconds()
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
	valid := false
	var firstErr error
	for !valid {
		select {
		case <-parent.Done():
			out.reason = "client cancelled"
			return out
		case <-timer.C:
			out.reason = "TTFT timeout"
			return out
		case lr := <-lines:
			buffered.WriteString(lr.line)
			if strings.HasPrefix(lr.line, "data:") {
				data := strings.TrimSpace(strings.TrimPrefix(lr.line, "data:"))
				out.sample.Add([]byte(data))
				if data != "[DONE]" {
					if upstreamSSEError(data) {
						out.reason = "upstream error event"
						return out
					}
					if validDelta(data, p.Protocol, isResponses) {
						valid = true
					}
				}
			}
			if lr.err != nil {
				if !valid {
					if lr.err == io.EOF {
						out.reason = "EOF before first content"
					} else {
						out.reason = lr.err.Error()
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
	out.committed = true
	flusher, _ := w.(http.Flusher)
	_, _ = w.Write(buffered.Bytes())
	if flusher != nil {
		flusher.Flush()
	}
	out.ok = true
	streamStart := time.Now()
	defer func() {
		out.tps = out.sample.OutputTokens / time.Since(streamStart).Seconds()
	}()
	finished := false
	if firstErr != nil {
		if firstErr != io.EOF {
			out.ok = false
			out.reason = firstErr.Error()
		}
		return out
	}
	idle := time.NewTimer(idleTimeout)
	defer idle.Stop()
	for {
		select {
		case <-parent.Done():
			if !finished {
				out.reason = "client disconnected"
			}
			return out
		case <-idle.C:
			out.ok = false
			out.reason = "stream idle timeout"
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
					if data == "[DONE]" || event["type"] == "response.completed" || event["type"] == "message_stop" {
						finished = true
					} else if choices, ok := event["choices"].([]any); ok && len(choices) == 1 {
						choice, _ := choices[0].(map[string]any)
						if reason, _ := choice["finish_reason"].(string); reason != "" {
							finished = true
						}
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
					out.reason = lr.err.Error()
				}
				return out
			}
		}
	}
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
			return block["type"] == "tool_use"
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
		return delta["partial_json"] != nil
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
	tools, _ := delta["tool_calls"].([]any)
	return len(tools) > 0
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
		event = "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"code\":\"stream_idle_timeout\",\"message\":\"upstream stream idle timeout\"}}}\n\n"
	case protocol == "anthropic":
		event = "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"upstream stream idle timeout\"}}\n\n"
	default:
		event = "data: {\"error\":{\"type\":\"server_error\",\"message\":\"upstream stream idle timeout\"}}\n\n"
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
func sessionKey(r *http.Request, b []byte, req struct {
	Model    string `json:"model"`
	Stream   bool   `json:"stream"`
	Messages []struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	} `json:"messages"`
	System json.RawMessage `json:"system"`
}) string {
	if v := r.Header.Get("X-Session-Id"); v != "" {
		return v
	}
	var material strings.Builder
	if r.URL.Path == "/v1/responses" {
		var responses struct {
			Instructions json.RawMessage `json:"instructions"`
			Input        json.RawMessage `json:"input"`
		}
		if json.Unmarshal(b, &responses) == nil {
			material.Write(responses.Instructions)
			material.Write(responses.Input)
		}
	} else {
		material.Write(req.System)
		userSeen := false
		for _, m := range req.Messages {
			if m.Role == "system" {
				material.Write(m.Content)
			}
			if m.Role == "user" && !userSeen {
				material.Write(m.Content)
				userSeen = true
			}
		}
	}
	s := material.String()
	if len(s) > 500 {
		s = s[:500]
	}
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}
func (g *gateway) bind(session, model, channel string, strategy string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	key := session + "\x00" + model
	if _, exists := g.sticky[key]; !exists && len(g.sticky) >= 4096 {
		var oldest string
		for k, v := range g.sticky {
			if oldest == "" || v.touched.Before(g.sticky[oldest].touched) {
				oldest = k
			}
		}
		delete(g.sticky, oldest)
	}
	now := time.Now()
	g.sticky[key] = stickyItem{channel: channel, strategy: strategy, expires: now.Add(time.Duration(g.cfg.Routing.StickyTTL) * time.Minute), touched: now}
}
func (g *gateway) finish(model, channel string, ok bool, status int, ttft, tps float64) {
	s := g.state(model, channel)
	s.mu.Lock()
	defer s.mu.Unlock()
	oldState := s.State
	defer func() {
		if oldState != s.State {
			g.events.Publish(map[string]any{"type": "circuit", "model": model, "channel": channel, "state": s.State})
		}
	}()
	s.ProbeInFlight = false
	s.Recent = append(s.Recent, ok)
	if len(s.Recent) > 20 {
		s.Recent = s.Recent[1:]
	}
	if ttft > 0 {
		if s.TTFT == 0 {
			s.TTFT = ttft
		} else {
			s.TTFT = .7*s.TTFT + .3*ttft
		}
	}
	if tps > 0 {
		if s.TPS == 0 {
			s.TPS = tps
		} else {
			s.TPS = .7*s.TPS + .3*tps
		}
	}
	if ok {
		s.Failures = 0
		s.State = "closed"
		s.Opens = 0
	} else {
		s.Failures++
		if oldState == "half-open" || s.Failures >= g.cfg.Routing.Circuit.Threshold || status == 401 || status == 403 || status == 429 {
			s.State = "open"
			s.Opens++
			cool := g.cfg.Routing.Circuit.Cooldown
			for n := 1; n < s.Opens && cool < 3600; n++ {
				cool *= 2
			}
			if cool > 3600 {
				cool = 3600
			}
			s.Until = time.Now().Add(time.Duration(cool) * time.Second)
		}
	}
}
func (g *gateway) status(w http.ResponseWriter, r *http.Request) {
	if !g.authorized(w, r) {
		return
	}
	summary := g.strategySummary()
	if r.URL.Query().Get("summary") == "1" {
		summary.Effective = g.resolveStrategy(r.URL.Query().Get("model"), r.URL.Query().Get("session_id"), "")
		jsonResponse(w, 200, summary)
		return
	}
	out := map[string][]entry{}
	for _, p := range g.cfg.Providers {
		for model := range p.Models {
			s := g.state(model, p.Name)
			s.mu.Lock()
			success := 0
			for _, v := range s.Recent {
				if v {
					success++
				}
			}
			state := s.State
			if s.Disabled {
				state = "disabled"
			}
			remain := int(time.Until(s.Until).Seconds())
			if remain < 0 {
				remain = 0
			}
			e := entry{Model: model, Channel: p.Name, State: state, Disabled: s.Disabled, Cooldown: remain, TTFT: s.TTFT, TPS: s.TPS, Success: float64(success) / float64(max(1, len(s.Recent))), Sticky: s.Sticky}
			e.Result = s.Fingerprint
			s.mu.Unlock()
			e.DefaultStrategy = summary.Default
			e.ModelStrategy = summary.Models[model]
			if e.ModelStrategy == "" {
				e.ModelStrategy = summary.Default
			}
			e.HealthProbe, e.FingerprintProbe = g.healthEnabled(p), g.fingerprintEnabled(p)
			e.Price, e.Today = g.quote(model, p), summary.Today
			out[model] = append(out[model], e)
		}
	}
	g.mu.Lock()
	now := time.Now()
	for k, v := range g.sticky {
		if !now.Before(v.expires) {
			delete(g.sticky, k)
			continue
		}
		for model, rows := range out {
			if strings.HasSuffix(k, "\x00"+model) {
				for i := range rows {
					if rows[i].Channel == v.channel {
						rows[i].Sticky++
					}
				}
				out[model] = rows
			}
		}
	}
	g.mu.Unlock()
	jsonResponse(w, 200, out)
}
func (g *gateway) getLogs(w http.ResponseWriter, r *http.Request) {
	if !g.authorized(w, r) {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	out := []record{}
	for i := 0; i < len(g.logs); i++ {
		idx := (g.index + i) % len(g.logs)
		if g.logs[idx].Time.IsZero() {
			continue
		}
		out = append(out, g.logs[idx])
	}
	jsonResponse(w, 200, out)
}
func (g *gateway) addLog(v record) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.rollCostDay(time.Now())
	if v.Cost != nil {
		g.dailyCost += *v.Cost
	}
	g.logs[g.index] = v
	g.index = (g.index + 1) % len(g.logs)
	g.events.Publish(map[string]any{"type": "update", "model": v.Model})
}
func (g *gateway) action(w http.ResponseWriter, r *http.Request) {
	if !g.authorized(w, r) {
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", 405)
		return
	}
	var a struct {
		Model   string `json:"model"`
		Channel string `json:"channel"`
		Action  string `json:"action"`
		Session string `json:"session_id"`
	}
	if json.NewDecoder(r.Body).Decode(&a) != nil {
		http.Error(w, "invalid JSON", 400)
		return
	}
	if a.Action == "unpin" {
		g.setPin(w, a.Model, a.Session, "")
		return
	}
	valid := false
	for _, p := range g.cfg.Providers {
		if p.Name == a.Channel {
			if _, ok := p.Models[a.Model]; ok {
				valid = true
			}
		}
	}
	if !valid {
		http.Error(w, "unknown model/channel", 404)
		return
	}
	switch a.Action {
	case "pin":
		g.setPin(w, a.Model, a.Session, a.Channel)
		return
	case "fingerprint", "calibrate":
		g.manualCheck(w, r, a.Model, g.provider(a.Channel), a.Action == "calibrate")
		return
	}
	s := g.state(a.Model, a.Channel)
	s.mu.Lock()
	switch a.Action {
	case "disable":
		s.Disabled = true
	case "enable":
		s.Disabled = false
	case "recover":
		s.Fingerprint = fingerprint.Result{Status: "Unknown"}
		s.Disabled = false
		s.State = "closed"
		s.Failures = 0
		s.Opens = 0
		s.ProbeInFlight = false
	case "probe":
		s.mu.Unlock()
		ctx, cancel := context.WithTimeout(r.Context(), time.Duration(g.cfg.Routing.TTFT)*time.Second)
		defer cancel()
		p := g.provider(a.Channel)
		payload, _ := json.Marshal(map[string]any{"model": p.Models[a.Model], "messages": []map[string]string{{"role": "user", "content": "hi"}}, "max_tokens": 5})
		probeReq := r.Clone(ctx)
		probeReq.URL.Path = "/v1/chat/completions"
		if p.Protocol == "anthropic" {
			probeReq.URL.Path = "/v1/messages"
		}
		probeReq.Header = make(http.Header)
		res := g.call(ctx, httptest.NewRecorder(), probeReq, p, a.Model, payload, false)
		g.finish(a.Model, a.Channel, res.ok, res.status, res.ttft, res.tps)
		jsonResponse(w, 200, map[string]any{"ok": res.ok, "ttft": res.ttft, "error": res.reason})
		return
	default:
		s.mu.Unlock()
		http.Error(w, "unknown action", 400)
		return
	}
	s.mu.Unlock()
	g.events.Publish(map[string]any{"type": "update", "model": a.Model, "channel": a.Channel})
	jsonResponse(w, 200, map[string]bool{"ok": true})
}
func (g *gateway) provider(name string) Provider {
	for _, p := range g.cfg.Providers {
		if p.Name == name {
			return p
		}
	}
	return Provider{}
}
func (g *gateway) serveUI(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(g.ui)
}
func (g *gateway) authorizedAdmin(w http.ResponseWriter, r *http.Request) bool {
	return g.authorized(w, r)
}

func (g *gateway) probeLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for now := range ticker.C {
		g.healthSweep(now)
	}
}
func jsonResponse(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
