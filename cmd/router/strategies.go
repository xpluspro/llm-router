package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"strings"
	"time"

	"llm-router/internal/router"
)

type strategyKey struct{}

// Protected by gateway.mu. Config loaded at startup remains immutable.
type strategyState struct {
	global           string
	models, sessions map[string]string
	probeRequests    map[string]uint64
}
type strategySummary struct {
	Default     string            `json:"default_strategy"`
	Models      map[string]string `json:"model_strategies"`
	Today       float64           `json:"today_cost_cny"`
	HealthProbe bool              `json:"active_health_probe"`
	Effective   string            `json:"effective_strategy,omitempty"`
}

func (c Config) validateStrategies() error {
	if !router.Valid(c.Routing.DefaultStrategy) {
		return fmt.Errorf("invalid routing.default_strategy")
	}
	for m, s := range c.Routing.ModelStrategies {
		if !router.Valid(s) || !c.hasModel(m) {
			return fmt.Errorf("invalid routing.model_strategies entry %q: %q", m, s)
		}
	}
	return nil
}
func (c Config) hasModel(m string) bool {
	for _, p := range c.Providers {
		if _, ok := p.Models[m]; ok {
			return true
		}
	}
	return false
}
func (g *gateway) globalMode() string {
	if g.modes.global != "" {
		return g.modes.global
	}
	return g.cfg.Routing.DefaultStrategy
}
func (g *gateway) resolveStrategy(model, session, header string) string {
	if header != "" {
		return header
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if v := g.modes.sessions[session]; v != "" {
		return v
	}
	if v := g.modes.models[model]; v != "" {
		return v
	}
	if v := g.cfg.Routing.ModelStrategies[model]; v != "" {
		return v
	}
	return g.globalMode()
}
func (g *gateway) rollCostDay(t time.Time) {
	day := t.Format("2006-01-02")
	if day != g.costDate {
		g.dailyCost = 0
		g.costDate = day
	}
}
func (g *gateway) strategySummary() strategySummary {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.rollCostDay(time.Now())
	m := make(map[string]string, len(g.cfg.Routing.ModelStrategies)+len(g.modes.models))
	maps.Copy(m, g.cfg.Routing.ModelStrategies)
	maps.Copy(m, g.modes.models)
	return strategySummary{Default: g.globalMode(), Models: m, Today: g.dailyCost, HealthProbe: g.healthEnabled(Provider{})}
}
func (g *gateway) setStrategy(w http.ResponseWriter, r *http.Request) {
	if !g.authorizedAdmin(w, r) {
		return
	}
	var q struct{ Scope, Target, Strategy string }
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192)).Decode(&q) != nil || !router.Valid(q.Strategy) {
		http.Error(w, "invalid strategy", 400)
		return
	}
	if !(q.Scope == "global" || q.Scope == "model" && g.cfg.hasModel(q.Target) || q.Scope == "session" && strings.TrimSpace(q.Target) != "") {
		http.Error(w, "invalid scope or target", 400)
		return
	}
	ev := map[string]any{"type": "strategy", "scope": q.Scope, "target": q.Target, "strategy": q.Strategy}
	g.mu.Lock()
	switch q.Scope {
	case "global":
		g.modes.global = q.Strategy
	case "model":
		if g.modes.models == nil {
			g.modes.models = map[string]string{}
		}
		g.modes.models[q.Target] = q.Strategy
		ev["model"] = q.Target
	case "session":
		if g.modes.sessions == nil {
			g.modes.sessions = map[string]string{}
		}
		g.modes.sessions[q.Target] = q.Strategy
		ev["session_id"] = q.Target
	}
	g.mu.Unlock()
	g.events.Publish(ev)
	jsonResponse(w, 200, ev)
}

func (g *gateway) candidates(model, session, path, strategy string, inputTokens ...int) []Provider {
	key := session + "\x00" + model
	inputLength := 0
	if len(inputTokens) > 0 {
		inputLength = inputTokens[0]
	}
	now := time.Now()
	g.mu.Lock()
	pin := g.pins[key]
	binding := g.sticky[key]
	if session != "" && binding.channel != "" {
		if now.Before(binding.expires) {
			binding.expires = now.Add(g.stickyTTL())
			binding.touched = now
			g.sticky[key] = binding
		} else {
			delete(g.sticky, key)
			binding = stickyItem{}
		}
	}
	g.mu.Unlock()
	sticky := ""
	pool := make([]router.Candidate, 0, len(g.cfg.Providers))
	trials := make(map[string]bool)
	providers := make(map[string]Provider, len(g.cfg.Providers))
	protocol := "openai"
	if path == "/v1/messages" {
		protocol = "anthropic"
	}
	var fallback Provider
	fallbackUntil := time.Time{}
	for _, p := range g.cfg.Providers {
		if _, ok := p.Models[model]; !ok || p.Protocol != protocol || pin != "" && pin != p.Name {
			continue
		}
		s := g.state(model, p.Name)
		s.mu.Lock()
		if s.Disabled {
			s.mu.Unlock()
			continue
		}
		if s.State == "open" {
			if !now.Before(s.Until) {
				s.State = "half-open"
			} else {
				if !s.ProbeInFlight && (fallbackUntil.IsZero() || s.Until.Before(fallbackUntil)) {
					fallback, fallbackUntil = p, s.Until
				}
				s.mu.Unlock()
				continue
			}
		}
		if s.State == "half-open" && s.ProbeInFlight {
			s.mu.Unlock()
			continue
		}
		success := 1.
		if len(s.Recent) > 0 {
			n := 0
			for _, ok := range s.Recent {
				if ok {
					n++
				}
			}
			success = float64(n) / float64(len(s.Recent))
		}
		state := s.State
		s.mu.Unlock()
		ttft, tps := g.effectiveMetrics(model, p.Name, now)
		v := router.Candidate{Name: p.Name, Priority: p.Priority, TTFT: ttft, TPS: tps, Success: success}
		trials[p.Name] = state == "half-open" && !g.healthEnabled(p)
		if binding.channel == p.Name && now.Before(binding.expires) && state == "closed" {
			sticky = p.Name
		}
		if strategy == "cost_first" || strategy == "adaptive" {
			v.Price = g.quote(model, p)
		}
		pool = append(pool, v)
		providers[p.Name] = p
	}
	incumbent := ""
	incumbentKey := protocol + "\x00" + model + "\x00" + strategy
	if pin == "" {
		g.mu.Lock()
		incumbent = g.incumbents[incumbentKey]
		g.mu.Unlock()
	}
	ranked := router.Rank(pool, strategy, sticky, incumbent, g.hysteresisRatio())
	longSticky := inputLength > g.cacheStickyProtectTokens() && sticky != ""
	if longSticky {
		for i, candidate := range ranked {
			if candidate.Name == sticky {
				copy(ranked[1:i+1], ranked[:i])
				ranked[0] = candidate
				break
			}
		}
	}
	if len(ranked) == 0 && !fallbackUntil.IsZero() {
		return []Provider{fallback}
	}
	// A passive recovery probe must not be delayed by normal ranking.
	if !longSticky && strategy != "strict_priority" {
		for i, v := range ranked {
			if trials[v.Name] {
				copy(ranked[1:i+1], ranked[:i])
				ranked[0] = v
				break
			}
		}
	}
	if pin == "" && len(ranked) > 0 && !trials[ranked[0].Name] && !longSticky {
		g.mu.Lock()
		if g.incumbents == nil {
			g.incumbents = make(map[string]string)
		}
		if len(g.incumbents) >= 1024 {
			for key := range g.incumbents {
				delete(g.incumbents, key)
				break
			}
		}
		g.incumbents[incumbentKey] = ranked[0].Name
		g.mu.Unlock()
	}
	if !longSticky && (strategy == "adaptive" || strategy == "speed_first") && inputLength < 4000 && len(ranked) > 1 {
		interval := g.probeIntervalRequests()
		probeKey := protocol + "\x00" + model + "\x00" + strategy
		g.mu.Lock()
		if g.modes.probeRequests == nil {
			g.modes.probeRequests = make(map[string]uint64)
		}
		g.modes.probeRequests[probeKey]++
		due := g.modes.probeRequests[probeKey]%uint64(interval) == 0
		g.mu.Unlock()
		if due {
			oldest := -1
			var oldestAt time.Time
			for i := 1; i < len(ranked); i++ {
				s := g.state(model, ranked[i].Name)
				s.mu.Lock()
				last := s.LastMetricSample
				healthy := s.State == "closed" && !s.Disabled
				s.mu.Unlock()
				if healthy && (last.IsZero() || now.Sub(last) >= 15*time.Minute) && (oldest < 0 || last.Before(oldestAt)) {
					oldest, oldestAt = i, last
				}
			}
			if oldest > 0 {
				probe := ranked[oldest]
				copy(ranked[1:oldest+1], ranked[:oldest])
				ranked[0] = probe
			}
		}
	}
	out := make([]Provider, len(ranked))
	for i, v := range ranked {
		out[i] = providers[v.Name]
	}
	return out
}

func (g *gateway) stickyTTL() time.Duration {
	if g.cfg.Routing.StickySessionTTL > 0 {
		return g.cfg.Routing.StickySessionTTL
	}
	return 15 * time.Minute
}

func (g *gateway) hysteresisRatio() float64 {
	if g.cfg.Routing.HysteresisRatio > 0 {
		return g.cfg.Routing.HysteresisRatio
	}
	return .10
}

func (g *gateway) cacheStickyProtectTokens() int {
	if g.cfg.Routing.CacheStickyProtectTokens > 0 {
		return g.cfg.Routing.CacheStickyProtectTokens
	}
	return 8000
}

func (g *gateway) probeIntervalRequests() int {
	if g.cfg.Routing.ProbeIntervalRequests > 0 {
		return g.cfg.Routing.ProbeIntervalRequests
	}
	return 20
}
