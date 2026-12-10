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
}
type strategySummary struct {
	Default          string            `json:"default_strategy"`
	Models           map[string]string `json:"model_strategies"`
	Today            float64           `json:"today_cost_cny"`
	HealthProbe      bool              `json:"active_health_probe"`
	FingerprintProbe bool              `json:"active_fingerprint_probe"`
	Effective        string            `json:"effective_strategy,omitempty"`
}

func (c Config) validateStrategies() error {
	if !router.Valid(c.Routing.DefaultStrategy) || c.Routing.PriceWeight < 0 {
		return fmt.Errorf("invalid routing.default_strategy or routing.price_weight")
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
	return strategySummary{Default: g.globalMode(), Models: m, Today: g.dailyCost, HealthProbe: g.healthEnabled(Provider{}), FingerprintProbe: g.fingerprintEnabled(Provider{})}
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

func (g *gateway) candidates(model, session, path, strategy string) []Provider {
	key := session + "\x00" + model
	g.mu.Lock()
	pin := g.pins[key]
	binding := g.sticky[key]
	g.mu.Unlock()
	now := time.Now()
	sticky := ""
	pool := make([]router.Candidate, 0, len(g.cfg.Providers))
	trials := make(map[string]bool)
	providers := make(map[string]Provider, len(g.cfg.Providers))
	protocol := "openai"
	if path == "/v1/messages" {
		protocol = "anthropic"
	}
	for _, p := range g.cfg.Providers {
		if _, ok := p.Models[model]; !ok || p.Protocol != protocol || pin != "" && pin != p.Name {
			continue
		}
		s := g.state(model, p.Name)
		s.mu.Lock()
		if s.State == "open" && !now.Before(s.Until) {
			s.State = "half-open"
		}
		f := s.Fingerprint.Status
		if s.Disabled || s.State == "open" || s.State == "half-open" && s.ProbeInFlight || suspect(f) && g.cfg.Fingerprint.OnDegraded == "quarantine" {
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
		v := router.Candidate{Name: p.Name, Priority: p.Priority, Fingerprint: f, TTFT: s.TTFT, TPS: s.TPS, Success: success, LowTPS: s.TPS > 0 && s.TPS < g.cfg.Routing.MinTPS, Demoted: suspect(f) && g.cfg.Fingerprint.OnDegraded == "demote"}
		trials[p.Name] = s.State == "half-open" && !g.healthEnabled(p) && !v.Demoted
		if binding.channel == p.Name && binding.strategy == strategy && now.Before(binding.expires) && s.State == "closed" {
			sticky = p.Name
		}
		s.mu.Unlock()
		if strategy == "cost_first" || strategy == "adaptive" && g.cfg.Routing.PriceWeight > 0 {
			v.Price = g.quote(model, p)
		}
		pool = append(pool, v)
		providers[p.Name] = p
	}
	ranked := router.Rank(pool, strategy, sticky, g.cfg.Routing.PriceWeight)
	// A fallback's sticky binding must not starve a passive recovery trial.
	// Strict primary order and the quality policy's verified tier take precedence.
	if strategy != "strict_priority" {
		for i, v := range ranked {
			if trials[v.Name] && (strategy != "quality_first" || ranked[0].Fingerprint != "Verified" || v.Fingerprint == "Verified") {
				copy(ranked[1:i+1], ranked[:i])
				ranked[0] = v
				break
			}
		}
	}
	out := make([]Provider, len(ranked))
	for i, v := range ranked {
		out[i] = providers[v.Name]
	}
	return out
}
