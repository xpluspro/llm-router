package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strings"
	"time"
)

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
			sampleCount := len(s.Recent)
			successRate := float64(success) / float64(max(1, sampleCount))
			stickyCount, disabled := s.Sticky, s.Disabled
			s.mu.Unlock()
			ttft, tps := g.effectiveMetrics(model, p.Name, time.Now())
			e := entry{Model: model, Channel: p.Name, State: state, Disabled: disabled, Cooldown: remain, TTFT: ttft, TPS: tps, Success: successRate, SampleCount: sampleCount, Sticky: stickyCount}
			e.DefaultStrategy = summary.Default
			e.ModelStrategy = summary.Models[model]
			if e.ModelStrategy == "" {
				e.ModelStrategy = summary.Default
			}
			e.HealthProbe = g.healthEnabled(p)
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
	}
	s := g.state(a.Model, a.Channel)
	s.mu.Lock()
	switch a.Action {
	case "disable":
		s.Disabled = true
	case "enable":
		s.Disabled = false
	case "recover":
		s.Disabled = false
		s.State = "closed"
		s.Failures = 0
		s.Opens = 0
		s.RateLimitOpens = 0
		s.Epoch++
	case "probe":
		if s.Disabled || s.ProbeInFlight {
			s.mu.Unlock()
			http.Error(w, "probe already in flight or channel disabled", http.StatusConflict)
			return
		}
		if s.State == "open" {
			s.State = "half-open"
			s.Epoch++
		}
		s.ProbeInFlight = true
		epoch := s.Epoch
		s.mu.Unlock()
		p := g.provider(a.Channel)
		ttft, idle := g.timeouts(p, a.Model)
		ctx, cancel := context.WithTimeout(r.Context(), ttft+idle+2*time.Second)
		defer cancel()
		payload, _ := json.Marshal(map[string]any{"model": p.Models[a.Model], "messages": []map[string]string{{"role": "user", "content": "hi"}}, "max_tokens": 5, "stream": true})
		probeReq := r.Clone(ctx)
		probeReq.URL.Path = "/v1/chat/completions"
		if p.Protocol == "anthropic" {
			probeReq.URL.Path = "/v1/messages"
		}
		probeReq.Header = make(http.Header)
		res := g.call(ctx, &probeWriter{header: make(http.Header)}, probeReq, p, a.Model, payload, true)
		res.epoch = epoch
		if errors.Is(ctx.Err(), context.Canceled) {
			g.abandon(a.Model, a.Channel, epoch)
		} else {
			g.finishResult(a.Model, a.Channel, res)
		}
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
