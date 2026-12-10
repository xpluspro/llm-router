package main

import (
	"net/http"
	"time"
)

func (g *gateway) reserve(model, channel string) bool {
	ok, _ := g.reserveEpoch(model, channel)
	return ok
}

func (g *gateway) reserveEpoch(model, channel string) (bool, uint64) {
	s := g.state(model, channel)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Disabled || s.State == "open" {
		return false, 0
	}
	if s.State == "half-open" {
		if s.ProbeInFlight {
			return false, 0
		}
		s.ProbeInFlight = true
	}
	return true, s.Epoch
}

func (g *gateway) abandon(model, channel string, epochs ...uint64) {
	s := g.state(model, channel)
	s.mu.Lock()
	if len(epochs) == 0 || s.Epoch == epochs[0] {
		s.ProbeInFlight = false
	}
	s.mu.Unlock()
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
	g.events.Publish(map[string]any{"type": "route", "model": model, "channel": channel, "session_id": session, "strategy": out.strategy, "effective_cost_cny": g.quote(model, g.provider(channel)), "ttft": out.ttft, "tps": out.tps})
}

func (g *gateway) bind(session, model, channel string, strategy string) {
	if session == "" || model == "" || channel == "" {
		return
	}
	now := time.Now()
	ttl := g.cfg.Routing.StickySessionTTL
	if ttl <= 0 {
		ttl = 15 * time.Minute
	}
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
	g.sticky[key] = stickyItem{channel: channel, strategy: strategy, expires: now.Add(ttl), touched: now}
}
