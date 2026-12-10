package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"time"
)

// probeConfig controls background probes. A nil global value preserves the
// historical default (enabled); a provider pointer overrides the global value.
type probeConfig struct {
	ActiveHealthProbe      *bool `yaml:"active_health_probe"`
	ActiveFingerprintProbe *bool `yaml:"active_fingerprint_probe"`
}

func (g *gateway) healthEnabled(p Provider) bool {
	if p.ActiveHealthProbe != nil {
		return *p.ActiveHealthProbe
	}
	if g.cfg.Routing.Probing.ActiveHealthProbe != nil {
		return *g.cfg.Routing.Probing.ActiveHealthProbe
	}
	return true
}

func (g *gateway) fingerprintEnabled(p Provider) bool {
	if p.ActiveFingerprintProbe != nil {
		return *p.ActiveFingerprintProbe
	}
	if g.cfg.Routing.Probing.ActiveFingerprintProbe != nil {
		return *g.cfg.Routing.Probing.ActiveFingerprintProbe
	}
	return true
}

// healthSweep advances expired circuits to half-open and makes one real,
// provider-directed recovery attempt for each eligible model. Keeping the
// probe in the half-open state while call runs prevents concurrent user or
// sweep requests from creating multiple recovery attempts.
func (g *gateway) healthSweep(now time.Time) {
	for _, p := range g.cfg.Providers {
		for model := range p.Models {
			s := g.state(model, p.Name)
			s.mu.Lock()
			if s.Disabled || s.ProbeInFlight {
				s.mu.Unlock()
				continue
			}
			if s.State == "open" {
				if now.Before(s.Until) {
					s.mu.Unlock()
					continue
				}
				s.State = "half-open"
			}
			if s.State != "half-open" {
				s.mu.Unlock()
				continue
			}
			if !g.healthEnabled(p) {
				s.mu.Unlock()
				continue
			}
			s.ProbeInFlight = true
			s.mu.Unlock()

			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(g.cfg.Routing.TTFT+2)*time.Second)
			payload, _ := json.Marshal(map[string]any{
				"model":      p.Models[model],
				"messages":   []map[string]string{{"role": "user", "content": "hi"}},
				"max_tokens": 5,
			})
			path := "/v1/chat/completions"
			if p.Protocol == "anthropic" {
				path = "/v1/messages"
			}
			req := httptest.NewRequest(http.MethodPost, path, nil).WithContext(ctx)
			req.Header = make(http.Header)
			res := g.call(ctx, httptest.NewRecorder(), req, p, model, payload, false)
			g.finish(model, p.Name, res.ok, res.status, res.ttft, res.tps)
			cancel()
		}
	}
}
