package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"
)

// probeConfig controls background probes. A nil global value preserves the
// historical default (enabled); a provider pointer overrides the global value.
type probeConfig struct {
	ActiveHealthProbe *bool `yaml:"active_health_probe"`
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
			epoch := s.Epoch
			s.mu.Unlock()

			ttft, idle := g.timeouts(p, model)
			ctx, cancel := context.WithTimeout(context.Background(), ttft+idle+2*time.Second)
			payload, _ := json.Marshal(map[string]any{
				"model":      p.Models[model],
				"messages":   []map[string]string{{"role": "user", "content": "hi"}},
				"max_tokens": 5,
				"stream":     true,
			})
			path := "/v1/chat/completions"
			if p.Protocol == "anthropic" {
				path = "/v1/messages"
			}
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://localhost"+path, nil)
			req.Header = make(http.Header)
			res := g.call(ctx, &probeWriter{header: make(http.Header)}, req, p, model, payload, true)
			res.epoch = epoch
			if errors.Is(ctx.Err(), context.Canceled) {
				g.abandon(model, p.Name, epoch)
			} else {
				g.finishResult(model, p.Name, res)
			}
			cancel()
		}
	}
}

// Recovery probes validate and measure responses without retaining their bodies.
type probeWriter struct{ header http.Header }

func (w *probeWriter) Header() http.Header          { return w.header }
func (*probeWriter) WriteHeader(int)                {}
func (*probeWriter) Write(body []byte) (int, error) { return len(body), nil }
func (*probeWriter) Flush()                         {}
