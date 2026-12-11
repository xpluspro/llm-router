package main

import (
	"llm-router/internal/admin"
	"net/http"
	"sync"
	"time"
)

type stats struct {
	mu               sync.Mutex
	State            string    `json:"state"`
	Disabled         bool      `json:"disabled"`
	Failures         int       `json:"-"`
	Opens            int       `json:"-"`
	RateLimitOpens   int       `json:"-"`
	Until            time.Time `json:"-"`
	TTFT             float64   `json:"ttft"`
	TPS              float64   `json:"tps"`
	TTFTSampledAt    time.Time `json:"-"`
	TPSSampledAt     time.Time `json:"-"`
	LastMetricSample time.Time `json:"-"`
	Recent           []bool    `json:"-"`
	Sticky           int       `json:"sticky"`
	ProbeInFlight    bool      `json:"-"`
	Epoch            uint64    `json:"-"`
}
type entry struct {
	DefaultStrategy string   `json:"default_strategy"`
	ModelStrategy   string   `json:"model_strategy"`
	Price           *float64 `json:"effective_cost_cny"`
	HealthProbe     bool     `json:"active_health_probe"`
	Today           float64  `json:"today_cost_cny"`
	Model           string   `json:"model"`
	Channel         string   `json:"channel"`
	State           string   `json:"state"`
	Disabled        bool     `json:"disabled"`
	Cooldown        int      `json:"cooldown"`
	TTFT            float64  `json:"ttft"`
	TPS             float64  `json:"tps"`
	Success         float64  `json:"success"`
	SampleCount     int      `json:"sample_count"`
	Sticky          int      `json:"sticky"`
}
type record struct {
	Reasoning bool      `json:"reasoning"`
	Completed bool      `json:"completed"`
	Cost      *float64  `json:"estimated_cost_cny"`
	Strategy  string    `json:"strategy"`
	Time      time.Time `json:"time"`
	Model     string    `json:"model"`
	Channel   string    `json:"channel"`
	Retries   int       `json:"retries"`
	Trace     []string  `json:"trace"`
	TTFT      float64   `json:"ttft"`
	TPS       float64   `json:"tps"`
	Duration  float64   `json:"duration"`
	Status    int       `json:"status"`
	Error     string    `json:"error,omitempty"`
}
type gateway struct {
	pricingState
	modes       strategyState
	costDate    string
	dailyCost   float64
	events      admin.Broker
	pins        map[string]string
	incumbents  map[string]string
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
		g.states[key] = &stats{State: "closed", TTFT: g.cfg.Routing.PriorTTFT, TPS: g.cfg.Routing.PriorTPS, Epoch: 1}
	}
	return g.states[key]
}

type stickyItem struct {
	channel  string
	strategy string
	expires  time.Time
	touched  time.Time
}

func (g *gateway) finish(model, channel string, ok bool, status int, ttft, tps float64) {
	now := time.Now()
	sample := metricSample{ttft: ttft, tps: tps, ttftAt: now, tpsAt: now, ttftValid: ttft > 0, tpsValid: tps > 0}
	g.finishObserved(model, channel, ok, status, ttft, tps, false, 0, false, false, false, 0, sample)
}

func (g *gateway) finishResult(model, channel string, out *result) {
	sample := g.sampleMetrics(out.inputTokens, out.outputTokens, out.requestStart, out.firstTokenAt, out.lastTokenAt)
	g.finishObserved(model, channel, out.ok, out.status, sample.ttft, sample.tps, out.hardOpen, out.epoch, out.neutral, out.committed, out.completed, out.retryAfter, sample)
}

func (g *gateway) finishObserved(model, channel string, ok bool, status int, ttft, tps float64, hardOpen bool, epoch uint64, neutral, committed, completed bool, retryAfter time.Duration, sample metricSample) {
	s := g.state(model, channel)
	s.mu.Lock()
	if epoch != 0 && s.Epoch != epoch {
		s.mu.Unlock()
		return
	}
	oldState := s.State
	if neutral {
		s.ProbeInFlight = false
		s.mu.Unlock()
		return
	}
	s.ProbeInFlight = false
	s.Recent = append(s.Recent, ok)
	if len(s.Recent) > 20 {
		s.Recent = s.Recent[1:]
	}
	if ok && sample.ttftValid && ttft > 0 {
		at := sample.ttftAt
		if at.IsZero() {
			at = time.Now()
		}
		if s.TTFTSampledAt.IsZero() || !at.Before(s.TTFTSampledAt) {
			previous := decayMetric(s.TTFT, g.cfg.Routing.PriorTTFT, s.TTFTSampledAt, at, g.cfg.Routing.MetricIdleDecayAfter)
			s.TTFT = ema(previous, ttft)
			s.TTFTSampledAt = at
		}
		if s.LastMetricSample.IsZero() || at.After(s.LastMetricSample) {
			s.LastMetricSample = at
		}
	}
	if ok && sample.tpsValid && tps > 0 {
		at := sample.tpsAt
		if at.IsZero() {
			at = time.Now()
		}
		if s.TPSSampledAt.IsZero() || !at.Before(s.TPSSampledAt) {
			previous := decayMetric(s.TPS, g.cfg.Routing.PriorTPS, s.TPSSampledAt, at, g.cfg.Routing.MetricIdleDecayAfter)
			s.TPS = ema(previous, tps)
			s.TPSSampledAt = at
		}
		if s.LastMetricSample.IsZero() || at.After(s.LastMetricSample) {
			s.LastMetricSample = at
		}
	}
	lowTPS := ok && committed && completed && sample.tpsValid && tps <= g.cfg.Routing.MinTPS
	if ok {
		s.Failures = 0
		s.State = "closed"
		s.Opens = 0
		s.RateLimitOpens = 0
	} else {
		s.Failures++
		if status == http.StatusTooManyRequests {
			s.RateLimitOpens++
		} else {
			s.RateLimitOpens = 0
		}
	}
	if hardOpen || lowTPS || !ok {
		s.State = "open"
		s.Epoch++
		s.Opens++
		cooldown := 60 * time.Second
		if lowTPS {
			cooldown = 120 * time.Second
		} else if status == http.StatusTooManyRequests {
			if retryAfter > 0 {
				cooldown = retryAfter
			} else {
				shift := s.RateLimitOpens - 1
				if shift > 2 {
					shift = 2
				}
				cooldown = time.Duration(30<<shift) * time.Second
			}
		}
		s.Until = time.Now().Add(cooldown)
	} else {
		s.State = "closed"
	}
	newState := s.State
	s.mu.Unlock()
	if oldState != newState {
		g.events.Publish(map[string]any{"type": "circuit", "model": model, "channel": channel, "state": newState})
	}
}

func ema(previous, sample float64) float64 {
	if previous <= 0 {
		return sample
	}
	return .25*sample + .75*previous
}
