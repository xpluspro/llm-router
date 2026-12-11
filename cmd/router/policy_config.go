package main

import (
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"time"
)

func defaultValue[T comparable](target *T, value T) {
	var zero T
	if *target == zero {
		*target = value
	}
}

func (c *Config) setPolicyDefaults() {
	r := &c.Routing
	defaultValue(&r.ConnectHeaderTimeout, 10*time.Second)
	defaultValue(&r.FirstTokenTimeoutStandard, 20*time.Second)
	defaultValue(&r.FirstTokenTimeoutReasoning, 60*time.Second)
	defaultValue(&r.HedgeDelay, 6*time.Second)
	defaultValue(&r.HedgeMaxInputTokens, 4000)
	defaultValue(&r.MinTPS, 15.)
	defaultValue(&r.TPSMinSampleTokens, 30)
	defaultValue(&r.TPSMinDecodeSeconds, time.Second)
	defaultValue(&r.TTFTMaxInputTokens, 8000)
	defaultValue(&r.HysteresisRatio, .1)
	defaultValue(&r.CacheStickyProtectTokens, 8000)
	defaultValue(&r.StickySessionTTL, 15*time.Minute)
	defaultValue(&r.ProbeIntervalRequests, 20)
	defaultValue(&r.MetricIdleDecayAfter, 30*time.Minute)
	defaultValue(&r.PriorTTFT, 3.)
	defaultValue(&r.PriorTPS, 40.)
}

func (c Config) validatePolicy() error {
	r := &c.Routing
	for _, v := range []struct {
		name            string
		value, min, max float64
	}{
		{"connect_header_timeout (s)", r.ConnectHeaderTimeout.Seconds(), 3, 30},
		{"first_token_timeout_standard (s)", r.FirstTokenTimeoutStandard.Seconds(), 10, 30},
		{"first_token_timeout_reasoning (s)", r.FirstTokenTimeoutReasoning.Seconds(), 30, 180},
		{"hedge_delay (s)", r.HedgeDelay.Seconds(), 3, 15},
		{"hedge_max_input_tokens", float64(r.HedgeMaxInputTokens), 1000, 8000},
		{"min_tps_threshold", r.MinTPS, 5, 50},
		{"tps_min_sample_tokens", float64(r.TPSMinSampleTokens), 10, 100},
		{"tps_min_decode_seconds", r.TPSMinDecodeSeconds.Seconds(), .5, 5},
		{"ttft_max_input_tokens", float64(r.TTFTMaxInputTokens), 2000, 32000},
		{"hysteresis_ratio", r.HysteresisRatio, .05, .3},
		{"cache_sticky_protect_tokens", float64(r.CacheStickyProtectTokens), 4000, 32000},
		{"sticky_session_ttl (min)", r.StickySessionTTL.Minutes(), 5, 60},
		{"probe_interval_requests", float64(r.ProbeIntervalRequests), 10, 100},
		{"metric_idle_decay_after (min)", r.MetricIdleDecayAfter.Minutes(), 10, 120},
	} {
		if !(v.value >= v.min && v.value <= v.max) {
			return fmt.Errorf("routing.%s must be between %g and %g", v.name, v.min, v.max)
		}
	}
	for _, v := range []float64{r.PriorTTFT, r.PriorTPS} {
		if !(v > 0) || math.IsInf(v, 0) {
			return fmt.Errorf("routing.prior_ttft and prior_tps must be finite and positive")
		}
	}
	return nil
}

type reasoningOptions struct {
	Effort    json.RawMessage `json:"reasoning_effort"`
	Thinking  json.RawMessage `json:"thinking"`
	Reasoning struct {
		Effort string `json:"effort"`
	} `json:"reasoning"`
}

func (c *Config) reasoningRequest(model string, fields reasoningOptions) bool {
	return slices.Contains(c.Routing.ReasoningModels, model) || len(fields.Effort) > 0 || len(fields.Thinking) > 0 || fields.Reasoning.Effort != ""
}

func (c *Config) firstTokenTimeout(model string, body []byte) time.Duration {
	var fields reasoningOptions
	_ = json.Unmarshal(body, &fields)
	if c.reasoningRequest(model, fields) {
		return c.Routing.FirstTokenTimeoutReasoning
	}
	return c.Routing.FirstTokenTimeoutStandard
}

// Include message history, tool schemas and instructions in the input estimate.
// This inexpensive byte heuristic deliberately avoids provider-specific tokenizers.
func estimateInputTokens(body []byte) int { return (len(body) + 3) / 4 }
