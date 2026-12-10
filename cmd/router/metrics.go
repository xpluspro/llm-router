package main

import "time"

type metricSample struct {
	ttft      float64
	tps       float64
	ttftAt    time.Time
	tpsAt     time.Time
	ttftValid bool
	tpsValid  bool
}

// sampleMetrics applies the shared input-size and minimum-sample rules used by
// routing and state updates. Output tokens include text, reasoning, and tools.
func (g *gateway) sampleMetrics(inputTokens, outputTokens int, requestStart, firstTokenAt, lastTokenAt time.Time) metricSample {
	var sample metricSample
	if !firstTokenAt.IsZero() && !requestStart.IsZero() && inputTokens < g.cfg.Routing.TTFTMaxInputTokens {
		if ttft := firstTokenAt.Sub(requestStart).Seconds(); ttft > 0 {
			sample.ttft, sample.ttftAt, sample.ttftValid = ttft, firstTokenAt, true
		}
	}
	decode := lastTokenAt.Sub(firstTokenAt)
	if outputTokens >= g.cfg.Routing.TPSMinSampleTokens && !firstTokenAt.IsZero() && !lastTokenAt.IsZero() && decode >= g.cfg.Routing.TPSMinDecodeSeconds {
		sample.tps = float64(outputTokens) / decode.Seconds()
		sample.tpsAt = lastTokenAt
		sample.tpsValid = sample.tps > 0
	}
	return sample
}

// effectiveMetrics returns independent, decay-adjusted metrics for routing.
func (g *gateway) effectiveMetrics(model, channel string, now time.Time) (float64, float64) {
	s := g.state(model, channel)
	s.mu.Lock()
	defer s.mu.Unlock()
	return decayMetric(s.TTFT, g.cfg.Routing.PriorTTFT, s.TTFTSampledAt, now, g.cfg.Routing.MetricIdleDecayAfter),
		decayMetric(s.TPS, g.cfg.Routing.PriorTPS, s.TPSSampledAt, now, g.cfg.Routing.MetricIdleDecayAfter)
}

func decayMetric(value, prior float64, sampledAt, now time.Time, decayAfter time.Duration) float64 {
	if value <= 0 {
		value = prior
	}
	if sampledAt.IsZero() {
		return value
	}
	if decayAfter <= 0 {
		decayAfter = 30 * time.Minute
	}
	idle := now.Sub(sampledAt)
	if idle <= decayAfter {
		return value
	}
	window := time.Hour
	if decayAfter < time.Hour {
		window = time.Hour - decayAfter
	}
	progress := float64(idle-decayAfter) / float64(window)
	if progress >= 1 {
		return prior
	}
	if progress < 0 {
		progress = 0
	}
	return value + (prior-value)*progress
}

// reserveFallback claims a selector-designated all-cooldown fallback once.
// Claiming the fallback increments its epoch and invalidates stale attempts.
func (g *gateway) reserveFallback(model, channel string) (bool, uint64) {
	s := g.state(model, channel)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Disabled || s.State != "open" || s.ProbeInFlight {
		return false, 0
	}
	s.Epoch++
	s.State = "half-open"
	s.ProbeInFlight = true
	return true, s.Epoch
}
