package observation

import (
	"math"
	"sync"
)

const (
	maxHistory  = 64
	maxSessions = 128
)

type observation struct {
	ratio float64
	ttft  float64
	tps   float64
}

type sessionObservation struct {
	dropRatio float64
	seen      uint64
}

// Tracker keeps a bounded rolling baseline for one model/channel pair. Its
// zero value is ready for use and may be shared by concurrent request paths.
type Tracker struct {
	mu       sync.Mutex
	history  []observation
	sessions map[string]sessionObservation
	sequence uint64
}

// Observe records one response and returns a stable reason when it detects an
// actionable anomaly. An empty expectedModel or session disables the
// corresponding check; in particular, cache observations are intentionally
// session-scoped to avoid false positives across independent requests.
func (t *Tracker) Observe(sample Sample, expectedModel, session string, ttft, tps, dropRatio float64) string {
	if t == nil {
		return ""
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	// Prefer an explicitly supplied ratio, but derive it for manually-created
	// Samples as well. ReasoningRatio is normally populated by Sample.Add.
	ratio := sample.ReasoningRatio
	if ratio <= 0 && sample.ReasoningTokens+sample.OutputTokens > 0 {
		ratio = sample.ReasoningTokens / (sample.ReasoningTokens + sample.OutputTokens)
	}
	if ratio < 0 {
		ratio = 0
	}
	if ratio > 1 {
		ratio = 1
	}

	prior := t.history
	baselineRatio, ratioCount := averageRatio(prior)
	baselineTTFT, ttftCount := averageTTFT(prior)
	baselineTPS, tpsCount := averageTPS(prior)

	// Model identity is a hard signal and is checked before statistical
	// signals. A provider can return a valid response for a different model.
	if expectedModel != "" && sample.Model != "" && sample.Model != expectedModel {
		t.record(observation{ratio: ratio, ttft: ttft, tps: tps})
		return "model_mismatch"
	}

	if session != "" {
		if t.sessions == nil {
			t.sessions = make(map[string]sessionObservation)
		}
		t.sessions[session] = sessionObservation{dropRatio: dropRatio, seen: t.sequence}
		t.evictSessions()
		if finite(dropRatio) && dropRatio >= 0.25 {
			t.record(observation{ratio: ratio, ttft: ttft, tps: tps})
			return "cache_drop"
		}
	}
	// Requiring a few prior samples prevents a single unusual request from
	// defining its own anomaly. The absolute floor handles low-ratio models,
	// while the relative term catches regressions at higher ratios.
	if ratioCount >= 3 && ((ratio >= 0.10 && ratio > baselineRatio+0.12 && ratio > baselineRatio*1.5) ||
		(baselineRatio >= 0.20 && ratio < baselineRatio-0.12 && ratio < baselineRatio*0.65)) {
		t.record(observation{ratio: ratio, ttft: ttft, tps: tps})
		return "reasoning_ratio_trend"
	}
	if finite(ttft) && ttft > 0 && ttftCount >= 3 && ttft > baselineTTFT*2 && ttft-baselineTTFT >= 1 {
		t.record(observation{ratio: ratio, ttft: ttft, tps: tps})
		return "latency_anomaly"
	}
	if finite(tps) && tps > 0 && tpsCount >= 3 && baselineTPS > 0 && tps < baselineTPS*0.5 && baselineTPS-tps >= 1 {
		t.record(observation{ratio: ratio, ttft: ttft, tps: tps})
		return "speed_anomaly"
	}

	t.record(observation{ratio: ratio, ttft: ttft, tps: tps})
	return ""
}

func (t *Tracker) record(v observation) {
	if len(t.history) == maxHistory {
		copy(t.history, t.history[1:])
		t.history[len(t.history)-1] = v
	} else {
		t.history = append(t.history, v)
	}
	t.sequence++
}

func (t *Tracker) evictSessions() {
	if len(t.sessions) <= maxSessions {
		return
	}
	oldest := ""
	var oldestSeen uint64
	for key, state := range t.sessions {
		if oldest == "" || state.seen < oldestSeen {
			oldest, oldestSeen = key, state.seen
		}
	}
	delete(t.sessions, oldest)
}

func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }

func averageRatio(values []observation) (float64, int) {
	var sum float64
	var n int
	for _, v := range values {
		if v.ratio > 0 && finite(v.ratio) {
			sum += v.ratio
			n++
		}
	}
	if n == 0 {
		return 0, 0
	}
	return sum / float64(n), n
}

func averageTTFT(values []observation) (float64, int) {
	var sum float64
	var n int
	for _, v := range values {
		if v.ttft > 0 && finite(v.ttft) {
			sum += v.ttft
			n++
		}
	}
	if n == 0 {
		return 0, 0
	}
	return sum / float64(n), n
}

func averageTPS(values []observation) (float64, int) {
	var sum float64
	var n int
	for _, v := range values {
		if v.tps > 0 && finite(v.tps) {
			sum += v.tps
			n++
		}
	}
	if n == 0 {
		return 0, 0
	}
	return sum / float64(n), n
}
