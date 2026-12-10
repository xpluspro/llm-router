package observation

import (
	"math"
	"testing"
)

func TestSampleAddFullJSONAndStreamData(t *testing.T) {
	var full Sample
	got := full.Add([]byte(`{"model":"expected","usage":{"prompt_tokens":12,"completion_tokens":20,"completion_tokens_details":{"reasoning_tokens":8,"cached_tokens":3}}}`))
	if got["model"] != "expected" || full.Model != "expected" {
		t.Fatalf("model=%q json=%v", full.Model, got)
	}
	if full.InputTokens != 12 || full.OutputTokens != 20 || full.ReasoningTokens != 8 || full.CacheReadTokens != 3 {
		t.Fatalf("usage=%+v", full)
	}
	if want := 8.0 / 20; math.Abs(full.ReasoningRatio-want) > 1e-9 {
		t.Fatalf("reasoning ratio=%v want %v", full.ReasoningRatio, want)
	}

	var stream Sample
	if got := stream.Add([]byte("event: delta\ndata: {\"model\":\"m\",\"choices\":[{\"delta\":{\"reasoning_content\":\"abcd\"}}]}\n")); got == nil {
		t.Fatal("stream event was not decoded")
	}
	if got := stream.Add([]byte("data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"ijkl\",\"content\":\"efgh\"}}]}\n\ndata: [DONE]\n\n")); got == nil || got["choices"] == nil {
		t.Fatalf("content event was not decoded: %v", got)
	}
	if stream.Model != "m" || stream.ReasoningTokens != 2 || stream.OutputTokens != 1 {
		t.Fatalf("stream sample=%+v", stream)
	}
	var responses Sample
	responses.Add([]byte("data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"abcd\"}\n"))
	if responses.ReasoningTokens != 1 || responses.OutputTokens != 0 {
		t.Fatalf("responses reasoning sample=%+v", responses)
	}
}

func TestTrackerDetectsSignalsAndScopesCacheDrops(t *testing.T) {
	var mismatch Tracker
	if reason := mismatch.Observe(Sample{Model: "actual"}, "expected", "", 0, 0, 0); reason != "model_mismatch" {
		t.Fatalf("mismatch reason=%q", reason)
	}

	var cache Tracker
	if reason := cache.Observe(Sample{}, "", "", 0, 0, .9); reason != "" {
		t.Fatalf("anonymous cache reason=%q", reason)
	}
	if reason := cache.Observe(Sample{}, "", "session-1", 0, 0, .3); reason != "cache_drop" {
		t.Fatalf("session cache reason=%q", reason)
	}

	var trend Tracker
	for range 3 {
		if reason := trend.Observe(Sample{ReasoningRatio: .1}, "", "", 0, 0, 0); reason != "" {
			t.Fatalf("baseline trend reason=%q", reason)
		}
	}
	if reason := trend.Observe(Sample{ReasoningRatio: .4}, "", "", 0, 0, 0); reason != "reasoning_ratio_trend" {
		t.Fatalf("trend reason=%q", reason)
	}
	var downgrade Tracker
	for range 3 {
		downgrade.Observe(Sample{ReasoningRatio: .5}, "", "", 0, 0, 0)
	}
	if reason := downgrade.Observe(Sample{ReasoningRatio: .1}, "", "", 0, 0, 0); reason != "reasoning_ratio_trend" {
		t.Fatalf("downgrade reason=%q", reason)
	}

	var latency Tracker
	for range 3 {
		latency.Observe(Sample{}, "", "", 1, 10, 0)
	}
	if reason := latency.Observe(Sample{}, "", "", 3, 10, 0); reason != "latency_anomaly" {
		t.Fatalf("latency reason=%q", reason)
	}

	var speed Tracker
	for range 3 {
		speed.Observe(Sample{}, "", "", 1, 10, 0)
	}
	if reason := speed.Observe(Sample{}, "", "", 1, 2, 0); reason != "speed_anomaly" {
		t.Fatalf("speed reason=%q", reason)
	}
}

func TestTrackerStateIsBounded(t *testing.T) {
	var tracker Tracker
	for range maxHistory + 20 {
		tracker.Observe(Sample{ReasoningRatio: .1}, "", "s", 1, 1, 0)
	}
	if len(tracker.history) != maxHistory {
		t.Fatalf("history=%d want %d", len(tracker.history), maxHistory)
	}
	for i := range maxSessions + 20 {
		tracker.Observe(Sample{}, "", string(rune(i+1)), 0, 0, .3)
	}
	if len(tracker.sessions) != maxSessions {
		t.Fatalf("sessions=%d want %d", len(tracker.sessions), maxSessions)
	}
}
