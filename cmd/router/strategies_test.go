package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestProxyResolvesAllStrategyScopes(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Router-Strategy") != "" {
			t.Error("strategy leaked upstream")
		}
		w.Write([]byte(`{"choices":[{"message":{"content":"ok"}}]}`))
	}))
	defer upstream.Close()
	primary := Provider{Name: "primary", Protocol: "openai", Priority: 100, BaseURL: upstream.URL, Models: map[string]string{"m": "m"}}
	fast := primary
	fast.Name = "fast"
	fast.Priority = 1
	g := testGateway(t, primary, fast)
	g.cfg.Routing.ModelStrategies = map[string]string{"m": "quality_first"}
	g.state("m", "primary").Fingerprint.Status = "Verified"
	route := func(session, header, wantStrategy, wantChannel string) {
		t.Helper()
		a, b := g.state("m", "primary"), g.state("m", "fast")
		a.TTFT, a.TPS = 5, 10
		b.TTFT, b.TPS = .1, 120
		r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
		r.Header.Set("X-Session-Id", session)
		r.Header.Set("X-Router-Strategy", header)
		w := httptest.NewRecorder()
		g.proxy(w, r)
		last := g.logs[g.index-1]
		if w.Code != 200 || last.Strategy != wantStrategy || last.Channel != wantChannel {
			t.Fatalf("%d %+v", w.Code, last)
		}
	}
	route("s", "", "quality_first", "primary")
	route("s", "speed_first", "speed_first", "fast")
	route("s", "", "quality_first", "primary")
	set := func(scope, target, strategy string) {
		t.Helper()
		b, _ := json.Marshal(map[string]string{"scope": scope, "target": target, "strategy": strategy})
		w := httptest.NewRecorder()
		g.setStrategy(w, httptest.NewRequest("POST", "/api/strategy", strings.NewReader(string(b))))
		if w.Code != 200 {
			t.Fatal(w.Body.String())
		}
	}
	set("session", "s", "speed_first")
	route("s", "", "speed_first", "fast")
	route("s", "strict_priority", "strict_priority", "primary")
	route("other", "", "quality_first", "primary")
	set("model", "m", "strict_priority")
	route("other", "", "strict_priority", "primary")
	set("global", "", "cost_first")
	if s := g.strategySummary(); s.Default != "cost_first" || s.Models["m"] != "strict_priority" {
		t.Fatal(s)
	}
	if g.resolveStrategy("unconfigured", "", "") != "cost_first" {
		t.Fatal("missing global fallback")
	}
	w := httptest.NewRecorder()
	g.status(w, httptest.NewRequest("GET", "/api/status?summary=1&model=m&session_id=s", nil))
	var summary strategySummary
	if err := json.Unmarshal(w.Body.Bytes(), &summary); err != nil || summary.Effective != "speed_first" {
		t.Fatalf("effective session summary %s: %v", w.Body.String(), err)
	}
}
func TestCostTotalSurvivesRingWrapAndResetsAtMidnight(t *testing.T) {
	g := testGateway(t)
	c := .5
	for i := 0; i < 101; i++ {
		g.addLog(record{Cost: &c})
	}
	if g.strategySummary().Today != 50.5 {
		t.Fatal(g.dailyCost)
	}
	g.rollCostDay(time.Now().AddDate(0, 0, 1))
	if g.dailyCost != 0 {
		t.Fatal(g.dailyCost)
	}
}
