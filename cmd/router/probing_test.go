package main

import (
	"io"
	"llm-router/internal/fingerprint"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestHealthSweepDisabledLeavesCooldownPassive(t *testing.T) {
	var requests atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"ok"}}]}`)
	}))
	defer upstream.Close()

	disabled := false
	g := testGateway(t, Provider{
		Name: "passive", Protocol: "openai", BaseURL: upstream.URL,
		ActiveHealthProbe: &disabled, Models: map[string]string{"m": "m"},
	})
	s := g.state("m", "passive")
	s.mu.Lock()
	s.State = "open"
	s.Until = time.Now().Add(-time.Second)
	s.mu.Unlock()

	g.healthSweep(time.Now())
	if got := requests.Load(); got != 0 {
		t.Fatalf("passive cooldown generated %d background requests", got)
	}
	s.mu.Lock()
	state, inFlight := s.State, s.ProbeInFlight
	s.mu.Unlock()
	if state != "half-open" || inFlight {
		t.Fatalf("passive cooldown state=%q in_flight=%v, want half-open and idle", state, inFlight)
	}
	g.healthSweep(time.Now().Add(time.Second))
	if got := requests.Load(); got != 0 {
		t.Fatalf("repeated passive sweep generated %d background requests", got)
	}
}

func TestHealthSweepMakesOneProviderRecoveryAttempt(t *testing.T) {
	var requests atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"ok"}}]}`)
	}))
	defer upstream.Close()

	globalDisabled := false
	providerEnabled := true
	g := testGateway(t, Provider{
		Name: "active", Protocol: "openai", BaseURL: upstream.URL,
		ActiveHealthProbe: &providerEnabled, Models: map[string]string{"m": "m"},
	})
	g.cfg.Routing.Probing.ActiveHealthProbe = &globalDisabled
	g.cfg.Routing.Circuit.Threshold = 2
	g.finish("m", "active", false, http.StatusTooManyRequests, 0, 0)
	s := g.state("m", "active")
	s.mu.Lock()
	s.Until = time.Now().Add(-time.Second)
	s.mu.Unlock()
	// Candidate admission may transition an expired circuit before the
	// background sweep; the sweep must still make the one active attempt.
	if got := g.candidates("m", "", "/v1/chat/completions", "adaptive"); len(got) != 1 {
		t.Fatalf("candidate count=%d, want half-open candidate", len(got))
	}

	g.healthSweep(time.Now())
	g.healthSweep(time.Now().Add(time.Second))
	if got := requests.Load(); got != 1 {
		t.Fatalf("recovery attempts=%d, want exactly one", got)
	}
	s.mu.Lock()
	state := s.State
	s.mu.Unlock()
	if state != "closed" {
		t.Fatalf("state=%q after successful recovery, want closed", state)
	}
}

func TestPassiveCooldownUsesOneRealRequestAndRetry(t *testing.T) {
	var failed, recovered atomic.Int32
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		failed.Add(1)
		http.Error(w, `{"error":"down"}`, http.StatusBadGateway)
	}))
	defer bad.Close()
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recovered.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"ok"}}]}`)
	}))
	defer good.Close()

	healthDisabled := false
	fingerprintDisabled := false
	g := testGateway(t,
		Provider{Name: "passive", Protocol: "openai", BaseURL: bad.URL, Priority: 10, Models: map[string]string{"m": "m"}},
		Provider{Name: "backup", Protocol: "openai", BaseURL: good.URL, Priority: 1, Models: map[string]string{"m": "m"}},
	)
	g.cfg.Routing.Probing.ActiveHealthProbe = &healthDisabled
	g.cfg.Routing.Probing.ActiveFingerprintProbe = &fingerprintDisabled
	g.cfg.Routing.Circuit.Threshold = 5
	g.cfg.Routing.Retries = 1
	s := g.state("m", "passive")
	s.mu.Lock()
	s.State = "open"
	s.Until = time.Now().Add(-time.Second)
	s.mu.Unlock()

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","stream":false,"messages":[]}`))
	rec := httptest.NewRecorder()
	g.proxy(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%q", rec.Code, rec.Body.String())
	}
	if got := failed.Load(); got != 1 {
		t.Fatalf("passive real attempts=%d, want one", got)
	}
	if got := recovered.Load(); got != 1 {
		t.Fatalf("backup requests=%d, want one retry", got)
	}
	s.mu.Lock()
	state := s.State
	s.mu.Unlock()
	if state != "open" {
		t.Fatalf("failed half-open state=%q, want open", state)
	}
}

func TestDisabledFingerprintScheduleDoesNotStartCheckWithEngine(t *testing.T) {
	disabled := false
	g := testGateway(t, Provider{Name: "passive", Protocol: "openai", ActiveFingerprintProbe: &disabled, Models: map[string]string{"m": "m"}})
	cfg := fingerprint.Defaults()
	cfg.BaselineFile = filepath.Join(t.TempDir(), "baselines.yaml")
	var err error
	g.engine, err = fingerprint.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	g.scheduleCheck("m", g.cfg.Providers[0])
	s := g.state("m", "passive")
	s.mu.Lock()
	checking := s.Checking
	s.mu.Unlock()
	if checking {
		t.Fatal("disabled fingerprint probe started an automatic check")
	}
}

func TestPassiveRealSuccessRecoveryBypassesStickyFallback(t *testing.T) {
	var primary, fallback atomic.Int32
	primaryUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primary.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"recovered"}}]}`)
	}))
	defer primaryUpstream.Close()
	fallbackUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fallback.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"fallback"}}]}`)
	}))
	defer fallbackUpstream.Close()

	healthDisabled := false
	fingerprintDisabled := false
	g := testGateway(t,
		Provider{Name: "primary", Protocol: "openai", BaseURL: primaryUpstream.URL, Priority: 10, Models: map[string]string{"m": "m"}},
		Provider{Name: "fallback", Protocol: "openai", BaseURL: fallbackUpstream.URL, Priority: 1, Models: map[string]string{"m": "m"}},
	)
	g.cfg.Routing.Probing.ActiveHealthProbe = &healthDisabled
	g.cfg.Routing.Probing.ActiveFingerprintProbe = &fingerprintDisabled
	g.cfg.Routing.Circuit.Threshold = 2
	g.cfg.Routing.Retries = 1

	// Open the primary through the normal 429 circuit rule without issuing
	// any upstream request, then expire its cooldown.
	g.finish("m", "primary", false, http.StatusTooManyRequests, 0, 0)
	g.finish("m", "primary", false, http.StatusTooManyRequests, 0, 0)
	s := g.state("m", "primary")
	s.mu.Lock()
	if s.State != "open" {
		s.mu.Unlock()
		t.Fatalf("state=%q after 429 threshold, want open", s.State)
	}
	s.Until = time.Now().Add(-time.Second)
	s.mu.Unlock()
	if primary.Load() != 0 || fallback.Load() != 0 {
		t.Fatal("circuit setup issued an upstream request")
	}
	// A sticky fallback must not starve the passive half-open recovery trial.
	g.bind("session", "m", "fallback", "adaptive")

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","stream":false,"messages":[]}`))
	req.Header.Set("X-Session-Id", "session")
	rec := httptest.NewRecorder()
	g.proxy(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%q", rec.Code, rec.Body.String())
	}
	if got := primary.Load(); got != 1 {
		t.Fatalf("primary real recovery requests=%d, want one", got)
	}
	if got := fallback.Load(); got != 0 {
		t.Fatalf("sticky fallback requests=%d, want zero", got)
	}
	s.mu.Lock()
	state := s.State
	s.mu.Unlock()
	if state != "closed" {
		t.Fatalf("state=%q after successful passive recovery, want closed", state)
	}
}

func TestHalfOpenReservationAllowsOneAttempt(t *testing.T) {
	g := testGateway(t, Provider{Name: "p", Protocol: "openai", Models: map[string]string{"m": "m"}})
	s := g.state("m", "p")
	s.mu.Lock()
	s.State = "half-open"
	s.mu.Unlock()

	var accepted atomic.Int32
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if g.reserve("m", "p", "adaptive") {
				accepted.Add(1)
			}
		}()
	}
	wg.Wait()
	if got := accepted.Load(); got != 1 {
		t.Fatalf("half-open reservations=%d, want exactly one", got)
	}
	s.mu.Lock()
	inFlight := s.ProbeInFlight
	s.mu.Unlock()
	if !inFlight {
		t.Fatal("accepted half-open reservation did not mark probe in flight")
	}
	g.finish("m", "p", true, http.StatusOK, 0, 0)
}
