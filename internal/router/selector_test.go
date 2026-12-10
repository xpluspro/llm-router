package router

import "testing"

func price(v float64) *float64 { return &v }

func names(c []Candidate) []string {
	out := make([]string, len(c))
	for i := range c {
		out[i] = c[i].Name
	}
	return out
}

func TestValidCanonicalStrategies(t *testing.T) {
	for _, strategy := range []string{"adaptive", "quality_first", "speed_first", "cost_first", "strict_priority"} {
		if !Valid(strategy) {
			t.Errorf("Valid(%q)=false", strategy)
		}
	}
	for _, strategy := range []string{"", "Adaptive", "quality-first", "unknown"} {
		if Valid(strategy) {
			t.Errorf("Valid(%q)=true", strategy)
		}
	}
}

func TestStrictPriorityRejectsSuspectAndIgnoresSticky(t *testing.T) {
	got := Rank([]Candidate{
		{Name: "backup", Priority: 5, Fingerprint: "Verified"},
		{Name: "primary", Priority: 10, Fingerprint: "Verified"},
		{Name: "suspect", Priority: 100, Fingerprint: "Injected"},
	}, "strict_priority", "backup", 0)
	if want := []string{"primary", "backup"}; !equalStrings(names(got), want) {
		t.Fatalf("strict order=%v want %v", names(got), want)
	}
}

func TestQualityPrefersVerifiedAndNeverFallsBackToSuspect(t *testing.T) {
	got := Rank([]Candidate{
		{Name: "unknown", Priority: 100, TPS: 100, Fingerprint: "Unknown"},
		{Name: "verified", Priority: 1, TPS: 1, Fingerprint: "Verified"},
		{Name: "degraded", Priority: 1000, Fingerprint: "Degraded"},
	}, "quality_first", "unknown", 1)
	if want := []string{"verified", "unknown"}; !equalStrings(names(got), want) {
		t.Fatalf("quality order=%v want %v", names(got), want)
	}
}

func TestSpeedIgnoresPriorityAndCost(t *testing.T) {
	got := Rank([]Candidate{
		{Name: "slow", Priority: 100, TTFT: 4, TPS: 2, Price: price(.1)},
		{Name: "fast", Priority: 1, TTFT: 1, TPS: 20, Price: price(100)},
	}, "speed_first", "", 1)
	if got[0].Name != "fast" {
		t.Fatalf("speed order=%v want fast first", names(got))
	}
}

func TestCostPutsUnknownPriceLastAndStickyCannotBeatGate(t *testing.T) {
	got := Rank([]Candidate{
		{Name: "unknown", Priority: 100, Price: nil},
		{Name: "cheap", Priority: 1, Price: price(1)},
		{Name: "demoted", Priority: 1000, Price: price(.1), Demoted: true},
	}, "cost_first", "demoted", 0)
	if want := []string{"cheap", "unknown", "demoted"}; !equalStrings(names(got), want) {
		t.Fatalf("cost order=%v want %v", names(got), want)
	}
}

func TestAdaptiveLowTPSGateBeatsSticky(t *testing.T) {
	got := Rank([]Candidate{
		{Name: "slow", LowTPS: true, Success: 1, TTFT: 1, TPS: 1},
		{Name: "healthy", Success: 1, TTFT: 2, TPS: 10},
	}, "adaptive", "slow", 0)
	if want := []string{"healthy", "slow"}; !equalStrings(names(got), want) {
		t.Fatalf("adaptive order=%v want %v", names(got), want)
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
