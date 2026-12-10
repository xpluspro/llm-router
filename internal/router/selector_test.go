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
	for _, strategy := range []string{"adaptive", "speed_first", "cost_first", "strict_priority"} {
		if !Valid(strategy) {
			t.Errorf("Valid(%q)=false", strategy)
		}
	}
	for _, strategy := range []string{"", "Adaptive", "unknown"} {
		if Valid(strategy) {
			t.Errorf("Valid(%q)=true", strategy)
		}
	}
}

func TestStrictPriorityIgnoresSticky(t *testing.T) {
	got := Rank([]Candidate{
		{Name: "backup", Priority: 5},
		{Name: "primary", Priority: 10},
	}, "strict_priority", "backup", "")
	if want := []string{"primary", "backup"}; !equalStrings(names(got), want) {
		t.Fatalf("strict order=%v want %v", names(got), want)
	}
}

func TestSpeedIgnoresPriorityAndCost(t *testing.T) {
	got := Rank([]Candidate{
		{Name: "slow", Priority: 100, TTFT: 4, TPS: 2, Price: price(.1)},
		{Name: "fast", Priority: 1, TTFT: 1, TPS: 20, Price: price(100)},
	}, "speed_first", "", "")
	if got[0].Name != "fast" {
		t.Fatalf("speed order=%v want fast first", names(got))
	}
}

func TestCostPutsUnknownPriceLastAndStickyCannotBeatGate(t *testing.T) {
	got := Rank([]Candidate{
		{Name: "unknown", Priority: 100, Price: nil},
		{Name: "cheap", Priority: 1, Price: price(1)},
	}, "cost_first", "unknown", "")
	if want := []string{"cheap", "unknown"}; !equalStrings(names(got), want) {
		t.Fatalf("cost order=%v want %v", names(got), want)
	}
}

func TestAdaptiveUsesPriceBeforePerformanceAndSticky(t *testing.T) {
	got := Rank([]Candidate{
		{Name: "fast", Success: 1, TTFT: 1, TPS: 10, Price: price(2)},
		{Name: "cheap", Success: 1, TTFT: 2, TPS: 5, Price: price(1)},
	}, "adaptive", "fast", "")
	if want := []string{"cheap", "fast"}; !equalStrings(names(got), want) {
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
