package router

import (
	"cmp"
	"slices"
)

// in seconds, TPS in tokens per second, and Price in CNY per million tokens.
type Candidate struct {
	Name            string
	Priority        int
	TTFT, TPS       float64
	Success         float64
	Price           *float64
	Fingerprint     string
	Demoted, LowTPS bool
}

type compare func(a, b Candidate) int

type policy struct {
	rejectSuspect bool
	ignoreSticky  bool
	fallback      func(Candidate) bool
	order         func([]Candidate, float64) compare
}

var policies = map[string]policy{
	"adaptive":        {fallback: func(c Candidate) bool { return c.LowTPS }, order: adaptiveOrder},
	"quality_first":   {rejectSuspect: true, fallback: func(c Candidate) bool { return c.Fingerprint != "Verified" }, order: priorityOrder},
	"speed_first":     {order: speedOrder},
	"cost_first":      {fallback: func(c Candidate) bool { return c.Price == nil }, order: costOrder},
	"strict_priority": {rejectSuspect: true, ignoreSticky: true, order: priorityOrder},
}

// Valid reports whether strategy is a canonical policy name.
func Valid(strategy string) bool {
	_, ok := policies[strategy]
	return ok
}

// Rank returns an independent, ordered retry list. Gateways filter unavailable
// upstreams before calling Rank and supply sticky only for the current policy.
func Rank(c []Candidate, strategy, sticky string, priceWeight float64) []Candidate {
	p, ok := policies[strategy]
	if !ok {
		p = policies["adaptive"]
	}
	out := slices.Clone(c)
	if p.rejectSuspect {
		out = slices.DeleteFunc(out, func(c Candidate) bool {
			return c.Fingerprint == "Injected" || c.Fingerprint == "Degraded"
		})
	}
	if len(out) < 2 {
		return out
	}
	order := p.order(out, priceWeight)
	slices.SortStableFunc(out, func(a, b Candidate) int {
		if a.Demoted != b.Demoted {
			return prefer(!a.Demoted)
		}
		if p.fallback != nil && p.fallback(a) != p.fallback(b) {
			return prefer(!p.fallback(a))
		}
		if !p.ignoreSticky && sticky != "" && (a.Name == sticky) != (b.Name == sticky) {
			return prefer(a.Name == sticky)
		}
		return order(a, b)
	})
	return out
}

func prefer(first bool) int {
	if first {
		return -1
	}
	return 1
}

func priorityOrder(_ []Candidate, _ float64) compare {
	return func(a, b Candidate) int { return cmp.Compare(b.Priority, a.Priority) }
}

// Latency and throughput are scaled against the best measured values in the
// pool. An unobserved metric contributes zero, so a missing TTFT never appears
// to beat a real latency measurement.
type performance struct {
	minTTFT, maxTPS float64
}

func measure(pool []Candidate) (p performance) {
	for _, c := range pool {
		if c.TTFT > 0 && (p.minTTFT == 0 || c.TTFT < p.minTTFT) {
			p.minTTFT = c.TTFT
		}
		p.maxTPS = max(p.maxTPS, c.TPS)
	}
	return p
}

func (p performance) speed(c Candidate) float64 {
	var score float64
	if c.TTFT > 0 {
		score += .6 * (p.minTTFT / c.TTFT)
	}
	if p.maxTPS > 0 {
		score += .4 * (c.TPS / p.maxTPS)
	}
	return score
}

func speedOrder(pool []Candidate, _ float64) compare {
	p := measure(pool)
	return func(a, b Candidate) int { return cmp.Compare(p.speed(b), p.speed(a)) }
}

func costOrder(pool []Candidate, _ float64) compare {
	p := measure(pool)
	return func(a, b Candidate) int {
		// The fallback gate groups known and unknown prices before this point.
		if a.Price != nil && *a.Price != *b.Price {
			return cmp.Compare(*a.Price, *b.Price)
		}
		if a.Success != b.Success {
			return cmp.Compare(b.Success, a.Success)
		}
		return cmp.Compare(p.speed(b), p.speed(a))
	}
}

func adaptiveOrder(pool []Candidate, priceWeight float64) compare {
	p := measure(pool)
	minPriority, maxPriority := pool[0].Priority, pool[0].Priority
	for _, c := range pool[1:] {
		minPriority = min(minPriority, c.Priority)
		maxPriority = max(maxPriority, c.Priority)
	}
	score := func(c Candidate) float64 {
		s := .35*c.Success + .4*p.speed(c)
		if maxPriority != minPriority {
			s += .25 * (float64(c.Priority) - float64(minPriority)) / (float64(maxPriority) - float64(minPriority))
		}
		if priceWeight > 0 && c.Price != nil {
			s += priceWeight / (1 + *c.Price)
		}
		return s
	}
	return func(a, b Candidate) int { return cmp.Compare(score(b), score(a)) }
}
