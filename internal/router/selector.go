package router

import (
	"cmp"
	"slices"
)

// in seconds, TPS in tokens per second, and Price in CNY per million tokens.
type Candidate struct {
	Name      string
	Priority  int
	TTFT, TPS float64
	Success   float64
	Price     *float64
}

type policy struct {
	ignoreSticky bool
}

var policies = map[string]policy{
	"adaptive":        {},
	"speed_first":     {},
	"cost_first":      {},
	"strict_priority": {ignoreSticky: true},
}

// Valid reports whether strategy is a canonical policy name.
func Valid(strategy string) bool {
	_, ok := policies[strategy]
	return ok
}

// Rank returns an independent, ordered retry list. Gateways filter unavailable
// upstreams before calling Rank. Sticky and incumbent only affect ties and
// post-sort hysteresis, respectively.
// At cold start, speed uses measured TTFT/TPS; price policies put known prices
// first and resolve equal or unknown prices by performance, reliability, then
// priority. Unobserved metrics contribute zero to the normalized speed score.
func Rank(c []Candidate, strategy, sticky, incumbent string, hysteresis ...float64) []Candidate {
	p, ok := policies[strategy]
	if !ok {
		strategy = "adaptive"
		p = policies[strategy]
	}
	ratio := .10
	if len(hysteresis) > 0 && hysteresis[0] > 0 {
		ratio = hysteresis[0]
	}
	out := slices.Clone(c)
	if len(out) < 2 {
		return out
	}
	perf := measure(out)
	slices.SortStableFunc(out, func(a, b Candidate) int {
		if result := primaryCompare(a, b, strategy, perf); result != 0 {
			return result
		}
		if !p.ignoreSticky && sticky != "" && (a.Name == sticky) != (b.Name == sticky) && stickyTie(a, b, strategy, perf) {
			return prefer(a.Name == sticky)
		}
		return secondaryCompare(a, b)
	})
	if incumbent != "" && strategy != "cost_first" && strategy != "strict_priority" {
		incumbentIndex := -1
		for i := range out {
			if out[i].Name == incumbent {
				incumbentIndex = i
				break
			}
		}
		if incumbentIndex >= 0 {
			challengerIndex := 0
			if strategy == "adaptive" {
				currentPrice := out[incumbentIndex].Price
				clearPriceImprovement := out[0].Price != nil && currentPrice == nil || out[0].Price != nil && currentPrice != nil && *out[0].Price <= *currentPrice*(1-ratio)
				if !clearPriceImprovement {
					challengerIndex = incumbentIndex
					for i := range out {
						comparable := currentPrice == nil && out[i].Price == nil || currentPrice != nil && out[i].Price != nil && *out[i].Price <= *currentPrice*(1+ratio)
						if comparable && perf.speed(out[i]) > perf.speed(out[challengerIndex]) {
							challengerIndex = i
						}
					}
				}
			}
			if challengerIndex != incumbentIndex && !shouldSwitch(out[challengerIndex], out[incumbentIndex], strategy, perf, ratio) {
				challengerIndex = incumbentIndex
			}
			if challengerIndex > 0 {
				winner := out[challengerIndex]
				copy(out[1:challengerIndex+1], out[:challengerIndex])
				out[0] = winner
			}
		}
	}
	return out
}

func primaryCompare(a, b Candidate, strategy string, perf performance) int {
	switch strategy {
	case "strict_priority":
		return cmp.Compare(b.Priority, a.Priority)
	case "speed_first":
		return cmp.Compare(perf.speed(b), perf.speed(a))
	case "cost_first", "adaptive":
		if (a.Price == nil) != (b.Price == nil) {
			return prefer(a.Price != nil)
		}
		if a.Price != nil {
			if result := cmp.Compare(*a.Price, *b.Price); result != 0 {
				return result
			}
		}
		if strategy == "adaptive" {
			return cmp.Compare(perf.speed(b), perf.speed(a))
		}
	}
	return 0
}

func secondaryCompare(a, b Candidate) int {
	if result := cmp.Compare(b.Success, a.Success); result != 0 {
		return result
	}
	return cmp.Compare(b.Priority, a.Priority)
}

func stickyTie(a, b Candidate, strategy string, perf performance) bool {
	if (a.Price == nil) != (b.Price == nil) || a.Price != nil && *a.Price != *b.Price {
		return false
	}
	return strategy == "cost_first" || perf.speed(a) == perf.speed(b)
}

// Hysteresis applies after ranking so candidate comparisons stay transitive.
func shouldSwitch(challenger, incumbent Candidate, strategy string, perf performance, ratio float64) bool {
	challengerSpeed, incumbentSpeed := perf.speed(challenger), perf.speed(incumbent)
	if strategy == "speed_first" {
		return challengerSpeed > incumbentSpeed*(1+ratio)
	}
	if strategy != "adaptive" {
		return true
	}
	if incumbent.Price == nil {
		if challenger.Price != nil {
			return true
		}
		return challengerSpeed > incumbentSpeed*(1+ratio)
	}
	if challenger.Price == nil {
		return false
	}
	if *challenger.Price <= *incumbent.Price*(1-ratio) {
		return true
	}
	if *challenger.Price <= *incumbent.Price*(1+ratio) {
		return challengerSpeed > incumbentSpeed*(1+ratio)
	}
	return false
}

func prefer(first bool) int {
	if first {
		return -1
	}
	return 1
}

// Each metric is normalized to the best available value in the current pool.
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
	var ttft, tps float64
	if c.TTFT > 0 && p.minTTFT > 0 {
		ttft = p.minTTFT / c.TTFT
	}
	if c.TPS > 0 && p.maxTPS > 0 {
		tps = c.TPS / p.maxTPS
	}
	return 40*ttft + 60*tps
}
