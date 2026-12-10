// Package pricing contains official model prices and provider adjustments.
package pricing

import (
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
)

var tierRate = regexp.MustCompile(`\b(cr|cc|p|c)\b\s*\*\s*([0-9]+(?:\.[0-9]+)?)`)


// ModelPrice is expressed in USD per one million tokens.
type ModelPrice struct {
	Input      float64 `yaml:"input_usd" json:"input_usd"`
	Output     float64 `yaml:"output_usd" json:"output_usd"`
	CacheRead  float64 `yaml:"cache_read_usd,omitempty" json:"cache_read_usd,omitempty"`
	CacheWrite float64 `yaml:"cache_write_usd,omitempty" json:"cache_write_usd,omitempty"`
}

// Rate is retained as an alias for callers that use the generic pricing name.
type Rate = ModelPrice

// ProviderPricing contains the provider-specific recharge and model ratios.
type ProviderPricing struct {
	RechargeRate          float64            `yaml:"recharge_rate,omitempty" json:"recharge_rate,omitempty"`
	RequiresRechargeRate  bool               `yaml:"requires_recharge_rate,omitempty" json:"requires_recharge_rate,omitempty"`
	ModelMultipliers      map[string]float64 `yaml:"model_multipliers,omitempty" json:"model_multipliers,omitempty"`
	OutputMultipliers     map[string]float64 `yaml:"output_multipliers,omitempty" json:"output_multipliers,omitempty"`
	CacheReadMultipliers  map[string]float64 `yaml:"cache_read_multipliers,omitempty" json:"cache_read_multipliers,omitempty"`
	CacheWriteMultipliers map[string]float64 `yaml:"cache_write_multipliers,omitempty" json:"cache_write_multipliers,omitempty"`
}

// Config is the pricing section in the router configuration. BaseFile points
// to pricing.yaml; the path is resolved relative to the router config file.
type Config struct {
	USDToCNY     float64                    `yaml:"usd_to_cny,omitempty" json:"usd_to_cny,omitempty"`
	BaseFile     string                     `yaml:"base_file,omitempty" json:"base_file,omitempty"`
	InputWeight  float64                    `yaml:"input_weight,omitempty" json:"input_weight,omitempty"`
	OutputWeight float64                    `yaml:"output_weight,omitempty" json:"output_weight,omitempty"`
	Models       map[string]ModelPrice      `yaml:"models,omitempty" json:"models,omitempty"`
	Providers    map[string]ProviderPricing `yaml:"providers,omitempty" json:"providers,omitempty"`
}

// Change describes a provider ratio changed by an import.
type Change struct {
	Model            string   `json:"model"`
	Before           *float64 `json:"before,omitempty"`
	After            float64  `json:"after"`
	OutputBefore     *float64 `json:"output_before,omitempty"`
	OutputAfter      float64  `json:"output_after"`
	CacheReadBefore  *float64 `json:"cache_read_before,omitempty"`
	CacheReadAfter   float64  `json:"cache_read_after,omitempty"`
	CacheWriteBefore *float64 `json:"cache_write_before,omitempty"`
	CacheWriteAfter  float64  `json:"cache_write_after,omitempty"`
}

func copyF(in map[string]float64) map[string]float64 {
	out := make(map[string]float64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
func copyM(in map[string]ModelPrice) map[string]ModelPrice {
	out := make(map[string]ModelPrice, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// Normalize copies all maps so a runtime snapshot can be read without locks.
func Normalize(c Config) Config {
	out := c
	if out.USDToCNY == 0 {
		out.USDToCNY = 7.2
	}
	out.Models = copyM(c.Models)
	out.Providers = make(map[string]ProviderPricing, len(c.Providers))
	for name, r := range out.Models {
		if r.CacheRead == 0 {
			r.CacheRead = r.Input * .1
		}
		out.Models[name] = r
	}
	for k, v := range c.Providers {
		out.Providers[k] = ProviderPricing{RechargeRate: v.RechargeRate, RequiresRechargeRate: v.RequiresRechargeRate, ModelMultipliers: copyF(v.ModelMultipliers), OutputMultipliers: copyF(v.OutputMultipliers), CacheReadMultipliers: copyF(v.CacheReadMultipliers), CacheWriteMultipliers: copyF(v.CacheWriteMultipliers)}
	}
	if out.InputWeight == 0 && out.OutputWeight == 0 {
		out.InputWeight = .75
		out.OutputWeight = .25
	}
	sum := out.InputWeight + out.OutputWeight
	if sum > 0 {
		out.InputWeight /= sum
		out.OutputWeight /= sum
	}
	return out
}

func (c Config) Validate() error {
	if !finite(c.USDToCNY) {
		return fmt.Errorf("invalid pricing.usd_to_cny")
	}
	if !finite(c.InputWeight) || !finite(c.OutputWeight) {
		return fmt.Errorf("pricing weights must be finite and non-negative")
	}
	for model, r := range c.Models {
		if !finite(r.Input) || !finite(r.Output) || !finite(r.CacheRead) || !finite(r.CacheWrite) {
			return fmt.Errorf("invalid pricing for model %q", model)
		}
	}
	for provider, p := range c.Providers {
		if p.RechargeRate < 0 || math.IsNaN(p.RechargeRate) || math.IsInf(p.RechargeRate, 0) {
			return fmt.Errorf("invalid recharge_rate for provider %q", provider)
		}
		for model, m := range p.ModelMultipliers {
			if m < 0 || !finite(m) {
				return fmt.Errorf("invalid multiplier %s/%s", provider, model)
			}
		}
		for model, m := range p.OutputMultipliers {
			if m < 0 || !finite(m) {
				return fmt.Errorf("invalid output multiplier %s/%s", provider, model)
			}
		}
		for model, m := range p.CacheReadMultipliers {
			if m < 0 || !finite(m) {
				return fmt.Errorf("invalid cache read multiplier %s/%s", provider, model)
			}
		}
		for model, m := range p.CacheWriteMultipliers {
			if m < 0 || !finite(m) {
				return fmt.Errorf("invalid cache write multiplier %s/%s", provider, model)
			}
		}
	}
	return nil
}
func finite(v float64) bool { return v >= 0 && !math.IsNaN(v) && !math.IsInf(v, 0) }

// Decode imports normalized rows, One API ratios, and CCTQ tiered_expr rows.
// One API model_ratio is USD2/M. CCTQ tiered_expr rates are already USD/M;
// its model_ratio is a quota ratio and must not be converted to dollars.
func Decode(raw []byte, base map[string]ModelPrice) (ProviderPricing, []Change, error) {
	var root any
	if err := json.Unmarshal(raw, &root); err != nil {
		return ProviderPricing{}, nil, fmt.Errorf("pricing JSON: %w", err)
	}
	imported := ProviderPricing{ModelMultipliers: map[string]float64{}, OutputMultipliers: map[string]float64{}, CacheReadMultipliers: map[string]float64{}, CacheWriteMultipliers: map[string]float64{}}
	ratios := map[string]ratio{}

	walk(root, "", ratios)
	changes := make([]Change, 0, len(ratios))
	for model, v := range ratios {
		b, ok := base[model]
		if !ok || b.Input <= 0 {
			continue
		}
		if v.HasRates {
			if v.Input < 0 || v.Output < 0 || v.CacheRead < 0 || v.CacheWrite < 0 || !finite(v.Input) || !finite(v.Output) || !finite(v.CacheRead) || !finite(v.CacheWrite) {
				return ProviderPricing{}, nil, fmt.Errorf("invalid tiered pricing for model %q", model)
			}
			if b.Output <= 0 {
				continue
			}
			in, out := v.Input/b.Input, v.Output/b.Output
			imported.ModelMultipliers[model] = in
			imported.OutputMultipliers[model] = out
			if b.CacheRead > 0 {
				imported.CacheReadMultipliers[model] = v.CacheRead / b.CacheRead
			}
			writeBase := b.CacheWrite
			if writeBase == 0 {
				writeBase = b.Input
			}
			if writeBase > 0 {
				imported.CacheWriteMultipliers[model] = v.CacheWrite / writeBase
			}
			changes = append(changes, Change{Model: model, After: in, OutputAfter: out, CacheReadAfter: imported.CacheReadMultipliers[model], CacheWriteAfter: imported.CacheWriteMultipliers[model]})
			imported.RequiresRechargeRate = true
			continue
		}
		if !finite(v.Model) || v.HasCompletion && !finite(v.Completion) {
			return ProviderPricing{}, nil, fmt.Errorf("invalid pricing ratio for model %q", model)
		}
		scale := v.Scale
		if scale == 0 {
			scale = 1
		}
		in := v.Model * scale / b.Input
		out := in
		if b.Output > 0 {
			out = v.Model * scale / b.Output
		}
		if v.HasCompletion {
			out *= v.Completion
		}
		imported.ModelMultipliers[model] = in
		imported.OutputMultipliers[model] = out
		changes = append(changes, Change{Model: model, After: in, OutputAfter: out})
	}
	if len(changes) == 0 {
		return ProviderPricing{}, nil, fmt.Errorf("pricing JSON contains no models matching pricing.yaml")
	}
	return imported, changes, nil
}

type ratio struct {
	Model, Completion, Scale             float64
	HasCompletion                         bool
	Input, Output, CacheRead, CacheWrite float64
	HasRates, HasCacheRead, HasCacheWrite bool
}


func walk(v any, inherited string, out map[string]ratio) {
	switch x := v.(type) {
	case []any:
		for _, z := range x {
			walk(z, inherited, out)
		}
	case map[string]any:
		model := inherited
		for _, k := range []string{"model", "model_name", "modelName", "name", "id"} {
			if s, ok := x[k].(string); ok && s != "" {
				model = s
				break
			}
		}
		if quota, ok := num(x, "quota_type"); ok && quota != 0 {
			return
		}
		if model == "" {
			if ratios, ok := x["model_ratio"].(map[string]any); ok {
				for name, value := range ratios {
					m, yes := number(value)
					if !yes {
						continue
					}
					r := ratio{Model: m, Scale: 2}
					if cr, ok := x["completion_ratio"].(map[string]any); ok {
						if n, yes := number(cr[name]); yes {
							r.Completion = n
							r.HasCompletion = true
						}
					}
					out[name] = r
				}
				return
			}
		}
		if model != "" {
			if mode, _ := x["billing_mode"].(string); mode == "tiered_expr" {
				expr, _ := x["billing_expr"].(string)
				r, ok := tieredBaseRates(expr)
				if ok {
					out[model] = r
				}
				return
			}
			if m, ok := num(x, "model_ratio", "modelRatio"); ok {
				r := ratio{Model: m, Scale: 2}
				if c, yes := num(x, "completion_ratio", "completionRatio"); yes {
					r.Completion = c
					r.HasCompletion = true
				}
				out[model] = r
				return
			}
			if p, ok := price(x); ok {
				out[model] = ratio{Model: p, Scale: 1}
				return
			}
		}
		for k, z := range x {
			if k == "model" || k == "model_name" || k == "modelName" || k == "name" || k == "id" {
				continue
			}
			child := model
			if child == "" || k == "data" || k == "models" || k == "list" || k == "pricing" || k == "model_ratio" {
				child = k
				if k == "data" || k == "models" || k == "list" || k == "pricing" || k == "model_ratio" {
					child = ""
				}
			}
			walk(z, child, out)
		}
	}
}

func tieredBaseRates(expr string) (ratio, bool) {
	base := strings.Index(expr, `tier("base",`)
	if base < 0 {
		return ratio{}, false
	}
	expr = expr[base:]
	if end := strings.IndexByte(expr, ')'); end >= 0 {
		expr = expr[:end]
	}
	r := ratio{HasRates: true}
	for _, match := range tierRate.FindAllStringSubmatch(expr, -1) {
		v, err := strconv.ParseFloat(match[2], 64)
		if err != nil {
			return ratio{}, false
		}
		switch match[1] {
		case "p":
			r.Input = v
		case "c":
			r.Output = v
		case "cr":
			r.CacheRead = v
			r.HasCacheRead = true
		case "cc":
			r.CacheWrite = v
			r.HasCacheWrite = true
		}
	}
	if strings.Contains(expr, "cr") && !r.HasCacheRead || strings.Contains(expr, "cc") && !r.HasCacheWrite {
		return ratio{}, false
	}
	return r, r.Input > 0 && r.Output > 0
}
func price(x map[string]any) (float64, bool) {
	for _, k := range []string{"input", "input_price", "input_cost_per_million", "prompt", "prompt_price"} {
		if n, ok := num(x, k); ok {
			return n, true
		}
	}
	return 0, false
}
func num(m map[string]any, keys ...string) (float64, bool) {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			switch n := v.(type) {
			case float64:
				return n, true
			case json.Number:
				f, e := n.Float64()
				return f, e == nil
			case string:
				f, e := strconv.ParseFloat(strings.TrimSpace(n), 64)
				return f, e == nil
			}
		}
	}
	return 0, false
}
func number(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case json.Number:
		f, e := n.Float64()
		return f, e == nil
	case string:
		f, e := strconv.ParseFloat(strings.TrimSpace(n), 64)
		return f, e == nil
	}
	return 0, false
}

// Changes compares provider multipliers. It is kept separate for previews.
func Changes(before, after ProviderPricing) []Change {
	out := []Change{}
	for m, v := range after.ModelMultipliers {
		ov, ok := before.ModelMultipliers[m]
		oo := after.OutputMultipliers[m]
		ob := before.OutputMultipliers[m]
		cacheAfter := after.CacheReadMultipliers[m]
		cacheBefore := before.CacheReadMultipliers[m]
		cacheWriteAfter := after.CacheWriteMultipliers[m]
		cacheWriteBefore := before.CacheWriteMultipliers[m]
		if !ok || ov != v || ob != oo || cacheBefore != cacheAfter || cacheWriteBefore != cacheWriteAfter {
			ch := Change{Model: m, After: v, OutputAfter: oo, CacheReadAfter: cacheAfter, CacheWriteAfter: cacheWriteAfter}
			if ok {
				ch.Before = &ov
			}
			if _, ok := before.OutputMultipliers[m]; ok {
				ch.OutputBefore = &ob
			}
			if _, ok := before.CacheReadMultipliers[m]; ok {
				ch.CacheReadBefore = &cacheBefore
			}
			if _, ok := before.CacheWriteMultipliers[m]; ok {
				ch.CacheWriteBefore = &cacheWriteBefore
			}
			out = append(out, ch)
		}
	}
	return out
}
