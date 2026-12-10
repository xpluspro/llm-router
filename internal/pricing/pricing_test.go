package pricing

import (
	"math"
	"testing"
)

func TestDecodeOneAPIRatiosAndCompletion(t *testing.T) {
	base := map[string]ModelPrice{"logical": {Input: 10, Output: 20}}
	got, changes, err := Decode([]byte(`{"data":[{"model":"logical","model_ratio":2,"completion_ratio":3},{"model":"quota","quota_type":"tokens","model_ratio":4}]}`), base)
	if err != nil {
		t.Fatal(err)
	}
	if math.Abs(got.ModelMultipliers["logical"]-.4) > 1e-12 || math.Abs(got.OutputMultipliers["logical"]-.6) > 1e-12 {
		t.Fatalf("ratios: %#v", got)
	}
	if len(changes) != 1 {
		t.Fatalf("changes: %#v", changes)
	}
}

func TestDecodeKeyedRowsAndNormalize(t *testing.T) {
	got, _, err := Decode([]byte(`{"models":{"m":{"model_ratio":1,"completion_ratio":2}}}`), map[string]ModelPrice{"m": {Input: 4, Output: 8}})
	if err != nil {
		t.Fatal(err)
	}
	if got.ModelMultipliers["m"] != .5 || got.OutputMultipliers["m"] != .5 {
		t.Fatalf("ratios: %#v", got)
	}
	n := Normalize(Config{Models: map[string]ModelPrice{"m": {Input: 4, Output: 8}}})
	if n.InputWeight != .75 || n.OutputWeight != .25 || n.Models["m"].CacheRead != .4 {
		t.Fatalf("normalization: %#v", n)
	}
}

func TestDecodeRatioMapsSkipsPerCallAndRejectsInvalid(t *testing.T) {
	base := map[string]ModelPrice{"m": {Input: 4, Output: 8}}
	got, _, err := Decode([]byte(`{"data":{"model_ratio":{"m":1},"completion_ratio":{"m":2}}}`), base)
	if err != nil || got.ModelMultipliers["m"] != .5 || got.OutputMultipliers["m"] != .5 {
		t.Fatalf("mapped ratios: %#v %v", got, err)
	}
	for _, raw := range []string{`{"data":[{"model":"m","model_ratio":1,"quota_type":1}]}`, `{"data":[{"model":"m","model_ratio":-1}]}`, `{"data":[{"model":"m","model_ratio":"NaN"}]}`} {
		if _, _, err := Decode([]byte(raw), base); err == nil {
			t.Fatalf("accepted invalid or per-call rate: %s", raw)
		}
	}
}

func TestDecodeCCTQTieredExprUsesRatesInsteadOfQuotaRatio(t *testing.T) {
	base := map[string]ModelPrice{"gpt-5-nano": {Input: .05, Output: .4, CacheRead: .005}}
	raw := `{"data":[{"model_name":"gpt-6.2-astra","model_ratio":37.5,"completion_ratio":2,"quota_type":0,"billing_mode":"tiered_expr","billing_expr":"len < 272000 ? tier(\"base\", p * 8 + c * 40 + cr * 0.4 + cc * 10) : tier(\"long\", p * 16 + c * 60 + cr * 0.8 + cc * 20)"}]}`
	got, changes, err := Decode([]byte(raw), map[string]ModelPrice{"gpt-6.2-astra": base["gpt-5-nano"]})
	if err != nil {
		t.Fatal(err)
	}
	if !got.RequiresRechargeRate {
		t.Fatal("tiered billing did not require a provider account factor")
	}
	if got.ModelMultipliers["gpt-6.2-astra"] != 160 || got.OutputMultipliers["gpt-6.2-astra"] != 100 || got.CacheReadMultipliers["gpt-6.2-astra"] != 80 || got.CacheWriteMultipliers["gpt-6.2-astra"] != 200 {
		t.Fatalf("tiered rates were not converted from the billing expression: %#v", got)
	}
	if len(changes) != 1 || changes[0].After != 160 || changes[0].OutputAfter != 100 || changes[0].CacheWriteAfter != 200 {
		t.Fatalf("tiered changes: %#v", changes)
	}
}
