package main

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"llm-router/internal/observation"
	"llm-router/internal/pricing"
)

func TestPricingImportPreviewAndConfirmedYAMLPreservesSecrets(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	source := "server:\n  api_key: \"${ROUTER_KEY}\"\nproviders:\n  - name: vendor\n    api_key: \"${VENDOR_KEY}\"\n    base_url: https://vendor.test/v1\n    protocol: openai\n    recharge_rate: 7\n    models:\n      logical: upstream\n"
	if err := os.WriteFile(cfgPath, []byte(source), 0600); err != nil {
		t.Fatal(err)
	}
	cfg := Config{Providers: []Provider{{Name: "vendor", Protocol: "openai", BaseURL: "https://vendor.test/v1", APIKey: "secret", RechargeRate: 7, ModelMultipliers: map[string]float64{"logical": 1, "untouched": 2}, Models: map[string]string{"logical": "upstream"}}}}
	g := &gateway{cfg: cfg}
	pricePath := filepath.Join(dir, "pricing.yaml")
	if err := os.WriteFile(pricePath, []byte("models:\n  logical:\n    input_usd: 10\n    output_usd: 20\n"), 0600); err != nil {
		t.Fatal(err)
	}
	g.cfg.Pricing = pricing.Config{BaseFile: "pricing.yaml"}
	if err := g.initPricing(cfgPath); err != nil {
		t.Fatal(err)
	}
	invoke := func(confirm bool) *httptest.ResponseRecorder {
		b, _ := json.Marshal(map[string]any{"provider": "vendor", "confirm": confirm, "raw_json": `{"data":[{"model":"upstream","model_ratio":2,"completion_ratio":3}]}`})
		r := httptest.NewRequest(http.MethodPost, "/api/pricing/import", strings.NewReader(string(b)))
		w := httptest.NewRecorder()
		g.importPricing(w, r)
		return w
	}
	preview := invoke(false)
	if preview.Code != 200 || !strings.Contains(preview.Body.String(), `"raw_json"`) {
		t.Fatalf("preview: %d %s", preview.Code, preview.Body.String())
	}
	var response struct {
		Changes []pricing.Change `json:"changes"`
	}
	if err := json.Unmarshal(preview.Body.Bytes(), &response); err != nil || len(response.Changes) != 1 {
		t.Fatalf("preview differences: %s, %v", preview.Body.String(), err)
	}
	if g.cfg.Providers[0].ModelMultipliers["logical"] != 1 || g.pricing.Providers["vendor"].ModelMultipliers["logical"] != 1 {
		t.Fatal("preview mutated configuration or runtime snapshot")
	}
	if unchanged, err := os.ReadFile(cfgPath); err != nil || string(unchanged) != source {
		t.Fatal("preview changed config file")
	}
	if w := invoke(true); w.Code != 200 {
		t.Fatalf("confirm: %d %s", w.Code, w.Body.String())
	}
	saved, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	text := string(saved)
	for _, secret := range []string{`${ROUTER_KEY}`, `${VENDOR_KEY}`} {
		if !strings.Contains(text, secret) {
			t.Fatalf("lost secret placeholder %q: %s", secret, text)
		}
	}
	if !strings.Contains(text, "model_multipliers:") || !strings.Contains(text, "output_multipliers:") {
		t.Fatalf("ratios missing: %s", text)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 4 {
				if w := invoke(true); w.Code != 200 {
					t.Errorf("concurrent import: %d %s", w.Code, w.Body.String())
				}
			}
		}()
	}
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				q := g.quote("logical", g.cfg.Providers[0])
				if q == nil || math.IsNaN(*q) || *q <= 0 {
					t.Error("invalid concurrent quote")
				}
			}
		}()
	}
	wg.Wait()
	if g.cfg.Providers[0].ModelMultipliers["logical"] != 1 || g.pricing.Providers["vendor"].ModelMultipliers["untouched"] != 2 {
		t.Fatal("import mutated startup configuration or removed unrelated model")
	}
}

func TestPricingURLRequiresSameOriginAndStopsRedirect(t *testing.T) {
	redirected := false
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { redirected = true }))
	defer other.Close()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, other.URL, http.StatusFound) }))
	defer origin.Close()
	g := &gateway{client: http.DefaultClient}
	if _, err := g.fetchPricing(context.Background(), Provider{BaseURL: origin.URL, APIKey: "secret"}, origin.URL+"/prices"); err == nil {
		t.Fatal("redirect response should not be accepted")
	}
	if redirected {
		t.Fatal("followed redirect")
	}
	if _, err := g.fetchPricing(context.Background(), Provider{BaseURL: origin.URL}, other.URL); err == nil {
		t.Fatal("accepted cross-origin URL")
	}
}

func TestPricingBillsProtocolCacheUsageAndUnknownRates(t *testing.T) {
	g := &gateway{pricingState: pricingState{pricing: pricing.Normalize(pricing.Config{Models: map[string]pricing.ModelPrice{"m": {Input: 10, Output: 20}}})}}
	for _, tc := range []struct{ protocol, body string }{
		{"openai", `{"usage":{"prompt_tokens":100,"completion_tokens":20,"prompt_tokens_details":{"cached_tokens":50}}}`},
		{"anthropic", `{"usage":{"input_tokens":50,"output_tokens":20,"cache_read_input_tokens":50}}`},
	} {
		t.Run(tc.protocol, func(t *testing.T) {
			var s observation.Sample
			s.Add([]byte(tc.body))
			p := Provider{Protocol: tc.protocol, RechargeRate: 7}
			cost := g.estimate("m", p, s)
			if cost == nil || math.Abs(*cost-.00665) > 1e-12 {
				t.Fatalf("cached cost: %v", cost)
			}
		})
	}
	if q := g.quote("m", Provider{}); q == nil || math.Abs(*q-90) > 1e-12 {
		t.Fatal("expected standard price converted with shared exchange rate")
	}
	if g.estimate("m", Provider{RechargeRate: 7}, observation.Sample{}) != nil {
		t.Fatal("missing usage produced a cost")
	}
}

func TestPricingUsesImportedCCTQTierCacheRate(t *testing.T) {
	c := pricing.Normalize(pricing.Config{
		Models: map[string]pricing.ModelPrice{"m": {Input: .05, Output: .4, CacheRead: .005}},
		Providers: map[string]pricing.ProviderPricing{"cctq": {
			RechargeRate:         .2,
			ModelMultipliers:     map[string]float64{"m": 160},
			OutputMultipliers:    map[string]float64{"m": 100},
			CacheReadMultipliers: map[string]float64{"m": 80},
		}},
	})
	g := &gateway{pricingState: pricingState{pricing: c}}
	var s observation.Sample
	s.Add([]byte(`{"usage":{"prompt_tokens":100,"completion_tokens":20,"prompt_tokens_details":{"cached_tokens":50}}}`))
	cost := g.estimate("m", Provider{Name: "cctq", Protocol: "openai"}, s)
	if cost == nil || math.Abs(*cost-.000244) > 1e-12 {
		t.Fatalf("tiered CCTQ estimate: %v", cost)
	}
}

func TestPricingUsesImportedCCTQTierCacheWriteRate(t *testing.T) {
	c := pricing.Normalize(pricing.Config{
		Models: map[string]pricing.ModelPrice{"m": {Input: .05, Output: .4, CacheRead: .005}},
		Providers: map[string]pricing.ProviderPricing{"cctq": {
			RechargeRate:          .2,
			ModelMultipliers:      map[string]float64{"m": 160},
			OutputMultipliers:     map[string]float64{"m": 100},
			CacheReadMultipliers:  map[string]float64{"m": 80},
			CacheWriteMultipliers: map[string]float64{"m": 200},
		}},
	})
	g := &gateway{pricingState: pricingState{pricing: c}}
	var s observation.Sample
	s.Add([]byte(`{"usage":{"input_tokens":100,"output_tokens":20,"cache_read_input_tokens":50,"cache_creation_input_tokens":10}}`))
	cost := g.estimate("m", Provider{Name: "cctq", Protocol: "anthropic"}, s)
	if cost == nil || math.Abs(*cost-.000344) > 1e-12 {
		t.Fatalf("tiered CCTQ cache creation estimate: %v", cost)
	}
}

func TestPricingDoesNotGuessTieredAccountRecharge(t *testing.T) {
	g := &gateway{pricingState: pricingState{pricing: pricing.Normalize(pricing.Config{
		USDToCNY: 7.2,
		Models:   map[string]pricing.ModelPrice{"m": {Input: .05, Output: .4}},
		Providers: map[string]pricing.ProviderPricing{"cctq": {
			RequiresRechargeRate: true,
			ModelMultipliers:     map[string]float64{"m": 160},
			OutputMultipliers:    map[string]float64{"m": 100},
		}},
	})}}
	var s observation.Sample
	s.Add([]byte(`{"usage":{"prompt_tokens":100,"completion_tokens":20}}`))
	if g.quote("m", Provider{Name: "cctq"}) != nil || g.estimate("m", Provider{Name: "cctq", Protocol: "openai"}, s) != nil {
		t.Fatal("tiered CCTQ pricing borrowed the shared exchange rate")
	}
}
