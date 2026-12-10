package main

import (
	"bytes"
	"encoding/json"
	"gopkg.in/yaml.v3"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestImportChangesCostRoutingAndMetersBothResponseTypes(t *testing.T) {
	const usage = `{"prompt_tokens":100,"completion_tokens":20,"prompt_tokens_details":{"cached_tokens":50}}`
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Stream bool }
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		if req.Stream {
			w.Header().Set("Content-Type", "text/event-stream")
			io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: {\"choices\":[],\"usage\":"+usage+"}\n\ndata: [DONE]\n\n")
			return
		}
		io.WriteString(w, `{"choices":[{"message":{"content":"ok"}}],"usage":`+usage+`}`)
	}))
	defer upstream.Close()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(filepath.Join(dir, "pricing.yaml"), []byte("models:\n  m: {input_usd: 2, output_usd: 8}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	p := Provider{Name: "base", Protocol: "openai", BaseURL: upstream.URL, Priority: 20, Models: map[string]string{"m": "m"}, RechargeRate: 2}
	discount := p
	discount.Name = "discount"
	discount.Priority = 1
	discount.RechargeRate = 3
	g := testGateway(t, p, discount)
	g.cfg.Routing.DefaultStrategy = "cost_first"
	if err := yaml.Unmarshal([]byte("pricing: {base_file: ./pricing.yaml}"), &g.cfg); err != nil {
		t.Fatal(err)
	}
	cfg, err := yaml.Marshal(g.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, cfg, 0600); err != nil {
		t.Fatal(err)
	}
	if err = g.initPricing(path); err != nil {
		t.Fatal(err)
	}
	send := func(stream bool, session string) record {
		t.Helper()
		b, _ := json.Marshal(map[string]any{"model": "m", "stream": stream})
		r := httptest.NewRequest("POST", "/v1/chat/completions", bytes.NewReader(b))
		r.Header.Set("X-Session-Id", session)
		w := httptest.NewRecorder()
		g.proxy(w, r)
		if w.Code != 200 {
			t.Fatal(w.Body.String())
		}
		return g.logs[g.index-1]
	}
	if got := send(false, "before"); got.Channel != "base" {
		t.Fatal(got)
	}
	raw := `{"data":[{"model_name":"m","model_ratio":0.25,"completion_ratio":4,"quota_type":0}]}`
	for _, confirm := range []bool{false, true} {
		b, _ := json.Marshal(map[string]any{"provider": "discount", "raw_json": raw, "confirm": confirm})
		w := httptest.NewRecorder()
		g.importPricing(w, httptest.NewRequest("POST", "/api/pricing/import", bytes.NewReader(b)))
		if w.Code != 200 {
			t.Fatal(w.Body.String())
		}
		if !confirm {
			if got := send(false, "preview"); got.Channel != "base" {
				t.Fatal("preview modified live pricing", got)
			}
		}
	}
	// One API uses USD 2 per million input tokens at model_ratio=1.
	for _, stream := range []bool{false, true} {
		got := send(stream, "after")
		if got.Channel != "discount" || got.Cost == nil || math.Abs(*got.Cost-0.0002025) > 1e-10 {
			t.Fatalf("stream=%v channel=%s cost=%v", stream, got.Channel, got.Cost)
		}
	}
	w := httptest.NewRecorder()
	g.status(w, httptest.NewRequest("GET", "/api/status", nil))
	var rows map[string][]entry
	if err = json.Unmarshal(w.Body.Bytes(), &rows); err != nil {
		t.Fatal(err)
	}
	for _, row := range rows["m"] {
		if row.Channel == "discount" && (row.Price == nil || math.Abs(*row.Price-2.625) > 1e-10) {
			t.Fatal(row)
		}
	}
	w = httptest.NewRecorder()
	g.getLogs(w, httptest.NewRequest("GET", "/api/logs", nil))
	if !strings.Contains(w.Body.String(), "estimated_cost_cny") {
		t.Fatal(w.Body.String())
	}
}
