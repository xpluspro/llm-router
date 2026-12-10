package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"time"

	"llm-router/internal/observation"
	"llm-router/internal/pricing"

	"gopkg.in/yaml.v3"
)

type pricingState struct {
	pricingMu   sync.RWMutex
	pricing     pricing.Config
	pricingPath string
	configPath  string
}

func (g *gateway) initPricing(configPath string) error {
	c := pricing.Normalize(g.cfg.Pricing)
	if c.BaseFile == "" {
		c.BaseFile = "pricing.yaml"
	}
	path := c.BaseFile
	if !filepath.IsAbs(path) {
		path = filepath.Join(filepath.Dir(configPath), path)
	}
	if b, err := os.ReadFile(path); err == nil && len(bytes.TrimSpace(b)) > 0 {
		var disk pricing.Config
		if err := yaml.Unmarshal(b, &disk); err != nil {
			return fmt.Errorf("pricing config: %w", err)
		}
		if len(disk.Models) > 0 {
			c.Models = disk.Models
		}
		if disk.InputWeight != 0 || disk.OutputWeight != 0 {
			c.InputWeight = disk.InputWeight
			c.OutputWeight = disk.OutputWeight
		}
		if len(disk.Providers) > 0 {
			c.Providers = disk.Providers
		}
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if c.InputWeight == 0 && c.OutputWeight == 0 {
		c.InputWeight = .75
		c.OutputWeight = .25
	}
	for _, p := range g.cfg.Providers {
		if m := p.PriceMultiplier; m != nil && (*m < 0 || math.IsNaN(*m) || math.IsInf(*m, 0)) {
			return fmt.Errorf("provider %q has invalid price_multiplier", p.Name)
		}
		base := pricing.ProviderPricing{RechargeRate: p.RechargeRate, ModelMultipliers: p.ModelMultipliers, OutputMultipliers: p.OutputMultipliers}
		c.Providers[p.Name] = mergeProviderPricing(base, c.Providers[p.Name])
	}
	if err := c.Validate(); err != nil {
		return err
	}
	g.pricingMu.Lock()
	g.pricing = pricing.Normalize(c)
	g.pricingPath = path
	g.configPath = configPath
	g.pricingMu.Unlock()
	return nil
}

func mergeProviderPricing(base, override pricing.ProviderPricing) pricing.ProviderPricing {
	merged := pricing.ProviderPricing{RechargeRate: base.RechargeRate, RequiresRechargeRate: base.RequiresRechargeRate || override.RequiresRechargeRate, ModelMultipliers: map[string]float64{}, OutputMultipliers: map[string]float64{}, CacheReadMultipliers: map[string]float64{}, CacheWriteMultipliers: map[string]float64{}}
	if override.RechargeRate != 0 {
		merged.RechargeRate = override.RechargeRate
	}
	for k, v := range base.ModelMultipliers {
		merged.ModelMultipliers[k] = v
	}
	for k, v := range base.OutputMultipliers {
		merged.OutputMultipliers[k] = v
	}
	for k, v := range base.CacheReadMultipliers {
		merged.CacheReadMultipliers[k] = v
	}
	for k, v := range base.CacheWriteMultipliers {
		merged.CacheWriteMultipliers[k] = v
	}
	for k, v := range override.ModelMultipliers {
		merged.ModelMultipliers[k] = v
	}
	for k, v := range override.OutputMultipliers {
		merged.OutputMultipliers[k] = v
	}
	for k, v := range override.CacheReadMultipliers {
		merged.CacheReadMultipliers[k] = v
	}
	for k, v := range override.CacheWriteMultipliers {
		merged.CacheWriteMultipliers[k] = v
	}
	return merged
}


func effectiveRate(c pricing.Config, model string, p Provider) (pricing.ModelPrice, float64, bool) {
	r, ok := c.Models[model]
	if !ok {
		r, ok = c.Models[p.Models[model]]
	}
	if !ok {
		return r, 0, false
	}
	pp := c.Providers[p.Name]
	recharge := pp.RechargeRate
	if recharge == 0 {
		recharge = p.RechargeRate
	}
	if recharge == 0 && pp.RequiresRechargeRate {
		return r, 0, false
	}
	if recharge == 0 {
		recharge = c.USDToCNY
	}
	if p.PriceMultiplier != nil {
		recharge *= *p.PriceMultiplier
	}
	m, ok := pp.ModelMultipliers[model]
	if !ok {
		m, ok = p.ModelMultipliers[model]
	}
	if !ok {
		m = 1
	}
	o, ok := pp.OutputMultipliers[model]
	if !ok {
		o, ok = p.OutputMultipliers[model]
	}
	if !ok {
		o = m
	}
	cacheRead, ok := pp.CacheReadMultipliers[model]
	if !ok {
		cacheRead = m
	}
	cacheWrite, ok := pp.CacheWriteMultipliers[model]
	if !ok {
		cacheWrite = m
	}
	cacheWriteBase := r.CacheWrite
	if cacheWriteBase == 0 {
		cacheWriteBase = r.Input
	}
	r.Input *= m
	r.CacheRead *= cacheRead
	r.CacheWrite = cacheWriteBase * cacheWrite
	r.Output *= o
	return r, recharge, true
}

func (g *gateway) quote(model string, p Provider) *float64 {
	g.pricingMu.RLock()
	c := g.pricing
	g.pricingMu.RUnlock()
	r, recharge, ok := effectiveRate(c, model, p)
	if !ok {
		return nil
	}
	x := (r.Input*c.InputWeight + r.Output*c.OutputWeight) * recharge
	return &x
}

func (g *gateway) estimate(model string, p Provider, s observation.Sample) *float64 {
	input, output, cached, created, ok := s.BilledUsage()
	if !ok {
		return nil
	}
	g.pricingMu.RLock()
	c := g.pricing
	g.pricingMu.RUnlock()
	r, recharge, ok := effectiveRate(c, model, p)
	if !ok {
		return nil
	}
	if p.Protocol == "openai" {
		input -= cached
		if input < 0 {
			input = 0
		}
	}
	cost := input*r.Input + output*r.Output
	if cached > 0 && r.CacheRead > 0 {
		cost += cached * r.CacheRead
	}
	if created > 0 {
		writeRate := r.CacheWrite
		if writeRate == 0 {
			writeRate = r.Input
		}
		cost += created * writeRate
	}
	cost = cost * recharge / 1e6
	return &cost
}

type pricingImportRequest struct {
	Provider  string          `json:"provider"`
	SourceURL string          `json:"source_url"`
	RawJSON   json.RawMessage `json:"raw_json"`
	Confirm   bool            `json:"confirm"`
}

func (g *gateway) importPricing(w http.ResponseWriter, r *http.Request) {
	if !g.authorizedAdmin(w, r) {
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", 405)
		return
	}
	var q pricingImportRequest
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 2<<20)).Decode(&q) != nil {
		http.Error(w, "invalid JSON", 400)
		return
	}
	var p Provider
	for _, candidate := range g.cfg.Providers {
		if candidate.Name == q.Provider {
			p = candidate
			break
		}
	}
	if p.Name == "" {
		http.Error(w, "unknown provider", 404)
		return
	}
	raw := []byte(q.RawJSON)
	if len(raw) > 0 && bytes.HasPrefix(bytes.TrimSpace(raw), []byte(`"`)) {
		var text string
		if json.Unmarshal(raw, &text) == nil {
			raw = []byte(text)
		}
	}
	if len(raw) == 0 && q.SourceURL != "" {
		var err error
		raw, err = g.fetchPricing(r.Context(), p, q.SourceURL)
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		http.Error(w, "source_url or raw_json required", 400)
		return
	}
	g.pricingMu.RLock()
	base := make(map[string]pricing.ModelPrice, len(p.Models)*2)
	upstreamToLogical := map[string][]string{}
	for logical, upstream := range p.Models {
		if price, ok := g.pricing.Models[logical]; ok {
			base[logical] = price
			base[upstream] = price
			upstreamToLogical[upstream] = append(upstreamToLogical[upstream], logical)
		}
	}
	g.pricingMu.RUnlock()
	imported, _, err := pricing.Decode(raw, base)
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	mappedM := map[string]float64{}
	mappedO := map[string]float64{}
	mappedCache := map[string]float64{}
	for model, v := range imported.ModelMultipliers {
		if names := upstreamToLogical[model]; len(names) > 0 {
			for _, name := range names {
				mappedM[name] = v
			}
		} else {
			mappedM[model] = v
		}
	}
	for model, v := range imported.OutputMultipliers {
		if names := upstreamToLogical[model]; len(names) > 0 {
			for _, name := range names {
				mappedO[name] = v
			}
		} else {
			mappedO[model] = v
		}
	}
	mappedWrite := map[string]float64{}
	for model, v := range imported.CacheReadMultipliers {
		if names := upstreamToLogical[model]; len(names) > 0 {
			for _, name := range names {
				mappedCache[name] = v
			}
		} else {
			mappedCache[model] = v
		}
	}
	for model, v := range imported.CacheWriteMultipliers {
		if names := upstreamToLogical[model]; len(names) > 0 {
			for _, name := range names {
				mappedWrite[name] = v
			}
		} else {
			mappedWrite[model] = v
		}
	}
	imported.ModelMultipliers = mappedM
	imported.OutputMultipliers = mappedO
	imported.CacheReadMultipliers = mappedCache
	imported.CacheWriteMultipliers = mappedWrite
	baseProvider := pricing.ProviderPricing{RechargeRate: p.RechargeRate, ModelMultipliers: p.ModelMultipliers, OutputMultipliers: p.OutputMultipliers}

	g.pricingMu.Lock()
	old := mergeProviderPricing(baseProvider, g.pricing.Providers[q.Provider])
	merged := mergeProviderPricing(old, imported)
	changes := pricing.Changes(old, merged)
	if !q.Confirm {
		g.pricingMu.Unlock()
		jsonResponse(w, 200, map[string]any{"changes": changes, "raw_json": json.RawMessage(raw)})
		return
	}
	next := pricing.Normalize(g.pricing)
	next.Providers[q.Provider] = merged
	err = g.persistProviderConfig(q.Provider, merged)
	if err == nil {
		g.pricing = next
	}
	g.pricingMu.Unlock()
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	for model := range imported.ModelMultipliers {
		g.events.Publish(map[string]any{"type": "update", "model": model, "channel": p.Name, "strategy": g.resolveStrategy(model, "", ""), "effective_cost_cny": g.quote(model, p)})
	}
	jsonResponse(w, 200, map[string]any{"ok": true, "changes": changes, "raw_json": json.RawMessage(raw)})
}

func (g *gateway) fetchPricing(parent context.Context, p Provider, rawURL string) ([]byte, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("invalid source_url")
	}
	base, err := url.Parse(p.BaseURL)
	if err != nil || u.Scheme != base.Scheme || u.Host != base.Host || u.User != nil || u.Fragment != "" {
		return nil, fmt.Errorf("source_url must use provider origin")
	}
	client := g.client
	if client == nil {
		client = http.DefaultClient
	}
	hc := *client
	hc.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		req.Header.Del("Authorization")
		req.Header.Del("Cookie")
		return http.ErrUseLastResponse
	}
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	if p.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+p.APIKey)
	}
	resp, err := hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("pricing source returned HTTP %d", resp.StatusCode)
	}
	return io.ReadAll(io.LimitReader(resp.Body, 4<<20))
}

func (g *gateway) persistProviderConfig(name string, p pricing.ProviderPricing) error {
	unlock, err := lockConfig(g.configPath)
	if err != nil {
		return err
	}
	defer unlock()
	b, err := os.ReadFile(g.configPath)
	if err != nil {
		return err
	}
	var root yaml.Node
	if err = yaml.Unmarshal(b, &root); err != nil || len(root.Content) == 0 {
		return errors.New("invalid config YAML")
	}
	doc := root.Content[0]
	var providers *yaml.Node
	for i := 0; i+1 < len(doc.Content); i += 2 {
		if doc.Content[i].Value == "providers" {
			providers = doc.Content[i+1]
			break
		}
	}
	if providers == nil || providers.Kind != yaml.SequenceNode {
		return errors.New("providers not found")
	}
	for _, item := range providers.Content {
		if item.Kind != yaml.MappingNode {
			continue
		}
		got := false
		for i := 0; i+1 < len(item.Content); i += 2 {
			if item.Content[i].Value == "name" && item.Content[i+1].Value == name {
				got = true
			}
		}
		if !got {
			continue
		}
		setYAMLMap(item, "model_multipliers", p.ModelMultipliers)
		setYAMLMap(item, "output_multipliers", p.OutputMultipliers)
		setProviderCacheMultipliers(doc, name, p.CacheReadMultipliers, p.CacheWriteMultipliers, p.RequiresRechargeRate)
		out, err := yaml.Marshal(&root)
		if err != nil {
			return err
		}
		return atomicConfigWrite(g.configPath, out)
	}
	return fmt.Errorf("provider %q not found", name)
}
func setYAMLFloat(m *yaml.Node, key string, v float64) {
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			m.Content[i+1].Value = fmt.Sprintf("%g", v)
			m.Content[i+1].Tag = "!!float"
			return
		}
	}
	m.Content = append(m.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!float", Value: fmt.Sprintf("%g", v)})
}

func setYAMLBool(m *yaml.Node, key string, value bool) {
	text := "false"
	if value {
		text = "true"
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			m.Content[i+1].Value = text
			m.Content[i+1].Tag = "!!bool"
			return
		}
	}
	m.Content = append(m.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!bool", Value: text})
}
func setYAMLMap(m *yaml.Node, key string, vals map[string]float64) {
	var n *yaml.Node
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			n = m.Content[i+1]
		}
	}
	if n == nil {
		n = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		m.Content = append(m.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, n)
	}
	n.Kind = yaml.MappingNode
	for k, v := range vals {
		setYAMLFloat(n, k, v)
	}
}


	func setProviderCacheMultipliers(doc *yaml.Node, name string, read, write map[string]float64, requiresRate bool) {
	var section *yaml.Node
	for i := 0; i+1 < len(doc.Content); i += 2 {
		if doc.Content[i].Value == "pricing" {
			section = doc.Content[i+1]
			break
		}
	}
	if section == nil {
		section = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		doc.Content = append(doc.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "pricing"}, section)
	}
	var providers *yaml.Node
	for i := 0; i+1 < len(section.Content); i += 2 {
		if section.Content[i].Value == "providers" {
			providers = section.Content[i+1]
			break
		}
	}
	if providers == nil {
		providers = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		section.Content = append(section.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "providers"}, providers)
	}
	var provider *yaml.Node
	for i := 0; i+1 < len(providers.Content); i += 2 {
		if providers.Content[i].Value == name {
			provider = providers.Content[i+1]
			break
		}
	}
	if provider == nil {
		provider = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		providers.Content = append(providers.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: name}, provider)
	}
	setYAMLMap(provider, "cache_read_multipliers", read)
	setYAMLMap(provider, "cache_write_multipliers", write)
	setYAMLBool(provider, "requires_recharge_rate", requiresRate)
}
func atomicConfigWrite(path string, b []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".pricing-config-*.tmp")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name)
	mode := os.FileMode(0600)
	if info, statErr := os.Stat(path); statErr == nil {
		mode = info.Mode().Perm()
	}
	if err = tmp.Chmod(mode); err == nil {
		_, err = tmp.Write(b)
	}
	if err == nil {
		err = tmp.Sync()
	}
	if e := tmp.Close(); err == nil {
		err = e
	}
	if err != nil {
		return err
	}
	return os.Rename(name, path)
}
