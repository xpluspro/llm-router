package main

import (
	"errors"
	"fmt"
	"llm-router/internal/pricing"
	"time"
)

type Config struct {
	Pricing pricing.Config `yaml:"pricing"`
	Server  struct {
		Listen string `yaml:"listen"`
		APIKey string `yaml:"api_key"`
	} `yaml:"server"`
	Routing struct {
		ConnectHeaderTimeout       time.Duration     `yaml:"connect_header_timeout"`
		FirstTokenTimeoutStandard  time.Duration     `yaml:"first_token_timeout_standard"`
		FirstTokenTimeoutReasoning time.Duration     `yaml:"first_token_timeout_reasoning"`
		HedgeDelay                 time.Duration     `yaml:"hedge_delay"`
		HedgeMaxInputTokens        int               `yaml:"hedge_max_input_tokens"`
		TPSMinSampleTokens         int               `yaml:"tps_min_sample_tokens"`
		TPSMinDecodeSeconds        time.Duration     `yaml:"tps_min_decode_seconds"`
		TTFTMaxInputTokens         int               `yaml:"ttft_max_input_tokens"`
		HysteresisRatio            float64           `yaml:"hysteresis_ratio"`
		CacheStickyProtectTokens   int               `yaml:"cache_sticky_protect_tokens"`
		StickySessionTTL           time.Duration     `yaml:"sticky_session_ttl"`
		ProbeIntervalRequests      int               `yaml:"probe_interval_requests"`
		MetricIdleDecayAfter       time.Duration     `yaml:"metric_idle_decay_after"`
		PriorTTFT                  float64           `yaml:"prior_ttft"`
		PriorTPS                   float64           `yaml:"prior_tps"`
		ReasoningModels            []string          `yaml:"reasoning_models"`
		TTFT                       int               `yaml:"ttft_timeout_sec"`
		DefaultStrategy            string            `yaml:"default_strategy"`
		ModelStrategies            map[string]string `yaml:"model_strategies"`
		Probing                    probeConfig       `yaml:"probing"`
		StreamIdleTimeout          int               `yaml:"stream_idle_timeout_sec"`
		Retries                    int               `yaml:"max_retries"`
		StickyTTL                  int               `yaml:"sticky_ttl_min"`
		MinTPS                     float64           `yaml:"min_tps_threshold"`
		Circuit                    struct {
			Threshold int `yaml:"failure_threshold"`
			Cooldown  int `yaml:"base_cooldown_sec"`
		} `yaml:"circuit_breaker"`
	} `yaml:"routing"`
	Providers []Provider `yaml:"providers"`
}

type Provider struct {
	PriceMultiplier   *float64                 `yaml:"price_multiplier,omitempty"`
	RechargeRate      float64                  `yaml:"recharge_rate"`
	ModelMultipliers  map[string]float64       `yaml:"model_multipliers"`
	OutputMultipliers map[string]float64       `yaml:"output_multipliers"`
	ActiveHealthProbe *bool                    `yaml:"active_health_probe"`
	Name              string                   `yaml:"name"`
	Protocol          string                   `yaml:"protocol"`
	BaseURL           string                   `yaml:"base_url"`
	APIKey            string                   `yaml:"api_key"`
	Priority          int                      `yaml:"priority"`
	TTFT              *int                     `yaml:"ttft_timeout_sec"`
	StreamIdleTimeout *int                     `yaml:"stream_idle_timeout_sec"`
	Models            map[string]string        `yaml:"models"`
	ModelOverrides    map[string]ModelOverride `yaml:"model_overrides"`
}
type ModelOverride struct {
	TTFT              *int `yaml:"ttft_timeout_sec"`
	StreamIdleTimeout *int `yaml:"stream_idle_timeout_sec"`
}

func (c *Config) defaults() {
	c.setPolicyDefaults()
	if c.Routing.DefaultStrategy == "" {
		c.Routing.DefaultStrategy = "adaptive"
	}
	if c.Server.Listen == "" {
		c.Server.Listen = "127.0.0.1:8080"
	}
	if c.Routing.TTFT <= 0 {
		c.Routing.TTFT = 60
	}
	if c.Routing.StreamIdleTimeout <= 0 {
		c.Routing.StreamIdleTimeout = 60
	}
	if c.Routing.Retries < 0 {
		c.Routing.Retries = 0
	}
	if c.Routing.StickyTTL <= 0 {
		c.Routing.StickyTTL = int(c.Routing.StickySessionTTL.Minutes())
	}
	if c.Routing.Circuit.Threshold <= 0 {
		c.Routing.Circuit.Threshold = 2
	}
	if c.Routing.Circuit.Cooldown <= 0 {
		c.Routing.Circuit.Cooldown = 60
	}
}
func (c Config) validate() error {
	if err := c.validatePolicy(); err != nil {
		return err
	}
	if err := c.validateStrategies(); err != nil {
		return err
	}
	if len(c.Providers) == 0 {
		return errors.New("at least one provider is required")
	}
	seen := map[string]bool{}
	for _, p := range c.Providers {
		if p.Name == "" || p.BaseURL == "" || len(p.Models) == 0 {
			return fmt.Errorf("provider requires name, base_url, and models")
		}
		if seen[p.Name] {
			return fmt.Errorf("duplicate provider %q", p.Name)
		}
		seen[p.Name] = true
		if p.Protocol != "openai" && p.Protocol != "anthropic" {
			return fmt.Errorf("provider %s has unsupported protocol", p.Name)
		}
		if p.TTFT != nil && *p.TTFT <= 0 {
			return fmt.Errorf("provider %s ttft_timeout_sec must be positive", p.Name)
		}
		if p.StreamIdleTimeout != nil && *p.StreamIdleTimeout <= 0 {
			return fmt.Errorf("provider %s stream_idle_timeout_sec must be positive", p.Name)
		}
		for model, override := range p.ModelOverrides {
			if _, ok := p.Models[model]; !ok {
				return fmt.Errorf("provider %s timeout override references unknown model %q", p.Name, model)
			}
			if override.TTFT != nil && *override.TTFT <= 0 {
				return fmt.Errorf("provider %s model %s ttft_timeout_sec must be positive", p.Name, model)
			}
			if override.StreamIdleTimeout != nil && *override.StreamIdleTimeout <= 0 {
				return fmt.Errorf("provider %s model %s stream_idle_timeout_sec must be positive", p.Name, model)
			}
		}
	}
	return nil
}

func (g *gateway) timeouts(p Provider, model string) (time.Duration, time.Duration) {
	ttft := g.cfg.Routing.TTFT
	idle := g.cfg.Routing.StreamIdleTimeout
	if p.TTFT != nil {
		ttft = *p.TTFT
	}
	if p.StreamIdleTimeout != nil {
		idle = *p.StreamIdleTimeout
	}
	if override, ok := p.ModelOverrides[model]; ok {
		if override.TTFT != nil {
			ttft = *override.TTFT
		}
		if override.StreamIdleTimeout != nil {
			idle = *override.StreamIdleTimeout
		}
	}
	return time.Duration(ttft) * time.Second, time.Duration(idle) * time.Second
}
