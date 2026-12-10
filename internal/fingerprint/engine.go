// Package fingerprint provides active provider fingerprinting based on prompt token counts and one-token response distributions.
package fingerprint

import (
	"context"
	"errors"
	"fmt"
	"gopkg.in/yaml.v3"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type Config struct {
	Enabled                 bool     `yaml:"enabled" json:"enabled"`
	OnlyWhenActive          bool     `yaml:"only_when_active" json:"only_when_active"`
	BaselineFile            string   `yaml:"baseline_file" json:"baseline_file"`
	IntervalMin             int      `yaml:"interval_min" json:"interval_min"`
	OnDegraded              string   `yaml:"on_degraded" json:"on_degraded"`
	AnomalyTTFTDropRatio    float64  `yaml:"anomaly_ttft_drop_ratio" json:"anomaly_ttft_drop_ratio"`
	TokenizerRepeats        int      `yaml:"tokenizer_repeats" json:"tokenizer_repeats"`
	DistSampleCount         int      `yaml:"dist_sample_count" json:"dist_sample_count"`
	JSThreshold             float64  `yaml:"js_threshold" json:"js_threshold"`
	TokenizerProbe          string   `yaml:"tokenizer_probe" json:"tokenizer_probe"`
	DistProbe               string   `yaml:"dist_probe" json:"dist_probe"`
	Repeats                 int      `yaml:"repeats,omitempty" json:"repeats,omitempty"`
	Concurrency             int      `yaml:"concurrency,omitempty" json:"concurrency,omitempty"`
	MaxConcurrent           int      `yaml:"max_concurrent,omitempty" json:"max_concurrent,omitempty"`
	TimeoutSec              int      `yaml:"timeout_sec,omitempty" json:"timeout_sec,omitempty"`
	Prompts                 []string `yaml:"prompts,omitempty" json:"prompts,omitempty"`
	SamplePrompts           []string `yaml:"sample_prompts,omitempty" json:"sample_prompts,omitempty"`
	Prompt                  string   `yaml:"prompt,omitempty" json:"prompt,omitempty"`
	AnomalyJSDThreshold     float64  `yaml:"anomaly_jsd_threshold,omitempty" json:"anomaly_jsd_threshold,omitempty"`
	JSDThreshold            float64  `yaml:"jsd_threshold,omitempty" json:"jsd_threshold,omitempty"`
	AnomalyTokenizerDelta   int      `yaml:"anomaly_tokenizer_delta,omitempty" json:"anomaly_tokenizer_delta,omitempty"`
	TokenizerDeltaTolerance int      `yaml:"tokenizer_delta_tolerance,omitempty" json:"tokenizer_delta_tolerance,omitempty"`
}

const defaultTokenizerProbe = "Hello世界🚀const x = (a, b) => a ** b; 𠮷野家"
const defaultDistProbe = "只输出一个1到100之间的整数，不要输出任何其他字符。"

func Defaults() Config {
	return Config{Enabled: true, OnlyWhenActive: true, BaselineFile: "./baselines.yaml", IntervalMin: 180, OnDegraded: "quarantine", AnomalyTTFTDropRatio: 0.5, TokenizerRepeats: 3, DistSampleCount: 20, JSThreshold: 0.20, TokenizerProbe: defaultTokenizerProbe, DistProbe: defaultDistProbe, Concurrency: 4, TimeoutSec: 30}
}

func (c Config) Validate() error {
	if c.IntervalMin < 0 {
		return errors.New("interval_min must not be negative")
	}
	if c.AnomalyTTFTDropRatio < 0 || c.AnomalyTTFTDropRatio > 1 {
		return errors.New("anomaly_ttft_drop_ratio must be between 0 and 1")
	}
	if c.JSThreshold < 0 || c.JSThreshold > 1 || c.AnomalyJSDThreshold < 0 || c.AnomalyJSDThreshold > 1 {
		return errors.New("js threshold must be between 0 and 1")
	}
	if c.TokenizerRepeats < 0 || c.DistSampleCount < 0 || c.Repeats < 0 {
		return errors.New("sample counts must not be negative")
	}
	if c.Concurrency < 0 || c.MaxConcurrent < 0 || c.TimeoutSec < 0 {
		return errors.New("concurrency and timeout settings must not be negative")
	}
	if c.AnomalyTokenizerDelta < 0 || c.TokenizerDeltaTolerance < 0 {
		return errors.New("tokenizer delta tolerances must not be negative")
	}
	switch strings.ToLower(strings.TrimSpace(c.OnDegraded)) {
	case "", "quarantine", "demote", "warn_only":
	default:
		return fmt.Errorf("unsupported on_degraded action %q", c.OnDegraded)
	}
	return nil
}

func (c Config) normalized() (Config, error) {
	d := Defaults()
	if c.TokenizerRepeats == 0 {
		if c.Repeats > 0 {
			c.TokenizerRepeats = c.Repeats
		} else {
			c.TokenizerRepeats = d.TokenizerRepeats
		}
	}
	if c.DistSampleCount == 0 {
		if len(c.Prompts) > 0 {
			c.DistSampleCount = len(c.Prompts)
		} else {
			c.DistSampleCount = d.DistSampleCount
		}
	}
	if c.Concurrency == 0 {
		c.Concurrency = c.MaxConcurrent
	}
	if c.Concurrency == 0 {
		c.Concurrency = d.Concurrency
	}
	if c.MaxConcurrent == 0 {
		c.MaxConcurrent = c.Concurrency
	}
	if c.TimeoutSec == 0 {
		c.TimeoutSec = d.TimeoutSec
	}
	if c.JSThreshold == 0 {
		if c.JSDThreshold != 0 {
			c.JSThreshold = c.JSDThreshold
		} else if c.AnomalyJSDThreshold != 0 {
			c.JSThreshold = c.AnomalyJSDThreshold
		} else {
			c.JSThreshold = d.JSThreshold
		}
	}
	if c.TokenizerProbe == "" {
		c.TokenizerProbe = d.TokenizerProbe
	}
	if c.DistProbe == "" {
		if c.Prompt != "" {
			c.DistProbe = c.Prompt
		} else if len(c.SamplePrompts) > 0 {
			c.DistProbe = c.SamplePrompts[0]
		} else {
			c.DistProbe = d.DistProbe
		}
	}
	if c.OnDegraded == "" {
		c.OnDegraded = d.OnDegraded
	}
	if err := c.Validate(); err != nil {
		return Config{}, err
	}
	return c, nil
}

type Result struct {
	Status               string             `json:"fingerprint_status" yaml:"fingerprint_status"`
	Model                string             `json:"model,omitempty" yaml:"model,omitempty"`
	Samples              int                `json:"samples" yaml:"samples"`
	PromptTokens         int                `json:"prompt_tokens" yaml:"prompt_tokens"`
	BaselinePromptTokens int                `json:"baseline_prompt_tokens" yaml:"baseline_prompt_tokens"`
	TokenizerDelta       int                `json:"tokenizer_delta" yaml:"tokenizer_delta"`
	JSDivergence         float64            `json:"js_divergence" yaml:"js_divergence"`
	Distribution         map[string]float64 `json:"distribution" yaml:"distribution"`
	BaselineDistribution map[string]float64 `json:"baseline_distribution" yaml:"baseline_distribution"`
	FailReason           string             `json:"fail_reason,omitempty" yaml:"fail_reason,omitempty"`
	LastFingerprintAt    time.Time          `json:"last_fingerprint_at,omitempty" yaml:"last_fingerprint_at,omitempty"`
}

type baseline struct {
	TokenizerProbe       string             `yaml:"tokenizer_probe,omitempty"`
	ExpectedPromptTokens int                `yaml:"expected_prompt_tokens,omitempty"`
	DistProbe            string             `yaml:"dist_probe,omitempty"`
	PromptTokens         float64            `yaml:"prompt_tokens,omitempty"`
	Distribution         map[string]float64 `yaml:"distribution"`
	UpdatedAt            time.Time          `yaml:"updated_at,omitempty"`
}
type baselineFile struct {
	Version int                 `yaml:"version,omitempty"`
	Models  map[string]baseline `yaml:"models"`
}
type Engine struct {
	cfg       Config
	mu        sync.RWMutex
	baselines map[string]baseline
}

func Open(cfg Config) (*Engine, error) {
	c, err := cfg.normalized()
	if err != nil {
		return nil, err
	}
	e := &Engine{cfg: c, baselines: make(map[string]baseline)}
	if c.BaselineFile == "" {
		return e, nil
	}
	data, err := os.ReadFile(c.BaselineFile)
	if errors.Is(err, os.ErrNotExist) {
		return e, nil
	}
	if err != nil {
		return nil, err
	}
	var f baselineFile
	if err := yaml.Unmarshal(data, &f); err != nil {
		return nil, fmt.Errorf("decode baselines: %w", err)
	}
	if f.Models != nil {
		e.baselines = f.Models
		return e, nil
	}
	var models map[string]baseline
	if err := yaml.Unmarshal(data, &models); err != nil {
		return nil, fmt.Errorf("decode baselines: %w", err)
	}
	e.baselines = models
	return e, nil
}

func (e *Engine) Run(ctx context.Context, model string, calibrate bool, sample func(context.Context, string) (int, string, error)) (Result, error) {
	r := Result{Model: model, Status: "Unknown", Distribution: map[string]float64{}, BaselineDistribution: map[string]float64{}}
	if !e.cfg.Enabled {
		return r, nil
	}
	if sample == nil {
		r.FailReason = "sample function is required"
		return r, errors.New(r.FailReason)
	}
	if err := ctx.Err(); err != nil {
		r.FailReason = err.Error()
		return r, err
	}
	type job struct {
		prompt    string
		tokenizer bool
	}
	total := e.cfg.TokenizerRepeats + e.cfg.DistSampleCount
	if total == 0 {
		r.FailReason = "no samples configured"
		return r, errors.New(r.FailReason)
	}
	jobs := make(chan job)
	type obs struct {
		tokens    int
		output    string
		tokenizer bool
	}
	errs := make(chan error, 1)
	workers := e.cfg.Concurrency
	if workers > total {
		workers = total
	}
	if workers < 1 {
		workers = 1
	}
	observations := make(chan obs, total)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for item := range jobs {
				t, out, err := sample(ctx, item.prompt)
				if err == nil && t <= 0 {
					err = errors.New("sample returned invalid prompt token count")
				}
				if err == nil && !item.tokenizer && strings.TrimSpace(out) == "" {
					err = errors.New("distribution sample returned empty output")
				}
				if err != nil {
					select {
					case errs <- err:
					default:
					}
					continue
				}
				select {
				case observations <- obs{t, strings.TrimSpace(out), item.tokenizer}:
				case <-ctx.Done():
					select {
					case errs <- ctx.Err():
					default:
					}
				}
			}
		}()
	}
	send := func(item job) bool {
		select {
		case jobs <- item:
			return true
		case <-ctx.Done():
			select {
			case errs <- ctx.Err():
			default:
			}
			return false
		}
	}
	for range e.cfg.TokenizerRepeats {
		if !send(job{e.cfg.TokenizerProbe, true}) {
			break
		}
	}
	for range e.cfg.DistSampleCount {
		if !send(job{e.cfg.DistProbe, false}) {
			break
		}
	}
	close(jobs)
	wg.Wait()
	close(observations)
	select {
	case err := <-errs:
		r.FailReason = err.Error()
		return r, err
	default:
	}
	var tokenizer []int
	totalObserved := 0
	for o := range observations {
		totalObserved++
		if o.tokenizer {
			tokenizer = append(tokenizer, o.tokens)
		} else {
			r.Samples++
			r.Distribution[o.output]++
		}
	}
	if len(tokenizer) == 0 || totalObserved == 0 || r.Samples == 0 {
		r.FailReason = "no samples collected"
		return r, errors.New(r.FailReason)
	}
	for _, n := range tokenizer {
		r.PromptTokens += n
	}
	r.PromptTokens = int(math.Round(float64(r.PromptTokens) / float64(len(tokenizer))))
	r.Distribution = probabilities(r.Distribution, r.Samples)
	r.LastFingerprintAt = time.Now().UTC()
	if !tokenizerConsistent(tokenizer) {
		r.Status = "Degraded"
		r.FailReason = "tokenizer probe returned inconsistent prompt token counts"
		if calibrate {
			return r, errors.New(r.FailReason)
		}
		return r, nil
	}
	if calibrate {
		b := baseline{TokenizerProbe: e.cfg.TokenizerProbe, ExpectedPromptTokens: r.PromptTokens, DistProbe: e.cfg.DistProbe, PromptTokens: float64(r.PromptTokens), Distribution: cloneMap(r.Distribution), UpdatedAt: r.LastFingerprintAt}
		if err := e.saveBaseline(model, b); err != nil {
			r.FailReason = err.Error()
			return r, err
		}
		r.Status = "Verified"
		r.BaselinePromptTokens = r.PromptTokens
		r.BaselineDistribution = cloneMap(r.Distribution)
		return r, nil
	}
	e.mu.RLock()
	b, ok := e.baselines[model]
	e.mu.RUnlock()
	if !ok {
		r.FailReason = "no baseline for model"
		return r, nil
	}
	if !validBaseline(b) {
		r.FailReason = "invalid baseline for model"
		return r, nil
	}
	r.BaselinePromptTokens = baselinePromptTokens(b)
	r.BaselineDistribution = cloneMap(b.Distribution)
	r.TokenizerDelta = r.PromptTokens - r.BaselinePromptTokens
	r.JSDivergence = JensenShannonDivergence(r.Distribution, r.BaselineDistribution)
	tol := e.tokenizerTolerance()
	if r.JSDivergence > e.cfg.JSThreshold {
		r.Status = "Degraded"
		r.FailReason = fmt.Sprintf("JSD %.6f exceeds %.6f", r.JSDivergence, e.cfg.JSThreshold)
	} else if absInt(r.TokenizerDelta) > tol {
		r.Status = "Degraded"
		r.FailReason = fmt.Sprintf("tokenizer delta %d exceeds %d", r.TokenizerDelta, tol)
	} else {
		r.Status = "Verified"
	}
	return r, nil
}
func baselinePromptTokens(b baseline) int {
	if b.ExpectedPromptTokens > 0 {
		return b.ExpectedPromptTokens
	}
	return int(math.Round(b.PromptTokens))
}

func validBaseline(b baseline) bool {
	if b.ExpectedPromptTokens < 0 || math.IsNaN(b.PromptTokens) || math.IsInf(b.PromptTokens, 0) {
		return false
	}
	if b.ExpectedPromptTokens == 0 {
		maxInt := float64(int(^uint(0) >> 1))
		if b.PromptTokens <= 0 || b.PromptTokens >= maxInt {
			return false
		}
	}
	if baselinePromptTokens(b) <= 0 || len(b.Distribution) == 0 {
		return false
	}
	var total float64
	for _, p := range b.Distribution {
		if math.IsNaN(p) || math.IsInf(p, 0) || p < 0 {
			return false
		}
		total += p
	}
	return math.Abs(total-1) <= 1e-9
}

func tokenizerConsistent(v []int) bool {
	if len(v) == 0 {
		return false
	}
	for _, n := range v {
		if n != v[0] {
			return false
		}
	}
	return true
}
func (e *Engine) tokenizerTolerance() int {
	if e.cfg.TokenizerDeltaTolerance != 0 {
		return e.cfg.TokenizerDeltaTolerance
	}
	return e.cfg.AnomalyTokenizerDelta
}
func absInt(v int) int {
	if v < 0 {
		return -v
	}
	return v
}
func cloneMap(m map[string]float64) map[string]float64 {
	o := make(map[string]float64, len(m))
	for k, v := range m {
		o[k] = v
	}
	return o
}
func probabilities(c map[string]float64, n int) map[string]float64 {
	o := make(map[string]float64, len(c))
	if n <= 0 {
		return o
	}
	for k, v := range c {
		o[k] = v / float64(n)
	}
	return o
}

func JensenShannonDivergence(p, q map[string]float64) float64 {
	keys := make(map[string]struct{}, len(p)+len(q))
	for k := range p {
		keys[k] = struct{}{}
	}
	for k := range q {
		keys[k] = struct{}{}
	}
	var js float64
	for k := range keys {
		pv, qv := p[k], q[k]
		m := (pv + qv) / 2
		if pv > 0 {
			js += 0.5 * pv * math.Log2(pv/m)
		}
		if qv > 0 {
			js += 0.5 * qv * math.Log2(qv/m)
		}
	}
	if js < 0 && js > -1e-12 {
		return 0
	}
	if js > 1 && js < 1+1e-12 {
		return 1
	}
	return js
}
func JSD(p, q map[string]float64) float64           { return JensenShannonDivergence(p, q) }
func JensenShannon(p, q map[string]float64) float64 { return JensenShannonDivergence(p, q) }
func (e *Engine) saveBaseline(model string, b baseline) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	models := make(map[string]baseline, len(e.baselines)+1)
	for k, v := range e.baselines {
		models[k] = v
	}
	models[model] = b
	if e.cfg.BaselineFile == "" {
		e.baselines = models
		return nil
	}
	data, err := yaml.Marshal(baselineFile{Version: 1, Models: models})
	if err != nil {
		return err
	}
	dir := filepath.Dir(e.cfg.BaselineFile)
	if err = os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".baselines-*.tmp")
	if err != nil {
		return err
	}
	name := tmp.Name()
	ok := false
	defer func() {
		_ = tmp.Close()
		if !ok {
			_ = os.Remove(name)
		}
	}()
	if err = tmp.Chmod(0600); err != nil {
		return err
	}
	if _, err = tmp.Write(data); err != nil {
		return err
	}
	if err = tmp.Sync(); err != nil {
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Rename(name, e.cfg.BaselineFile); err != nil {
		return err
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	ok = true
	e.baselines = models
	return nil
}
func (e *Engine) Baseline(model string) (float64, map[string]float64, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	b, ok := e.baselines[model]
	if !ok {
		return 0, nil, false
	}
	n := b.PromptTokens
	if n == 0 {
		n = float64(b.ExpectedPromptTokens)
	}
	return n, cloneMap(b.Distribution), true
}
