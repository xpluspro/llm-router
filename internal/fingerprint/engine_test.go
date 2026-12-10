package fingerprint

import (
	"context"
	"os"
	"testing"
)

func TestCalibrationPersistsAndReloadsAtomically(t *testing.T) {
	path := t.TempDir() + "/baselines.yaml"
	cfg := Config{Enabled: true, BaselineFile: path, TokenizerProbe: "tok", DistProbe: "dist", TokenizerRepeats: 1, DistSampleCount: 2, Concurrency: 2}
	e, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	sample := func(_ context.Context, prompt string) (int, string, error) {
		if prompt == "tok" {
			return 7, "", nil
		}
		return 7, "x", nil
	}
	if _, err := e.Run(context.Background(), "m", true, sample); err != nil {
		t.Fatal(err)
	}
	reloaded, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	got, err := reloaded.Run(context.Background(), "m", false, sample)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "Verified" || got.BaselinePromptTokens != 7 {
		t.Fatalf("reloaded=%+v", got)
	}
}

func TestCalibrationRejectsEmptyAndInvalidSamplesWithoutReplacingBaseline(t *testing.T) {
	cfg := Config{Enabled: true, BaselineFile: t.TempDir() + "/baselines.yaml", TokenizerProbe: "tok", DistProbe: "dist", TokenizerRepeats: 2, DistSampleCount: 2, Concurrency: 2}
	e, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	good := func(_ context.Context, prompt string) (int, string, error) {
		if prompt == "tok" {
			return 11, "", nil
		}
		return 11, "7", nil
	}
	if _, err := e.Run(context.Background(), "m", true, good); err != nil {
		t.Fatal(err)
	}
	before, beforeDist, ok := e.Baseline("m")
	if !ok {
		t.Fatal("calibration did not save baseline")
	}
	for _, bad := range []func(context.Context, string) (int, string, error){
		func(_ context.Context, prompt string) (int, string, error) {
			if prompt == "tok" {
				return 11, "", nil
			}
			return 11, "  ", nil
		},
		func(_ context.Context, prompt string) (int, string, error) {
			if prompt == "tok" {
				return 0, "", nil
			}
			return 11, "7", nil
		},
	} {
		if _, err := e.Run(context.Background(), "m", true, bad); err == nil {
			t.Fatal("invalid calibration unexpectedly succeeded")
		}
		after, afterDist, ok := e.Baseline("m")
		if !ok || after != before || afterDist["7"] != beforeDist["7"] {
			t.Fatalf("failed calibration changed baseline: before=(%v,%v) after=(%v,%v)", before, beforeDist, after, afterDist)
		}
	}
}

func TestInvalidOldBaselineIsNotVerified(t *testing.T) {
	path := t.TempDir() + "/baselines.yaml"
	if err := os.WriteFile(path, []byte("version: 1\nmodels:\n  m:\n    expected_prompt_tokens: 0\n    distribution:\n      old: 1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	e, err := Open(Config{Enabled: true, BaselineFile: path, TokenizerProbe: "tok", DistProbe: "dist", TokenizerRepeats: 1, DistSampleCount: 1})
	if err != nil {
		t.Fatal(err)
	}
	got, err := e.Run(context.Background(), "m", false, func(_ context.Context, prompt string) (int, string, error) {
		if prompt == "tok" {
			return 4, "", nil
		}
		return 4, "new", nil
	})
	if err != nil || got.Status == "Verified" || got.BaselinePromptTokens != 0 || got.JSDivergence != 0 {
		t.Fatalf("invalid baseline result=%+v err=%v", got, err)
	}
}

func TestTokenizerDeltaIsDegradedNotInjection(t *testing.T) {
	cfg := Config{Enabled: true, BaselineFile: "", TokenizerProbe: "tok", DistProbe: "dist", TokenizerRepeats: 1, DistSampleCount: 2, JSThreshold: 1, TokenizerDeltaTolerance: 1}
	e, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Run(context.Background(), "m", true, func(_ context.Context, prompt string) (int, string, error) {
		if prompt == "tok" {
			return 9, "", nil
		}
		return 9, "old", nil
	}); err != nil {
		t.Fatal(err)
	}
	got, err := e.Run(context.Background(), "m", false, func(_ context.Context, prompt string) (int, string, error) {
		if prompt == "tok" {
			return 15, "", nil
		}
		return 15, "old", nil
	})
	if err != nil || got.Status != "Degraded" || got.TokenizerDelta != 6 {
		t.Fatalf("unexpected tokenizer classification: %+v err=%v", got, err)
	}
}
