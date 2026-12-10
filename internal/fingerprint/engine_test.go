package fingerprint

import (
	"context"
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
