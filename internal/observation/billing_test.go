package observation

import "testing"

func TestBilledUsageEnvelopes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		frames []string
		want   [4]float64
		ok     bool
	}{
		{"anthropic", []string{`{"message":{"usage":{"input_tokens":3,"cache_read_input_tokens":5,"cache_creation_input_tokens":1,"output_tokens":0}}}`, `{"usage":{"output_tokens":7}}`}, [4]float64{3, 7, 5, 1}, true},
		{"responses", []string{`{"response":{"usage":{"input_tokens":80,"output_tokens":0,"input_tokens_details":{"cached_tokens":30}}}}`}, [4]float64{80, 0, 30, 0}, true},
		{"chat", []string{`{"usage":{"prompt_tokens":80,"completion_tokens":10,"prompt_tokens_details":{"cached_tokens":30}}}`}, [4]float64{80, 10, 30, 0}, true},
		{"chat cache write", []string{`{"usage":{"prompt_tokens":80,"completion_tokens":10,"prompt_tokens_details":{"cache_write_tokens":14}}}`}, [4]float64{80, 10, 0, 14}, true},
		{"tool payload is not usage", []string{`{"content":[{"input":{"usage":{"input_tokens":100,"output_tokens":15}}}]}`}, [4]float64{}, false},
		{"partial is not complete", []string{`{"usage":{"input_tokens":9},"content":"some visible output"}`}, [4]float64{9, 0, 0, 0}, false}} {
		t.Run(tc.name, func(t *testing.T) {
			var s Sample
			for _, v := range tc.frames {
				s.Add([]byte(v))
			}
			a, b, c, d, ok := s.BilledUsage()
			if [4]float64{a, b, c, d} != tc.want || ok != tc.ok {
				t.Fatalf("got %v %v", [4]float64{a, b, c, d}, ok)
			}
			if s.CacheReadTokens != tc.want[2] || s.CacheCreationTokens != tc.want[3] || s.HasCache != (tc.want[2] > 0 || tc.want[3] > 0) || s.CacheHit != (tc.want[2] > 0) {
				t.Fatalf("cache observation=%+v, want read=%v creation=%v", s, tc.want[2], tc.want[3])
			}
		})
	}
}
func TestReportedZeroCacheIsPresentButNotHit(t *testing.T) {
	var s Sample
	s.Add([]byte(`{"usage":{"prompt_tokens":100,"completion_tokens":1,"prompt_tokens_details":{"cached_tokens":0}}}`))
	if !s.HasCache || s.CacheHit || s.CacheReadTokens != 0 {
		t.Fatalf("zero cache metric=%+v", s)
	}
}
