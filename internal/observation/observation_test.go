package observation

import "testing"

func TestSampleAddFullJSONAndStreamData(t *testing.T) {
	var full Sample
	got := full.Add([]byte(`{"model":"expected","usage":{"prompt_tokens":12,"completion_tokens":20}}`))
	if got["model"] != "expected" {
		t.Fatalf("model JSON=%v", got)
	}
	if full.InputTokens != 12 || full.OutputTokens != 20 {
		t.Fatalf("usage=%+v", full)
	}

	var stream Sample
	if got := stream.Add([]byte("event: delta\ndata: {\"model\":\"m\",\"choices\":[{\"delta\":{\"reasoning_content\":\"abcd\"}}]}\n")); got == nil {
		t.Fatal("stream event was not decoded")
	}
	if got := stream.Add([]byte("data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"ijkl\",\"content\":\"efgh\"}}]}\n\ndata: [DONE]\n\n")); got == nil || got["choices"] == nil {
		t.Fatalf("content event was not decoded: %v", got)
	}
	if stream.OutputTokens != 1 {
		t.Fatalf("stream sample=%+v", stream)
	}
}

