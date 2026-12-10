package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestFirstTokenDeadlineRetriesBeforeCommit(t *testing.T) {
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		select {
		case <-time.After(1300 * time.Millisecond):
			fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"slow\"}}]}\n\ndata: [DONE]\n\n")
		case <-r.Context().Done():
		}
	}))
	defer slow.Close()
	fast := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"backup\"}}]}\n\ndata: [DONE]\n\n")
	}))
	defer fast.Close()
	ttft := 1
	p := Provider{Name: "slow", Protocol: "openai", BaseURL: slow.URL, TTFT: &ttft, Models: map[string]string{"m": "m"}}
	b := p
	b.Name = "backup"
	b.BaseURL = fast.URL
	g := testGateway(t, p, b)
	g.cfg.Routing.TTFT = 1
	shortTTFT := 1
	p.TTFT = &shortTTFT

	g.state("m", "slow").TTFT = .1
	g.state("m", "slow").TPS = 100
	g.state("m", "backup").TTFT = 2
	g.state("m", "backup").TPS = 10
	w := httptest.NewRecorder()
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	r.Header.Set("X-Router-Strategy", "speed_first")
	g.proxy(w, r)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "backup") || g.logs[0].Retries != 1 {
		t.Fatalf("status=%d body=%s log=%+v", w.Code, w.Body.String(), g.logs[0])
	}
}
