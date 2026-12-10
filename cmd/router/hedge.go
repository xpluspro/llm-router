package main

import (
	"context"
	"net/http"
	"sync"
	"time"
)

type attemptGate struct {
	mu        sync.Mutex
	winner    string
	committed chan string
	client    http.ResponseWriter
}

type gatedResponseWriter struct {
	gate     *attemptGate
	channel  string
	header   http.Header
	selected bool
}

func newAttemptGate(client http.ResponseWriter) *attemptGate {
	return &attemptGate{committed: make(chan string, 1), client: client}
}

func (g *attemptGate) writer(channel string) *gatedResponseWriter {
	return &gatedResponseWriter{gate: g, channel: channel, header: make(http.Header)}
}

func (w *gatedResponseWriter) Header() http.Header { return w.header }

func (w *gatedResponseWriter) WriteHeader(status int) {
	gate := w.gate
	gate.mu.Lock()
	defer gate.mu.Unlock()
	if gate.winner == "" {
		gate.winner = w.channel
		w.selected = true
		for key, values := range w.header {
			gate.client.Header()[key] = append([]string(nil), values...)
		}
		gate.client.WriteHeader(status)
		gate.committed <- w.channel
		return
	}
	w.selected = gate.winner == w.channel
}

func (w *gatedResponseWriter) Write(data []byte) (int, error) {
	gate := w.gate
	gate.mu.Lock()
	defer gate.mu.Unlock()
	if gate.winner == "" {
		gate.winner = w.channel
		w.selected = true
		for key, values := range w.header {
			gate.client.Header()[key] = append([]string(nil), values...)
		}
		gate.committed <- w.channel
	}
	if gate.winner != w.channel {
		return len(data), nil
	}
	w.selected = true
	return gate.client.Write(data)
}

func (w *gatedResponseWriter) Flush() {
	gate := w.gate
	gate.mu.Lock()
	defer gate.mu.Unlock()
	if gate.winner != w.channel {
		return
	}
	if flusher, ok := gate.client.(http.Flusher); ok {
		flusher.Flush()
	}
}

func (w *gatedResponseWriter) attemptWon() bool {
	w.gate.mu.Lock()
	defer w.gate.mu.Unlock()
	return w.gate.winner == w.channel
}

func (g *gateway) hedgedCalls(parent context.Context, w http.ResponseWriter, original *http.Request, providers []Provider, logical string, body []byte, stream bool) []*result {
	if len(providers) < 2 || estimateInputTokens(body) >= g.cfg.Routing.HedgeMaxInputTokens {
		return nil
	}
	delay := g.cfg.Routing.HedgeDelay
	if delay <= 0 {
		delay = 6 * time.Second
	}
	gate := newAttemptGate(w)
	type completed struct {
		provider Provider
		result   *result
	}
	results := make(chan completed, 2)
	contexts := make([]context.CancelFunc, 2)
	defer func() {
		for _, cancel := range contexts {
			if cancel != nil {
				cancel()
			}
		}
	}()
	launch := func(i int) {
		ctx, cancel := context.WithCancel(parent)
		contexts[i] = cancel
		writer := gate.writer(providers[i].Name)
		go func() {
			results <- completed{providers[i], g.callAttempt(ctx, writer, original, providers[i], logical, body, stream)}
		}()
	}
	launch(0)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	launched, done := false, 0
	var got [2]*result
	var winner string
	for done < 2 {
		select {
		case channel := <-gate.committed:
			winner = channel
			for i, provider := range providers[:2] {
				if provider.Name != winner && contexts[i] != nil {
					contexts[i]()
				}
			}
		case item := <-results:
			done++
			got[indexProvider(providers[:2], item.provider.Name)] = item.result
			if winner == "" {
				gate.mu.Lock()
				winner = gate.winner
				gate.mu.Unlock()
			}
			if winner != "" {
				for i, provider := range providers[:2] {
					if provider.Name != winner && contexts[i] != nil {
						contexts[i]()
					}
				}
			} else if !launched {
				launch(1)
				launched = true
			}
		case <-timer.C:
			if !launched {
				launch(1)
				launched = true
			}
		case <-parent.Done():
			for _, cancel := range contexts {
				if cancel != nil {
					cancel()
				}
			}
			for done < activeAttempts(launched) {
				item := <-results
				done++
				got[indexProvider(providers[:2], item.provider.Name)] = item.result
			}
			return compactResults(got)
		}
		if winner != "" && done == activeAttempts(launched) {
			break
		}
		if !launched && done == 1 {
			launch(1)
			launched = true
		}
	}
	return compactResults(got)
}

func indexProvider(providers []Provider, name string) int {
	for i := range providers {
		if providers[i].Name == name {
			return i
		}
	}
	return 0
}
func activeAttempts(launched bool) int {
	if launched {
		return 2
	}
	return 1
}
func compactResults(results [2]*result) []*result {
	out := make([]*result, 0, 2)
	for _, item := range results {
		if item != nil {
			out = append(out, item)
		}
	}
	return out
}
