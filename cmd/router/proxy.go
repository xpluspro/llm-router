package main

import (
	"context"
	"encoding/json"
	"io"
	"llm-router/internal/router"
	"net/http"
	"strings"
	"time"
)

func (g *gateway) proxy(w http.ResponseWriter, r *http.Request) {
	if !g.authorized(w, r) {
		return
	}
	if r.Method != "POST" {
		http.Error(w, "method not allowed", 405)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 32<<20))
	if err != nil {
		http.Error(w, "invalid request body", 400)
		return
	}
	var req struct {
		reasoningOptions
		Model    string `json:"model"`
		Stream   bool   `json:"stream"`
		Messages []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
		System json.RawMessage `json:"system"`
	}
	if json.Unmarshal(body, &req) != nil || req.Model == "" {
		http.Error(w, "invalid JSON or missing model", 400)
		return
	}
	start := time.Now()
	session := sessionKey(r, body, req)
	inputTokens := estimateInputTokens(body)
	g.mu.Lock()
	g.lastTraffic = start
	g.mu.Unlock()
	strategy := g.resolveStrategy(req.Model, r.Header.Get("X-Session-Id"), r.Header.Get("X-Router-Strategy"))
	if !router.Valid(strategy) {
		http.Error(w, "invalid X-Router-Strategy", 400)
		return
	}
	candidates := g.candidates(req.Model, session, r.URL.Path, strategy, inputTokens)
	trace := []string{}
	retried := 0
	var final *result
	previous, failure := "", ""
	reserve := func(p Provider) (bool, uint64) {
		ok, epoch := g.reserveEpoch(req.Model, p.Name)
		if ok || len(candidates) != 1 {
			return ok, epoch
		}
		s := g.state(req.Model, p.Name)
		s.mu.Lock()
		open := s.State == "open"
		s.mu.Unlock()
		if !open {
			return false, 0
		}
		return g.reserveFallback(req.Model, p.Name)
	}
	finishAttempt := func(p Provider, out *result, epoch uint64) {
		out.epoch = epoch
		out.strategy = strategy
		if r.Context().Err() == context.Canceled && !out.completed {
			out.neutral, out.ok, out.status, out.reason = true, false, 499, "client cancelled"
		}
		g.finishResult(req.Model, p.Name, out)
	}
	for i := 0; i < len(candidates); {
		if r.Context().Err() != nil || (retried >= g.cfg.Routing.Retries && previous != "") {
			break
		}
		p := candidates[i]
		reserved, epoch := reserve(p)
		if !reserved {
			i++
			continue
		}
		hedge := i == 0 && len(candidates) > 1 && retried < g.cfg.Routing.Retries && inputTokens < g.cfg.Routing.HedgeMaxInputTokens
		if hedge {
			for _, candidate := range candidates[i : i+2] {
				s := g.state(req.Model, candidate.Name)
				s.mu.Lock()
				healthy := s.State == "closed"
				s.mu.Unlock()
				if !healthy {
					hedge = false
					break
				}
			}
		}
		if hedge {
			second := candidates[i+1]
			secondReserved, secondEpoch := g.reserveEpoch(req.Model, second.Name)
			if secondReserved {
				outs := g.hedgedCalls(context.WithValue(r.Context(), strategyKey{}, strategy), w, r, candidates[i:i+2], req.Model, body, req.Stream)
				secondAttempted := false
				for _, out := range outs {
					if out.channel == second.Name {
						secondAttempted = true
						retried++
						g.events.Publish(map[string]any{"type": "retry", "model": req.Model, "channel": second.Name, "from": p.Name, "reason": "hedge delay elapsed", "session_id": r.Header.Get("X-Session-Id")})
						break
					}
				}
				if !secondAttempted {
					g.abandon(req.Model, second.Name, secondEpoch)
				}
				epochs := map[string]uint64{p.Name: epoch, second.Name: secondEpoch}
				for _, out := range outs {
					provider := g.provider(out.channel)
					finishAttempt(provider, out, epochs[out.channel])
					trace = append(trace, out.channel+"("+out.reason+")")
					if !out.neutral {
						previous, failure = out.channel, out.reason
					}
					if !out.neutral && (out.ok || out.committed) {
						final = out
					}
				}
				if final != nil {
					if final.ok {
						g.bind(session, req.Model, final.channel, strategy)
						g.publishRoute(req.Model, final.channel, r.Header.Get("X-Session-Id"), final)
					}
					break
				}
				i += 2
				continue
			}
		}
		if previous != "" {
			retried++
			g.events.Publish(map[string]any{"type": "retry", "model": req.Model, "channel": p.Name, "from": previous, "reason": failure, "session_id": r.Header.Get("X-Session-Id")})
		}
		out := g.call(context.WithValue(r.Context(), strategyKey{}, strategy), w, r, p, req.Model, body, req.Stream)
		finishAttempt(p, out, epoch)
		trace = append(trace, p.Name+"("+out.reason+")")
		previous, failure = p.Name, out.reason
		if out.ok || out.committed {
			final = out
			if out.ok {
				g.bind(session, req.Model, p.Name, strategy)
				g.publishRoute(req.Model, p.Name, r.Header.Get("X-Session-Id"), out)
			}
			break
		}
		if r.Context().Err() != nil || retried >= g.cfg.Routing.Retries {
			break
		}
		i++
	}
	if final == nil {
		status, msg := 502, "all upstreams failed"
		if len(candidates) == 0 {
			status, msg = 503, "no healthy provider"
		}
		if len(trace) > 0 {
			msg = strings.Join(trace, " -> ")
		}
		if r.Context().Err() == context.Canceled {
			status, msg = 499, "client cancelled before first content"
		}
		g.addLog(record{Reasoning: g.cfg.reasoningRequest(req.Model, req.reasoningOptions), Strategy: strategy, Time: time.Now(), Model: req.Model, Retries: retried, Trace: trace, Duration: time.Since(start).Seconds(), Status: status, Error: msg})
		if r.Context().Err() == nil {
			http.Error(w, msg, status)
		}
		return
	}
	logStatus := final.status
	if final.neutral {
		logStatus = 499
	} else if final.committed && !final.ok {
		logStatus = 598
	}
	g.addLog(record{Reasoning: g.cfg.reasoningRequest(req.Model, req.reasoningOptions), Completed: final.ok && final.completed && !final.neutral, Strategy: strategy, Cost: g.estimate(req.Model, g.provider(final.channel), final.sample), Time: time.Now(), Model: req.Model, Channel: final.channel, Retries: retried, Trace: trace, TTFT: final.ttft, TPS: final.tps, Duration: time.Since(start).Seconds(), Status: logStatus, Error: final.reason})
}
