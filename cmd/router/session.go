package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
)

func sessionKey(r *http.Request, b []byte, _ any) string {
	if v := r.Header.Get("X-Session-Id"); v != "" {
		return v
	}
	var request struct {
		PromptCacheKey string          `json:"prompt_cache_key"`
		System         json.RawMessage `json:"system"`
		Instructions   json.RawMessage `json:"instructions"`
		Messages       []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
		Input json.RawMessage `json:"input"`
	}
	if json.Unmarshal(b, &request) == nil && request.PromptCacheKey != "" {
		return request.PromptCacheKey
	}
	var system, user []byte
	if r.URL.Path == "/v1/responses" {
		system = request.Instructions
		var input string
		if json.Unmarshal(request.Input, &input) == nil {
			user = request.Input
		} else {
			var items []struct {
				Role    string          `json:"role"`
				Content json.RawMessage `json:"content"`
			}
			if json.Unmarshal(request.Input, &items) == nil {
				for _, item := range items {
					if len(system) == 0 && item.Role == "system" {
						system = item.Content
					}
					if len(user) == 0 && item.Role == "user" {
						user = item.Content
					}
				}
			}
		}
	} else {
		system = request.System
		for _, message := range request.Messages {
			if len(system) == 0 && message.Role == "system" {
				system = message.Content
			}
			if len(user) == 0 && message.Role == "user" {
				user = message.Content
			}
		}
	}
	h := sha256.New()
	_, _ = h.Write([]byte("system\x00"))
	_, _ = h.Write(system)
	_, _ = h.Write([]byte("\x00user\x00"))
	_, _ = h.Write(user)
	return hex.EncodeToString(h.Sum(nil))
}
