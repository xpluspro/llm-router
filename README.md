# Local LLM Adaptive Router

Single-binary Go reverse proxy for OpenAI Chat Completions, OpenAI Responses, and Anthropic Messages upstreams. Runtime state, circuit breakers, sticky sessions, and the last 100 request records are held in memory and reset on restart.

## Run

1. Set `CCTQ_GPT_API_KEY` and `MICU_GPT_API_KEY` in the environment.
2. Review `config.yaml` and its logical-to-upstream model mappings.
3. Run `go run ./cmd/router -config config.yaml`, or build with `go build -o llm-router ./cmd/router` and run `./llm-router -config config.yaml`.
4. Open `http://127.0.0.1:8080/ui`. The gateway exposes `/v1/chat/completions`, `/v1/responses`, and `/v1/messages`.

The default `ttft_timeout_sec` is 30 seconds for reasoning-heavy coding agents. `stream_idle_timeout_sec` defaults to 60 seconds and applies after the first valid stream event; it terminates a stalled upstream stream, emits a protocol error event, and records a soft channel failure without retrying after output has started. Providers can override either timeout, and `model_overrides` can set model-specific values.

Responses streaming validates text/reasoning deltas and function-call argument events before committing response headers.

Set `server.api_key` to require `Authorization: Bearer <key>` on proxy and management endpoints. Provider keys support `${ENVIRONMENT_VARIABLE}` expansion and should not be committed.

Example provider override:

```yaml
providers:
  - name: "slow-reasoning"
    protocol: "openai"
    base_url: "https://example.invalid/v1"
    ttft_timeout_sec: 45
    stream_idle_timeout_sec: 90
    model_overrides:
      gpt-6.2-astra:
        ttft_timeout_sec: 60
        stream_idle_timeout_sec: 120
    models:
      gpt-6.2-astra: "gpt-6.2-astra"
```

The dashboard uses Tailwind CSS and Alpine.js from CDNs. Provider health and request handling continue to work offline; the dashboard styling and polling UI need CDN access.
