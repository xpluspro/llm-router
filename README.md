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

## Fingerprints and terminal integration

Open the dashboard, choose a trusted channel for the logical model and select **设为基准**. Calibration writes `baselines.yaml` next to the configuration file by default. **指纹检测** samples the selected channel directly. The default check makes 3 tokenizer requests and 20 preference requests with a one-token output cap per request. Input tokens and provider request minimums may also incur charges. OpenAI channels use Chat Completions for probes by default. Set `fingerprint_api: responses` on a Responses-only provider that supports one-token requests.

`Verified` means agreement with the calibrated prompt-token count and distribution at the configured threshold. Prompt wrappers, sampling variation and provider reporting can change either signal. A persistent positive offset is labeled `Injected` as a suspicion. Both `Injected` and `Degraded` follow `on_degraded`. Use `warn_only` to measure variation, `demote` for fallback, or `quarantine` for exclusion. A successful recheck or manual recovery releases quarantine. Pins are scoped by session and model and respect channel availability.

The dashboard and terminal adapters subscribe to `GET /api/events`. The dashboard uses Tailwind CSS and Alpine.js from CDNs. Keep the listener on loopback or configure authentication before exposing session events. See [plugin installation and commands](plugin/README.md).
