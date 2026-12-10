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
Pricing is configured in `pricing.yaml`, referenced by `pricing.base_file` (default `pricing.yaml`, relative to `config.yaml`). Add official prices in USD per million tokens:

```yaml
input_weight: 0.75
output_weight: 0.25
models:
  gpt-6.2-astra:
    input_usd: 1.25
    output_usd: 5
    cache_read_usd: 0.125
```

`cache_read_usd` defaults to 10% of `input_usd`; omitted weights default to 75% input and 25% output and are normalized to sum to one. Provider `recharge_rate` is the CNY-per-USD conversion factor; absent or nonpositive conversion rates leave estimated costs unknown. `model_multipliers` and `output_multipliers` are optional per-logical-model provider adjustments.

`POST /api/pricing/import` accepts `{ "provider": "name", "raw_json": {...}, "confirm": false }` or a same-origin `source_url`. Preview returns changed ratios plus the source JSON; set `confirm` to true to persist provider adjustments into `config.yaml`. One API/New API `model_ratio` is interpreted as USD2 per million; `completion_ratio` adjusts output independently. Imports only apply models represented in `pricing.yaml` and provider model mappings.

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

## Routing and passive operation

Selection resolves `X-Router-Strategy` → native session override (`/router mode`) → `routing.model_strategies` → `routing.default_strategy`. `adaptive` balances health and priority, `quality_first` prefers verified channels and excludes suspect ones, `speed_first` weights TTFT/TPS 60:40 and uses 60% of the configured first-token timeout, `cost_first` puts unknown prices last, and `strict_priority` always retries the highest available non-suspect primary first. Runtime strategy overrides reset on restart. The log records the strategy actually used for each request.

For zero automatic probe requests set **both** `routing.probing.active_health_probe` and `active_fingerprint_probe` to `false`. Each provider can independently override either setting. Cooldown then admits a single real request; passive metadata checks and ordinary failover continue. Manual probe, fingerprint and calibration actions still contact the provider and may incur charges.

`GET /api/status?summary=1` returns strategy defaults and today’s estimated CNY spend. Daily totals use the server’s local date and survive log-ring eviction, but not process restart. Unknown charges are not counted. These are request estimates, not provider invoices.
