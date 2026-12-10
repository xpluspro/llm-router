# Local LLM Adaptive Router

Single-binary Go reverse proxy for OpenAI Chat Completions, OpenAI Responses, and Anthropic Messages upstreams. Runtime state, circuit breakers, sticky sessions, and the last 100 request records are held in memory and reset on restart.

## Run

1. Set `CCTQ_GPT_API_KEY` and `MICU_GPT_API_KEY` in the environment.
2. Review `config.yaml` and its logical-to-upstream model mappings.
3. Run `go run ./cmd/router -config config.yaml`, or build with `go build -o llm-router ./cmd/router` and run `./llm-router -config config.yaml`.
4. Open `http://127.0.0.1:8080/ui`. The gateway exposes `/v1/chat/completions`, `/v1/responses`, and `/v1/messages`.

### Add a provider

Set the new channel's API key in the gateway process environment. Append the channel to the selected config with the command below, then restart the gateway to load it.

```sh
./llm-router provider add -config config.yaml -name station-c \
  -base-url https://station-c.example/v1 -key-env STATION_C_API_KEY \
  -model gpt-6.2-astra -model coding=vendor/coding-v2 -price-multiplier 0.8
```

`-model` is repeatable and accepts either an identical model ID or `logical=upstream`. OpenAI-compatible stations use the default `-protocol openai`. For Anthropic Messages use `-protocol anthropic`. Use `-priority` to set primary/backup order. The config stores the key's environment variable reference. A duplicate channel name is rejected. After restart, check `/v1/models` for the models and `/api/status` for their channels.

The default `ttft_timeout_sec` is 30 seconds for reasoning-heavy coding agents. `stream_idle_timeout_sec` defaults to 60 seconds and applies after the first valid stream event; it terminates a stalled upstream stream, emits a protocol error event, and records a soft channel failure without retrying after output has started. Providers can override either timeout, and `model_overrides` can set model-specific values.

Responses streaming validates text/reasoning deltas and function-call argument events before committing response headers.

Set `server.api_key` to require `Authorization: Bearer <key>` on proxy and management endpoints. Provider keys support `${ENVIRONMENT_VARIABLE}` expansion and should not be committed.

### Provider pricing

The bundled `pricing.yaml` lists OpenAI Standard short-context text rates in USD per million tokens. Each provider accepts one `price_multiplier` for all its models. `1` means list price, `0.8` means a 20% discount, and omitting the field uses `1`. Input, cached input and output all use the same multiplier. CNY estimates use `pricing.usd_to_cny`, which defaults to a fixed estimate of `7.2`. [OpenAI pricing](https://developers.openai.com/api/docs/pricing)

To add a channel, append an entry under `providers` with its name, protocol, base URL, key, model mappings and optional `price_multiplier`, then restart the router. The dashboard and `cost_first` routing include the new channel automatically. Prices are looked up by logical model and then by the mapped upstream model. Models absent from the table have unknown cost.

For stations with custom billing, `recharge_rate` overrides the shared exchange rate. Existing per-model adjustments multiply the provider-wide factor.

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

`Verified` means the sampled prompt-token count and preference distribution agree with a trusted baseline within the configured tolerances. Choose a model that returns visible output with a one-token limit. An empty preference response or missing prompt-token count makes the calibration fail and preserves the previous baseline. Recalibrate older baselines containing empty samples. A tokenizer offset outside tolerance or excessive divergence yields `Degraded`; either signal can also arise from a different prompt wrapper or sampling variation. Both `Injected` and `Degraded` follow `on_degraded`. Use `warn_only` to measure variation, `demote` for fallback, or `quarantine` for exclusion. A successful recheck or manual recovery releases quarantine. Pins are scoped by session and model and respect channel availability.

The dashboard and terminal adapters subscribe to `GET /api/events`. The dashboard uses Tailwind CSS and Alpine.js from CDNs. Keep the listener on loopback or configure authentication before exposing session events. See [plugin installation and commands](plugin/README.md).

## Routing and passive operation

Selection resolves `X-Router-Strategy` → native session override (`/router mode`) → `routing.model_strategies` → `routing.default_strategy`. `adaptive` balances health and priority, `quality_first` prefers verified channels and excludes suspect ones, `speed_first` weights TTFT/TPS 60:40 and uses 60% of the configured first-token timeout, `cost_first` puts unknown prices last, and `strict_priority` always retries the highest available non-suspect primary first. Runtime strategy overrides reset on restart. The log records the strategy actually used for each request.

For zero automatic probe requests set **both** `routing.probing.active_health_probe` and `active_fingerprint_probe` to `false`. Each provider can independently override either setting. Cooldown then admits a single real request; passive metadata checks and ordinary failover continue. Manual probe, fingerprint and calibration actions still contact the provider and may incur charges.

`GET /api/status?summary=1` returns strategy defaults and today’s estimated CNY spend. Daily totals use the server’s local date and survive log-ring eviction, but not process restart. Unknown charges are not counted. These are request estimates, not provider invoices.
