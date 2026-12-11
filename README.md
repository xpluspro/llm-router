# LLM Router

A local LLM gateway for applications that can reach the same model through several providers. Give your client one base URL and a logical model name. The router selects a compatible channel for each request and records the result in a live dashboard.

One Go binary serves OpenAI Chat Completions, OpenAI Responses, Anthropic Messages and the dashboard. Health, route preferences and the last 100 request records live in memory.

## Quick start

Requires Go 1.22 or newer and an API key for the provider you configure.

```sh
go build -o llm-router ./cmd/router
cp config.example.yaml config.yaml
# Set PRIMARY_API_KEY in your environment.
./llm-router -config config.yaml
```

```sh
curl -fsS http://127.0.0.1:8080/v1/models
curl -N http://127.0.0.1:8080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"chat","stream":true,"messages":[{"role":"user","content":"Hello"}]}'
```

Open the dashboard at <http://127.0.0.1:8080/ui>. The example maps `chat` to `gpt-4o-mini`. To enable failover, add a second provider that serves the same logical model and API protocol. Set its environment variable and restart the gateway after editing the config. Both real base URLs and credentials belong in your local deployment.

```sh
./llm-router provider add -config config.yaml -name secondary \
  -base-url https://api.example.com/v1 -key-env SECONDARY_API_KEY \
  -protocol openai -model chat=gpt-4o-mini -priority 5 -price-multiplier 0.8
```

## What the router measures

The first semantic output commits the response. Text, reasoning and tool-call fragments count. While waiting, the gateway holds response headers, skips heartbeats and checks for upstream errors. A short request that waits six seconds with another healthy channel available can start one parallel attempt. The first valid response wins and the gateway cancels its competitor. A hedge sends the prompt to another configured provider and can incur an additional charge.

After output starts, the client keeps that stream. A slow completed stream enters cooldown for future requests when at least 30 output tokens took at least one second to decode and throughput was at most 15 tokens/s. Canceled attempts contribute no health sample. Clients observe cancellation through HTTP disconnects. Identifying the person or intermediary responsible requires telemetry from that client or intermediary.

| Strategy | Decision among compatible channels |
| --- | --- |
| `adaptive` | Start with the lowest known price. Switch for a 10% lower price, or a speed gain above 10% within the same 10% price range. |
| `speed_first` | Favor low first-token latency (40%) and high decode throughput (60%). A 10% switching margin absorbs small fluctuations. |
| `cost_first` | Select the lowest known effective price on each request. Use the session binding to break price ties. |
| `strict_priority` | Select the highest-priority available channel. |

Resolve strategy in this order: `X-Router-Strategy`, session override, `routing.model_strategies`, `routing.default_strategy`. Each model, protocol and strategy has a preferred channel shared across sessions. A long prompt with an existing healthy binding stays on that channel to preserve the upstream cache. Set `X-Session-Id` or supply `prompt_cache_key` to identify a conversation. Under `adaptive` and `speed_first`, short requests occasionally sample a healthy alternative with stale measurements.

## Live reasoning comparison

Ten interleaved matched requests to `gpt-6.2-astra` compared fixed C (`micu-cheap`) with adaptive A/B/C. Both arms returned the expected reasoning answer and terminal `[DONE]` on all 10 requests.

| Measure | Fixed C (micu-cheap) | Adaptive A/B/C |
| --- | ---: | ---: |
| Correct completions | 10/10 | 10/10 |
| Median client-observed TTFT | 4.734 s | 4.485 s |
| Median terminal `[DONE]` duration | 4.909 s | 4.669 s |
| Winning channel | C: 10 | C: 10 |
| Requests with hedge attempt | 0 | 2 |

Adaptive selected the same winning provider as fixed C for all requests. These medians describe one short sample and do not demonstrate a general routing advantage. [Method, limits and matched per-pair data](docs/benchmark/reasoning-comparison.md) · [Machine-readable UI data](ui/benchmark.json) · [Earlier real-provider evidence](docs/benchmark/README.md)
## Configuration and operation

The configuration example lists timeout, sampling, cache protection and exploration controls. Duration values accept units such as `10s`, `500ms` and `15m`. A standard request has a 20-second first-token budget. Listed reasoning models and requests that explicitly enable thinking or reasoning effort have a 60-second budget. Both use a separate 10-second header deadline. Configure any front proxy for streaming, disable response buffering and set its upstream read timeout to at least 120 seconds (`proxy_read_timeout 120s` in Nginx).

Provider `price_multiplier` applies to the model rates in `pricing.yaml`. The default effective price weights input and output 3:1. Set `pricing.usd_to_cny` for your exchange rate. Prices are matched by logical or upstream model ID. Unknown prices rank behind known prices. Request costs use reported usage and configured rates. Reconcile estimates with provider invoices. `POST /api/pricing/import` supports preview and confirmation of compatible pricing data.

| Endpoint | Use |
| --- | --- |
| `GET /v1/models` | Discover logical model IDs |
| `POST /v1/chat/completions`, `/v1/responses`, `/v1/messages` | Send a request using its native protocol |
| `GET /api/status`, `/api/logs`, `/api/events` | Inspect channel health, recent requests and live events |
| `POST /api/strategy` | Override the global, model or session strategy |
| `POST /api/channel/action` | Pin a session or probe, disable, enable or recover a channel |

The default listener uses loopback. `server.api_key` enables bearer authentication on proxy and management APIs. Relative pricing paths resolve beside the selected config file. The optional pi/omp extension registers the router's models and lets users change session strategy from their terminal. [Plugin setup](plugin/README.md)
