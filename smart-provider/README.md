# omp-smart-provider

Use an ordered list of providers for each model role in Oh My Pi. The extension opens the upstream connection from the omp process. Put your preferred channel first and give each channel an environment variable containing its API key.

## Install

Follow the [standalone installation steps](../README.md#install-v010) and edit the installed `channels.json`. Use the API endpoint and model ID supplied by the upstream. Keep real deployment details in the installed copy. Restart omp after changing the extension or its configuration.

Select `router/<logical-model>` in the model picker, or set `modelRoles.default` in `~/.omp/agent/config.yml`. Apply the same pattern to the `plan`, `slow` and `smol` roles you want routed. When the extension owns retries, disable host retries and fallback chains for the deployment so a committed response cannot be replayed by a second layer.

## Automatic model discovery and aggregation

Instead of duplicating every model under `models`, `channels.json` can declare an ordered `providers` array (optionally alongside `discovery` defaults and explicit `models` overrides):

```json
{
  "discovery": {
    "contextWindow": 272000,
    "maxTokens": 8192,
    "maxContextWindow": 272000
  },
  "providers": [
    {
      "id": "primary",
      "protocol": "openai",
      "api": "openai-responses",
      "baseUrl": "https://relay-a.example.com/v1",
      "apiKeyEnv": "RELAY_A_API_KEY",
      "exclude": ["^gemini-"]
    },
    {
      "id": "backup",
      "protocol": "openai",
      "api": "openai-responses",
      "baseUrl": "https://relay-b.example.com/v1",
      "apiKeyEnv": "RELAY_B_API_KEY",
      "tier": "expensive",
      "lowBalanceUsd": 3.5,
      "aliases": { "gpt-6.2-astra-preview": "gpt-6.2-astra" }
    }
  ]
}
```

With agent-setup, startup reads the generated local catalog; `/router` refreshes it through the launcher. For standalone discovery, on startup (and when you run model discovery inside `/router`), the extension fetches `/models` from each configured provider concurrently, filters by optional `include` / `exclude` regexes, normalizes names through `aliases`, and aggregates matching models into ordered failover chains following `providers` order. Discovered catalogs are cached on disk (`.router-discovery-cache.json` beside `channels.json`, 30-minute TTL by default) so an unreachable upstream falls back to the last known catalog. Explicit `models` entries remain supported and override discovered models of the same name.

## Opt-in agent-setup profile
The shipped `channels.json` remains a generic public example. For the agent-setup relay groups, select the separate auto-discovery profile explicitly after installing the extension:

```bash
ROUTER_CHANNELS="$HOME/.omp/agent/extensions/smart-provider/channels.agent-setup.json" omp
```

With a custom `PI_CODING_AGENT_DIR`, use that directory's `extensions/smart-provider/channels.agent-setup.json` instead. Alternatively, copy the profile over your installed `channels.json` before starting omp.

| Model family | Channel | Endpoint | Key environment variable |
|---|---|---|---|
| GPT 1 | micu-cheap | `https://www.micuapi.ai/v1` | `MICU_GPT_CHEAP_API_KEY` |
| GPT 2 | cctq (cheap) | `https://www.cctq.ai/v1` | `CCTQ_GPT_API_KEY` |
| GPT 3 | cctq-exp (expensive) | `https://www.cctq.ai/v1` | `CCTQ_GPT_EXP_API_KEY` |
| GPT 4 | micu (expensive) | `https://www.micuapi.ai/v1` | `MICU_GPT_API_KEY` |
| Gemini 1 | 4zapi | `https://4zapi.com/v1` | `FOURZAPI_API_KEY` |

Provide keys through the environment available to omp (or its private `.env`), never in this profile. Providers whose key variable is unset are skipped during discovery. Separate key variables keep a balance pause in one group from pausing other groups at the same endpoint. MICU channels send the required `User-Agent: codex_cli_rs/0.77.0` through the per-channel `headers` setting; credential headers are filtered so authentication still comes only from `apiKeyEnv`.

## Routing a turn

The first output deadline is 120 seconds, shortened by a smaller enabled idle timeout or the remaining recovery budget. After exhausting the chain, recognized network failures before HTTP headers (including ECONNRESET) retry one affected non-expensive channel at a time, rotating after 2, 5, 10, 30 and then 60 seconds for up to 10 minutes. A reset does not prove non-delivery; retries may incur duplicate upstream charges. Cancellation stops the wait. Never replay committed output.

- **Empty streams (`no data`) and non-user disconnects (`client gone`):** If a stream ends without meaningful output, times out before first output, returns an upstream error, or drops while `options.signal?.aborted` is `false`, the channel enters a 60-second cooldown. If nothing was committed yet, the router silently advances to the next channel in the same turn; if output already started, the error is surfaced and the channel still cools down for subsequent turns.
- **User cancellation (Esc):** When `options.signal?.aborted` is `true`, the router aborts the upstream request and exits immediately without cooling down the channel or trying backups.
- **Pre-response transport failures and HTTP 400:** Fail over for the current turn without cooling down the channel so a brief local disconnect or shared bad request does not lock out healthy channels.
- **Slow streams (soft demotion):** When a stream completes with at least 30 output tokens over at least 1 second and measures `<= 15 tok/s`, the result is kept intact and the channel is demoted behind faster channels for 120 seconds. If it is the only available channel, it remains usable.
- **Billing and rate limits:** An explicit insufficient-balance response (HTTP 402 or billing message) pauses every channel sharing that `apiKeyEnv` until you select the channel in `/router` and choose billing recovery. Rate limits and quota errors honor `Retry-After` (or default to 60 seconds). Cooldowns expire naturally without synthetic probe requests.

## Session dashboard

The footer groups models and agents sharing the same JavaScript runtime by channel: `● micu-cheap $5.73 32次/186k 1.2s 36t/s`. A dot marks live output. Each generation fetch counts once, even on failover. `+?` means some requests lack usage; token totals use reported usage including cache once, not estimates. `/clear` resets the counters. Narrow screens drop historical timings, then fold older entries into `+N`. The `/router` usage tab shows exact counts per model.

The time is TTFT for the successful attempt. Speed is the last valid sample (at least 30 tokens and 1 second) for that channel and model. Narrow terminals drop speed and timing before balances.
Both `providers[]` and `models.<model>.channels[]` accept these optional settings. Neither affects routing order:

- `tier`: `standard` (default) or `expensive`. Expensive routes retain `⚠` in the footer.
- `lowBalanceUsd`: a positive number (default `2`). `4zapi 低余额 $1.20` warns below that threshold without pausing requests. `4zapi 余额不足` instead indicates a billing rejection during inference; top up and select 4zapi in `/router` and choose billing recovery.

Balances are **remaining credit**, not the cost of the turn. On first output and at turn end when due, omp queries `GET <origin>/api/usage/token` in the background using the channel's Bearer token and configured `User-Agent` (default `omp-smart-provider/0.1`). The result is shared for 60 seconds per origin and key variable. The smaller of token and valid user quota is shown at 500,000 units per USD; unlimited tokens show `不限额`. A failed or timed-out lookup (5 seconds) leaves the last known balance marked `过期`, or shows `余额未知` if unknown. This lookup never pauses or cools a channel.

Open `/router` to choose a channel, view usage or adjust process-wide expensive fallback, throughput and balance warnings. Tab switches channels, settings and usage. Usage is read-only: request shares include retries and subagents across models; +? marks missing token counts. Up/down pages through overflow. In Channels, type to filter, Enter toggles or recovers, and left/right changes priority. Esc exits. The 272K preference applies at the next agent-setup launch unless OMP_CONTEXT_CAP is set.

Press uppercase `R` in Channels to refresh balances across all accounts, bypassing the cache (5-second cooldown). Lowercase `r` still filters. In Settings choose a stream idle deadline (off, 60, 180 or 300 seconds; default 180) and a consecutive continuation limit (off, 1, 3 or 5; default 3). Both persist next to channels.json. Once output starts, nonempty text, reasoning and tool argument deltas extend the idle deadline. Rediscovery keeps manual order and enabled states per model for channels that still exist. Esc never schedules a continuation.

## Focused local checks

From `smart-provider/`, run:

```bash
BUN_BE_BUN=1 omp install --frozen-lockfile
BUN_BE_BUN=1 omp run typecheck
BUN_BE_BUN=1 omp test test/
python3 test/e2e-omp.py
```

The end-to-end test requires `tmux` and `omp`. It uses a temporary home, dummy credentials and loopback HTTP servers.

