# omp-smart-provider

Use an ordered list of providers for each model role in Oh My Pi. The extension opens the upstream connection from the omp process. Put your preferred channel first and give each channel an environment variable containing its API key.

## Install

Copy this directory to `~/.omp/agent/extensions/smart-provider/`. Install the package dependencies there and edit `channels.json`. Use the API endpoint and model ID supplied by the upstream. Keep real deployment details in the installed copy. Restart omp after changing the extension or its configuration.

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
      "aliases": { "gpt-6.2-astra-preview": "gpt-6.2-astra" }
    }
  ]
}
```

On startup (and when you run `/router refresh`), the extension fetches `/models` from each configured provider concurrently, filters by optional `include` / `exclude` regexes, normalizes names through `aliases`, and aggregates matching models into ordered failover chains following `providers` order. Discovered catalogs are cached on disk (`.router-discovery-cache.json` beside `channels.json`, 30-minute TTL by default) so an unreachable upstream falls back to the last known catalog. Explicit `models` entries remain supported and override discovered models of the same name.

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
| GPT 3 | cctq-exp | `https://www.cctq.ai/v1` | `CCTQ_GPT_EXP_API_KEY` |
| GPT 4 | micu | `https://www.micuapi.ai/v1` | `MICU_GPT_API_KEY` |
| Gemini 1 | 4zapi | `https://4zapi.com/v1` | `FOURZAPI_API_KEY` |

Provide keys through the environment available to omp (or its private `.env`), never in this profile. Providers whose key variable is unset are skipped during discovery. Separate key variables keep a balance pause in one group from pausing other groups at the same endpoint. MICU channels send the required `User-Agent: codex_cli_rs/0.77.0` through the per-channel `headers` setting; credential headers are filtered so authentication still comes only from `apiKeyEnv`.

## Routing a turn

The first healthy channel in configuration order receives the request. The extension buffers startup events until the stream contains text, thinking or a tool call. An empty termination or a pre-output failure advances to the next candidate. After the first semantic event the turn stays on its channel. Pressing Esc cancels the upstream request.

Standard channels allow 10 seconds for response headers; reasoning channels use their first-output budget unless `headerTimeoutMs` is set. The first semantic event has a separate deadline of 20 seconds for standard models and 45 seconds for reasoning models, plus 4 seconds per full 10,000 estimated input tokens, up to 120 seconds. Both deadlines start with the attempt. A successful backup turn above 8,000 input tokens binds the session to that channel for 20 minutes of inactivity.

Network failures, local deadlines, request errors and ambiguous gateway failures can move a turn to a backup without opening a circuit. If all attempts fail, the router reports each channel’s HTTP status or failure stage. After restoring connectivity you can retry immediately. Credential refusals, rate limits, quota and explicit billing faults still affect channel health.

When every eligible channel times out before delivering output, the router tries another round with longer startup deadlines, up to 120 seconds per attempt. This is not a two-minute limit on the whole turn: attempts run sequentially. Cancel to stop waiting. Mixed failures do not trigger this retry, and the router never replays a response after it has started delivering output.

A successful but slow stream is a preference signal, not an outage. A faster alternative can be preferred, but the only available channel remains usable on the next turn. Reported token usage and observed stream timing describe the upstream interface; a relay may account for hidden reasoning or buffer output.

Recovery uses traffic as its trigger. Before returning to an expired channel, the extension requests a short response with a random nonce and the model's normal short-prompt first-output deadline. The output limit is five tokens, or 25 for reasoning models. A local connection failure during a probe does not extend the cooldown. A healthy long-context session binding takes precedence over recovery of a higher-priority channel.

Use `/router-status` (or `/router status`) to inspect cooldown, recent throughput and the current session's channel binding. Run `/router refresh` to force re-discovery from all configured providers and update registered models without restarting omp. In-memory state lasts for the omp process. Independent terminal processes have separate state.

An explicit insufficient-balance response pauses every channel using the same `apiKeyEnv` in this omp process. A separate key at the same relay remains eligible. After topping up the named channel, run `/router recover <channel>` for one short check. Ordinary rate limits and ambiguous quota errors recover automatically on demand after `Retry-After` or a backoff. The footer identifies the channel that delivered output separately from any channel requiring attention. `/router-status` lists all channels. Once output has started the current request is never replayed.

## Focused local checks

From `smart-provider/`, run:

```bash
bun test test/index.test.ts test/discovery.test.ts test/router.test.ts test/adapters.test.ts
```

If Bun is not installed separately, use the Bun runtime embedded in the omp binary: `BUN_BE_BUN=1 omp test test/index.test.ts test/discovery.test.ts test/router.test.ts test/adapters.test.ts`.

These checks use virtual timers and loopback HTTP servers. They cover independent deadlines, immediate reconnection after shared failures, failover, and channel-specific safe headers with credential isolation.

