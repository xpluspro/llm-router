# omp-smart-provider

Use an ordered list of providers for each model role in Oh My Pi. The extension opens the upstream connection from the omp process. Put your preferred channel first and give each channel an environment variable containing its API key.

## Install

Copy this directory to `~/.omp/agent/extensions/smart-provider/`. Install the package dependencies there and edit `channels.json`. Use the API endpoint and model ID supplied by the upstream. Keep real deployment details in the installed copy. Restart omp after changing the extension or its configuration.

Select `router/<logical-model>` in the model picker, or set `modelRoles.default` in `~/.omp/agent/config.yml`. Apply the same pattern to the `plan`, `slow` and `smol` roles you want routed. When the extension owns retries, disable host retries and fallback chains for the deployment so a committed response cannot be replayed by a second layer.

## Routing a turn

The first healthy channel in configuration order receives the request. The extension buffers startup events until the stream contains text, thinking or a tool call. An empty termination or a pre-output failure advances to the next candidate. After the first semantic event the turn stays on its channel. Pressing Esc cancels the upstream request.

The response-header deadline is 10 seconds. The first semantic event has a separate deadline of 20 seconds for standard models and 45 seconds for reasoning models, plus 4 seconds per full 10,000 estimated input tokens, up to 120 seconds. A successful backup turn above 8,000 input tokens binds the session to that channel for 20 minutes of inactivity.

A completed stream producing at least 30 tokens over at least one second is eligible for throughput sampling. At or below 15 tokens/s, the completed response is preserved and the channel cools for 120 seconds. Reported token usage and observed stream timing describe the upstream interface. A relay may account for hidden reasoning or buffer output.

Recovery uses traffic as its trigger. Before returning to an expired channel, the extension requests a short response with a random nonce and an eight-second deadline. The output limit is five tokens, or 25 for reasoning models. A failed recovery extends cooldown up to ten minutes. A healthy long-context session binding takes precedence over recovery of a higher-priority channel.

Use `/router-status` to inspect cooldown, recent throughput and the current session's channel binding. In-memory state lasts for the omp process. Independent terminal processes have separate state.

An explicit insufficient-balance response pauses every channel using the same `apiKeyEnv` in this omp process. A separate key at the same relay remains eligible. After topping up the named channel, run `/router recover <channel>` for one short check. Ordinary rate limits and ambiguous quota errors recover automatically on demand after `Retry-After` or a backoff. The footer identifies the channel that delivered output separately from any channel requiring attention. `/router-status` lists all channels. Once output has started the current request is never replayed.
