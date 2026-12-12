# llm-router

Route Oh My Pi (OMP) requests through an ordered list of channels for each logical model. The `smart-provider` extension runs inside OMP and connects directly to your upstreams.

## Install v0.1.0

For a managed installation with 1Password and automatic model selection, follow [agent-setup](https://github.com/xpluspro/agent-setup). For standalone use, start with a fresh extension directory. Back up any existing configuration before copying the sample.

```bash
git clone --branch v0.1.0 --depth 1 https://github.com/xpluspro/llm-router.git
cd llm-router/smart-provider
dest="${PI_CODING_AGENT_DIR:-$HOME/.omp/agent}/extensions/smart-provider"
mkdir -p "$dest"
cp -R src index.ts package.json channels.json "$dest/"
```

1. Edit the installed `channels.json`. Replace the sample endpoints and model IDs with ones your accounts support. Set each `apiKeyEnv` to the **name** of an environment variable and supply its value to OMP.
2. Disable overlapping host retries and fallback chains so only the router handles failover. Restart OMP and select `router/fast` if you kept the sample model name.
3. Open `/router` to check channel order and balances. For automatic discovery, configure [providers and filters](smart-provider/README.md#automatic-model-discovery-and-aggregation).

## When a channel fails

Before the first text, reasoning or tool call, the router can switch to another eligible channel. After output starts, it preserves the partial response and reports the interruption. A separate follow-up can continue an interrupted turn, up to three consecutive times by default. Esc cancels without scheduling a continuation. Retries and follow-ups can incur additional charges.

Rate limits respect `Retry-After`. A balance rejection pauses channels that share the same key variable until you unlock them. Slow channels can temporarily move down the list.

## Using /router

| Tab | Controls |
| --- | --- |
| Channels | Type to filter, press Enter to toggle or unlock, use ←/→ to reorder, or press uppercase R to refresh balances. |
| Settings | Control expensive fallback, stream idle timeout and automatic continuation. Rediscovery preserves the order and enabled state of surviving channels per model. |
| Usage | Compare generation attempts, streamed replies and token totals. `+?` flags missing usage. |

Tab switches views. Idle timeout and continuation settings persist across restarts. Manual channel changes last for the process. Use `/clear` to reset session counters.

[Configuration and tests](smart-provider/README.md) · [Release notes](https://github.com/xpluspro/llm-router/releases/tag/v0.1.0) · [MIT license](LICENSE)
