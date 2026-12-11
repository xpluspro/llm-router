# Real-provider routing evidence
## Latest matched reasoning comparison

The latest comparison is the 2026-12-11 ten-pair run of fixed C (`micu-cheap`) against adaptive A/B/C on `gpt-6.2-astra`. Both completed 10/10 reasoning requests correctly. Both arms selected C for every winning response; adaptive launched two hedges to A that C won. The medians are close and this sample does not establish an adaptive advantage. See the [full method, limitations and matched measurements](reasoning-comparison.md) and the machine-readable [UI benchmark data](../../ui/benchmark.json).

## Previous short-output comparison


![Matched real-provider routing measurements](routing.svg)

## What this measurement shows

On 2026-12-10, ten interleaved pairs sent the same small streaming request to fixed-primary and adaptive three-channel instances of the same binary. Both returned the answer and terminal `[DONE]` for **10/10 requests**. Fixed primary was faster. Adaptive selected a cheaper channel for nine requests and hedged onto A for the tenth. **This sample demonstrates a latency/cost trade-off, not a general speed or reliability advantage for adaptive.**

| Measured quantity | Fixed primary A | Adaptive pool A/B/C |
| --- | ---: | ---: |
| Completed responses | 10/10 | 10/10 |
| Median first semantic content | 1.605 s | 2.551 s |
| Median terminal `[DONE]` | 1.606 s | 2.551 s |
| Upstream attempts | 10 | 11 |
| Winners | A: 10 | C: 9; A: 1 |
| Total estimated CNY | 0.12956544 | 0.01329696 |
| Provider-reported input tokens per request | 3,472 | 17 on C; 3,472 on A |

The submitted body was identical across arms. Provider-reported usage differed substantially, so the cost difference is **not just the configured price multiplier**. These are router estimates at 7.2 CNY/USD, **not provider invoices or proof of billable savings**. C had a configured price multiplier of 0.2; A and B had 1.0. B and C were distinct credentials on the same host, not independent infrastructure.

[Every controlled request](matched-requests.csv) records client-observed first semantic content, terminal marker, start time, HTTP status, curl exit, trace, attempts, estimated cost and usage. [Sanitized evidence](evidence.json) also contains the additional cases and relevant health snapshots. The measured binary SHA-256 is `7144eed5c27511bcaf248faf9a72cd21a2796db7a852a9e64a8e96f46dc8c537`. Provider identities, endpoints, credentials, response IDs and source-file contents are not published.

## Method and scope

- Model: `gpt-6.2-sol`; Chat Completions streaming API; prompt: `Reply with exactly the two words: route ready.`; output budget: 128 tokens.
- Twenty sequential calls in ten alternating-order pairs: fixed/adaptive for odd pairs, adaptive/fixed for even pairs. One command batch executed pairs 1–5; a second batch executed pairs 6–10 after a pause. The same two freshly restarted final-build processes served both batches without another restart, retaining separate routing state. Requests were interleaved, not simultaneous. The CSV's `execution_sequence` reflects loop order; `batch` identifies the two command invocations.
- Both arms used identical connect/header, first-semantic, idle and curl deadlines. Fixed contained only A. Adaptive contained A/B/C. Active health probes were disabled.
- First semantic content is the curl receive time of a complete SSE line containing nonempty text/reasoning/tool-call data. Terminal time is the receive time of `[DONE]`, not HTTP-header latency. Resolution is a curl receive block, not an individual token's upstream emission time. curl received the full stream.
- Wall-clock labels were discontinuous across these local processes: pair 3's adaptive call has a recorded start at `15:46:07.665Z` and a gateway completion label at `15:45:45.423Z`. Raw labels are preserved, not sorted or repaired; use execution sequence rather than UTC to reconstruct order. The underlying clock discrepancy was not diagnosed. No backward timestamp occurred within an individual curl trace, and first-semantic trace intervals differed from gateway TTFT by less than 1.3 ms on all 19 single-attempt calls. These observations support the reported within-call intervals, not cross-process absolute timing precision.
- All twenty calls produced `route ready`, `finish_reason: stop`, HTTP 200 and `[DONE]`. Adaptive request 10 launched a second attempt after the default 6-second hedge delay; A won at 7.776 s and C was canceled. No upstream HTTP 429/5xx, empty response, or abnormal stream termination occurred in the controlled sample. The reason for C's slow first content is unknown.
- This short-output, low-concurrency sample does not establish p95/p99 behavior, reasoning throughput, sustained capacity, or universal provider rankings.

## Additional live compatibility checks

These final-build calls used real upstreams and are excluded from paired statistics.

| Case | Observed result |
| --- | --- |
| Nonstream response | HTTP 200 and nonempty `message.content`. |
| Streamed function call | Reassembled function `route_probe`, arguments exactly `{"status":"ready"}`; `finish_reason: tool_calls` and `[DONE]`. |
| Client disconnect before commit | curl deadline 0.25 s, exit 28; gateway 499 / `client cancelled`; state, cooldown, TTFT/TPS EMA and success rate unchanged. |
| Three conversation turns | Same session header and growing message history; three complete responses on C. |
| Cache-protected session | Two requests above the router's 8,000-input-token estimate retained C. Provider reported 3,324 actual input tokens; the repeat reported 3,200 cached tokens. Router estimate and provider tokenizer differ. |
| Cache protection with a challenger strategy | A further long request with `X-Router-Strategy: strict_priority` retained healthy C despite higher-priority healthy A. This checks retention, not cross-provider cache-billing equivalence. |
| Induced pre-commit failover | Separate strict-priority instance; only A's legacy provider first-token override lowered to 1 s. Trace `A(TTFT timeout) → B(success)`, one retry; answer and `[DONE]` at 4.257 s. This is a deliberately induced deadline, not a provider outage. |
| Delayed real hedge and neutral loser | Separate strict-priority instance, 3 s hedge delay, short prime-number question with `reasoning_effort: high`. A won at 9.044 s; B's wrapped transport cancellation was recorded; A/B/C all remained healthy with zero cooldown. |
| All-channel cooldown fallback | In another instance, all three provider overrides were 1 s. First request: HTTP 502, three TTFT timeouts, all channels open. Immediate next request: exactly one real attempt on A, the earliest-expiring cooldown; it also timed out. Admission was verified; successful recovery was not. |
| Four routing strategies and override precedence | Actual completed requests: default `adaptive → C`; model override `strict_priority → A`; session override `cost_first → C`; request-header override `speed_first → C`. Logs recorded each effective strategy. Overrides were layered in that order, retaining the preceding settings. |
| Actual `omp` workflow | Five sequential real read-tool calls, six assistant responses, final `ROUTER_LIVE_OK` marker and normal final stop. No source/response contents are included. |
| Tiny reasoning output budget | A real request with `max_completion_tokens: 1` still returned nonempty content and reported six completion tokens. It did not produce an empty response, so it does not verify empty-stream failover or budget enforcement by the upstream. |

### Limits on fault coverage

The final live calls verified induced deadline failover, a real hedge race, neutral cancellation, and all-cooldown admission. They did **not** encounter fake HTTP-200 empty content, a pre-content `[DONE]`, malformed SSE, a midstream EOF, HTTP 429/Retry-After, or a genuine upstream 5xx. Those fault paths are not certified by this deployment evidence. No 15/30/60-minute exploration or metric-aging interval elapsed; timed exploration, idle decay and cooldown-expiry recovery are not demonstrated here. Probe-disabled status and real-request fallback were observed; automatic active probes were not tested. The output was too short for a meaningful net-TPS/cooldown sample.

An earlier-build paired run encountered three natural A response-header timeouts (HTTP 502, about 10 seconds each). Those observations have their own earlier SHA in `evidence.json` and are excluded from this final comparison. A separate earlier hedge-cancellation regression was fixed before the final-build cases above. Canceled/failed attempts can consume tokens without returning usage; their charges are unknown and excluded from estimates.

## Repeat the paired requests

Run two instances of the same binary on separate loopback ports. Give the fixed instance only A and the adaptive instance A, B and C in priority order. Use three valid channel credentials for one model with the same protocol. For this deployment, B and C shared a host, C had a 0.2 price multiplier, and A and B had 1.0. Each instance used its own in-memory routing state. Configure both instances with the following policy and a 7.2 CNY/USD estimate.

```yaml
routing:
  default_strategy: adaptive
  connect_header_timeout: 10s
  first_token_timeout_standard: 20s
  first_token_timeout_reasoning: 60s
  stream_idle_timeout_sec: 60
  max_retries: 2
  hedge_delay: 6s
  probing:
    active_health_probe: false
```

The following loop reproduces the request bodies and alternating arm order, but runs all ten pairs in one batch. The recorded experiment used two command batches (pairs 1–5, then 6–10) without restarting either gateway. Start both gateways from a fresh process and run from a private directory. Each call uses a distinct session ID. The prompt, model, output budget and per-attempt deadlines remain identical across arms; learned state persists between calls and batches.

```sh
FIXED=http://127.0.0.1:19831
ADAPTIVE=http://127.0.0.1:19832
body='{"model":"gpt-6.2-sol","messages":[{"role":"user","content":"Reply with exactly the two words: route ready."}],"stream":true,"stream_options":{"include_usage":true},"max_completion_tokens":128}'
for pair in 1 2 3 4 5 6 7 8 9 10; do
  case "$pair" in 1|3|5|7|9) order="fixed adaptive" ;; *) order="adaptive fixed" ;; esac
  for arm in $order; do
    case "$arm" in fixed) origin=$FIXED ;; adaptive) origin=$ADAPTIVE ;; esac
    id="$pair-$arm"
    curl --disable --silent --show-error --no-buffer --http1.0 --noproxy '*' \
      --max-time 120 --trace-time --trace "$id.trace" -o "$id.sse" \
      -w '%{http_code} %{time_total}\n' -H 'Content-Type: application/json' \
      -H "X-Session-Id: $id" --data-binary "$body" "$origin/v1/chat/completions"
    curl --disable --silent --noproxy '*' "$origin/api/logs" > "$id.logs.json"
  done
done
```

For each call, use `=> Send header` in the curl trace as time zero. Reassemble the payload bytes from `<= Recv data` records and use the receive time of the record containing the end of the first semantic SSE data line and the `[DONE]` line. A text delta, reasoning delta or tool-call delta supplies semantic content. A final completion requires a terminal marker and an answer in this workload. Extract attempts and estimated CNY from the corresponding entry in `/api/logs`. A canceled competitor can consume upstream tokens outside the reported estimate. Local traces can contain request and response data.

To repeat the extra cases, use separate processes/configurations so induced timeouts do not contaminate the paired arms. Set `default_strategy: strict_priority` and `hedge_delay: 3s` for the prime-question hedge. Add `reasoning_effort: high` and ask `Work out the smallest prime number above 10000000000 and return only the number.` For induced failover set only A's `ttft_timeout_sec: 1`; for all-cooldown admission set it on all three channels and make two consecutive requests. Keep healthy real endpoints/credentials unchanged. These intentionally tight **legacy per-provider overrides** are experimental controls, not recommended production deadlines.

For override precedence, issue completed short requests after each step: no override; `POST /api/strategy` with `{"scope":"model","target":"gpt-6.2-sol","strategy":"strict_priority"}`; then `{"scope":"session","target":"override-evidence","strategy":"cost_first"}` using `X-Session-Id: override-evidence`; then add `X-Router-Strategy: speed_first` to that same session. Inspect the effective strategy and winner in request logs, not only the control endpoint's success response.

For cache protection, keep one session ID for three growing conversation turns, followed by two requests with a system message containing `background ` repeated 3,300 times and a short `Reply ready.` user message. Repeat once more with the strict-priority header. The router's byte-based estimate exceeds 8,000 even though the provider tokenizer reports fewer tokens. For client cancellation, use `curl --max-time 0.25` and compare health, EMA and success-rate fields before/after. For tools, force function `route_probe` with required string property `status`, enum `ready`, and concatenate streamed `function.arguments` before JSON parsing.

## Sustained agent workload on the pre-release build

Two earlier runs per arm used `omp` with `gpt-6.2-sol` over the Responses API. Each fresh session investigated six local Go source sections in sequence, made follow-up read-tool calls, and returned an evidence table. The prompt required the final marker `INVESTIGATION_COMPLETE`. The task clock includes inference, tool execution, and the client. The two rounds ran in opposing order. These measurements used the earlier routing implementation and its deployment-specific timeout overrides.

| Arm | Wall time, round 1 / 2 (s) | Upstream attempts, round 1 / 2 | Final report | Estimated CNY, round 1 / 2 |
| --- | ---: | ---: | ---: | ---: |
| Fixed A | 104.42 / 110.94 | 16 / 13 | 2/2 | 1.0348 / 0.9810 |
| Fixed B | 53.61 / 42.26 | 10 / 12 | 2/2 | 2.6442 / 3.5115 |
| Fixed C | 55.51 / 240.29 | 12 / 15 | 1/2 | 0.0976 / 0.0627 |
| Adaptive | 55.66 / 68.62 | 16 / 13 | 2/2 | 1.1681 / 1.1117 |

The second fixed-C run ended after 240.29 s with 13 successful requests, two HTTP 502 responses and a pending tool call. The client process exited zero without the final report. Fixed B completed both runs faster than adaptive and had the highest estimated spend. Both adaptive runs used A throughout. Each arm generated a different sequence and count of requests. These are raw historical agent-task observations, not a controlled same-request speed comparison or evidence of a per-request speedup. Variation in model output and tool-call count contributes to these wall times. [Per-task evidence](pre-release-tasks.csv)
