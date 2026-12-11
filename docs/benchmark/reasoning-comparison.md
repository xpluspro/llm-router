# Reasoning comparison: fixed C and adaptive A/B/C

## Result

On 2026-12-11, both fresh instances completed all ten real matched reasoning requests with the expected answer and a terminal SSE `[DONE]`. Fixed C used only C (`micu-cheap`); adaptive A/B/C selected C for all ten winning responses. Adaptive also launched a hedge to A on two requests after the configured six-second delay; C won both races and the A attempts were canceled.

| Measure | Fixed C (micu-cheap) | Adaptive A/B/C |
| --- | ---: | ---: |
| Correct completed responses | 10/10 | 10/10 |
| Median client-observed TTFT | 4.734 s | 4.485 s |
| Median terminal `[DONE]` duration | 4.909 s | 4.669 s |
| Winning channel | C: 10 | C: 10 |
| Requests with a hedge attempt | 0 | 2 |

The medians describe this short sample. Since adaptive selected the same winning channel on every request, the small difference between medians is not evidence of an adaptive routing advantage. This comparison does not establish reliability, cost, or latency rankings for other prompts, workloads, or times.

Every per-pair measurement, in alternating execution order, is archived in [`ui/benchmark.json`](../../ui/benchmark.json). That file contains only pair number, arm, completion, and elapsed timings; it omits request IDs, response IDs, prompt contents, traces, and provider endpoints.

## Method

- Model: `gpt-6.2-astra`; Chat Completions streaming API; `reasoning_effort: high`; `max_completion_tokens: 512`.
- Each pair sent the identical request body to both arms. The task asks for the probability that two books selected without replacement are both novels, given 12 books with 5 novels. A response counted as complete only when curl received HTTP 200, the assembled text contained the expected exact final answer `ANSWER: 5/33`, and the stream ended with `[DONE]`.
- Ten sequential pairs were interleaved: odd pairs ran fixed then adaptive; even pairs ran adaptive then fixed. Sessions were separate for each request. The two same-binary processes had fresh, independent in-memory state and used the deployed executable with SHA-256 `7144eed5c27511bcaf248faf9a72cd21a2796db7a852a9e64a8e96f46dc8c537`. The fixed process had only C configured; the adaptive process had A, B and C. Active health probes were disabled. The daily listener on port 8080 was not used.
- TTFT is client-observed elapsed time from curl's `=> Send header` event to the receive record containing the first complete SSE data line with nonempty semantic output (text, reasoning, or tool-call data). Starting at the original request send means it includes time spent in retries or hedging, rather than measuring only the winning upstream attempt. Duration is elapsed time from the same send event to the trace receive record containing the complete `[DONE]` marker.
- Medians are computed only from requests meeting the completion rule. For ten completions, the median is the arithmetic mean of the fifth and sixth sorted values. Both measures come from local curl trace timestamps; their resolution is one curl receive record, not upstream token emission time.
- Adaptive's two extra attempts were hedges: C remained the winner and the A attempt was canceled. C won all ten requests in both arms. No attempt-level charges or provider invoices are published.

The earlier selection of C came from a separate, independent agent-task sample in which fixed C completed 1/2 tasks while fixed A and B each completed 2/2. That historical workload had different requests and is not pooled with these matched measurements.
