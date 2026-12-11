import { randomBytes } from "node:crypto";
import {
  createAssistantMessageEventStream,
  type AssistantMessageEventStream,
  type AssistantMessage,
  type AssistantMessageEvent,
  type Context,
  type Model,
  type SimpleStreamOptions,
} from "@oh-my-pi/pi-ai";
import { isPreResponseTransportFailure, openAttempt, type ChannelConfig } from "./adapters.js";
import type { ChannelsConfig } from "./index.js";
import { getState, type RouterState } from "./state.js";
import { classifyFailure, type Failure } from "./failure.js";

const HEADER_TIMEOUT_MS = 10_000;

/** Estimate request text and tool definitions, not the model's maximum context size. */
export function estimateInputTokens(context: Context): number {
  function characters(value: unknown): number {
    if (typeof value === "string") return value.length;
    if (Array.isArray(value)) return value.reduce((total, item) => total + characters(item), 0);
    if (!value || typeof value !== "object") return 0;
    let count = 0;
    for (const [key, child] of Object.entries(value)) {
      // Image payloads are base64, not text tokens.
      if (key !== "type" && key !== "data" && key !== "timestamp" && key !== "usage") count += characters(child);
    }
    return count;
  }
  let count = characters(context.systemPrompt) + characters(context.tools);
  for (const message of context.messages) count += characters(message.content);
  return Math.ceil(count / 4);
}

/** Time allowed until meaningful output, including the prompt-size allowance. */
export function firstContentTimeoutMs(inputTokens: number, reasoning: boolean): number {
  return Math.min(120_000, (reasoning ? 45_000 : 20_000) + Math.floor(inputTokens / 10_000) * 4_000);
}

function errorMessage(model: Model, error: unknown, aborted = false, partial?: AssistantMessage): AssistantMessage {
  return {
    ...(partial ?? {
      role: "assistant",
      content: [],
      api: model.api,
      provider: model.provider,
      model: model.id,
      timestamp: Date.now(),
      usage: {
        input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0,
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
      },
    }),
    stopReason: aborted ? "aborted" : "error",
    errorMessage: error instanceof Error ? error.message : String(error),
  };
}

function meaningful(event: AssistantMessageEvent): boolean {
  switch (event.type) {
    case "text_delta":
    case "thinking_delta":
    case "toolcall_delta": return event.delta.length > 0;
    case "text_end":
    case "thinking_end": return event.content.length > 0;
    case "toolcall_start":
    case "toolcall_end":
    case "image_end": return true;
    default: return false;
  }
}

export interface RouterRuntime {
  openAttempt: typeof openAttempt;
  state: RouterState;
  now: () => number;
  setTimer: (callback: () => void, milliseconds: number) => NodeJS.Timeout;
  clearTimer: (timer: NodeJS.Timeout) => void;
}

// Only evidence attributable to the upstream may change process-wide route health.
// A fetch rejection can also be DNS, a proxy, or a disconnected local network.
interface AttemptFault { label: string; health?: Failure }

function attemptFault(error: unknown, headers: Record<string, string | null> | undefined, status: number | undefined, now: number): AttemptFault {
  if (isPreResponseTransportFailure(error)) return { label: "连接失败（未收到 HTTP 响应）" };
  const sdkStatus = error && typeof error === "object" && "errorStatus" in error ? error.errorStatus : undefined;
  if (typeof sdkStatus === "number" && sdkStatus >= 400 && sdkStatus <= 599) status = sdkStatus;
  const health = classifyFailure(error, headers, status, now);
  const label = status === undefined ? "请求或 SDK 错误（无 HTTP 状态）" : `HTTP ${status}`;
  // A shared forward proxy can return the same 502 for every provider while offline.
  if (health.kind !== "other" || status === 401 || status === 403) return { label, health };
  return { label };
}

function createProbe(runtime: Partial<RouterRuntime>) {
  const open = runtime.openAttempt ?? openAttempt;
  const now = runtime.now ?? Date.now;
  const setTimer = runtime.setTimer ?? setTimeout;
  const clearTimer = runtime.clearTimer ?? clearTimeout;
  return async function probe(channel: ChannelConfig, model: Model, options: SimpleStreamOptions): Promise<AttemptFault | undefined> {
    const controller = new AbortController();
    const { promise: stopped, reject } = Promise.withResolvers<never>();
    void stopped.catch(() => undefined);
    controller.signal.addEventListener("abort", () => reject(controller.signal.reason), { once: true });
    const onAbort = () => controller.abort(options.signal?.reason ?? new Error("Request aborted"));
    options.signal?.addEventListener("abort", onAbort, { once: true });
    const timer = setTimer(() => controller.abort(new Error("Recovery probe timed out")), firstContentTimeoutMs(0, channel.isReasoning ?? model.reasoning ?? false));
    let headers: Record<string, string | null> | undefined;
    let status: number | undefined;
    let iterator: AsyncIterator<AssistantMessageEvent> | undefined;
    try {
      if (options.signal?.aborted) onAbort();
      if (controller.signal.aborted) throw controller.signal.reason;
      const nonce = randomBytes(2).toString("hex");
      const context: Context = {
        messages: [{ role: "user", content: `Reply OK: ${nonce}`, timestamp: now() }],
      };
      iterator = open(channel, model, context, {
        signal: controller.signal,
        maxTokens: (channel.isReasoning ?? model.reasoning) ? 25 : 5,
        reasoning: options.reasoning,
      }, (h, s) => { headers = h; status = s; })[Symbol.asyncIterator]();
      while (true) {
        const result = await Promise.race([iterator.next(), stopped]);
        if (result.done) break;
        if (result.value.type === "error") return attemptFault(result.value.error, headers, status, now());
        if (result.value.type === "done") break;
        if (meaningful(result.value)) return undefined;
      }
      return { label: "复检无输出" };
    } catch (error) {
      return controller.signal.aborted ? { label: "复检取消或超时" } : attemptFault(error, headers, status, now());
    } finally {
      clearTimer(timer);
      options.signal?.removeEventListener("abort", onAbort);
      controller.abort();
      if (iterator?.return) void Promise.resolve(iterator.return()).catch(() => undefined);
    }
  };
}

export async function recoverBalance(channel: ChannelConfig, model: Model, options: SimpleStreamOptions = {}, runtime: Partial<RouterRuntime> = {}): Promise<string> {
  const state = runtime.state ?? getState();
  if (!state.isBalanceBlocked(channel.apiKeyEnv)) return `${channel.id} 未因余额不足暂停`;
  if (!state.beginBalanceCheck(channel.apiKeyEnv)) return `${channel.id} 正在复检`;
  const failure = await createProbe(runtime)(channel, model, options);
  state.endBalanceCheck(channel.apiKeyEnv, !failure && !options.signal?.aborted);
  return state.isBalanceBlocked(channel.apiKeyEnv) ? `${channel.id} 仍暂停：复检未通过` : `${channel.id} 余额复检通过，已恢复`;
}

export function createRoutedStream(runtime: Partial<RouterRuntime> = {}) {
  const open = runtime.openAttempt ?? openAttempt;
  const now = runtime.now ?? Date.now;
  const setTimer = runtime.setTimer ?? setTimeout;
  const clearTimer = runtime.clearTimer ?? clearTimeout;
  const probe = createProbe(runtime);

  return function route(
    model: Model,
    context: Context,
    options: SimpleStreamOptions,
    channels: ChannelsConfig,
    sessionId?: string,
    onCommit?: (channel: string) => void,
  ): AssistantMessageEventStream {
    const output = createAssistantMessageEventStream();
    const state = runtime.state ?? getState();
    const logical = channels.models[model.id];
    const inputTokens = estimateInputTokens(context);
    void (async () => {
      if (!logical?.channels.length) throw new Error(`No channels configured for '${model.id}'`);
      const stickyId = state.sticky(model.id, sessionId, now());
      const sticky = logical.channels.find((channel) => channel.id === stickyId);
      const preferred = sticky ? [sticky, ...logical.channels.filter(channel => channel !== sticky)] : logical.channels;
      const startedAt = now();
      const ordered = [...preferred].sort((a, b) => Number(state.isSlow(model.id, a.id, startedAt)) - Number(state.isSlow(model.id, b.id, startedAt)));
      let attempts: Map<string, string> | undefined;
      const recordedFailures = new Set<string>();
      const exhausted = new Set<string>();
      let timeoutMultiplier = 1;
      while (true) {
        let eligible = 0;
        let timedOut = 0;
        for (const channel of ordered) {
          if (options.signal?.aborted) throw options.signal.reason ?? new Error("Request aborted");
          if (exhausted.has(channel.id) || state.isBalanceBlocked(channel.apiKeyEnv) || state.isCooling(model.id, channel.id, now())) continue;
          if (state.needsProbe(model.id, channel.id)) {
            const lease = state.beginProbe(model.id, channel.id, now());
            if (lease === undefined) continue;
            const failure = await probe(channel, model, options);
            if (failure) (attempts ??= new Map()).set(channel.id, failure.label);
            state.endProbe(model.id, channel.id, lease, options.signal?.aborted || (failure && !failure.health) ? undefined : !failure, now(), failure?.health, channel.apiKeyEnv);
            if (failure || state.isBalanceBlocked(channel.apiKeyEnv)) continue;
          }
          if (options.signal?.aborted) throw options.signal.reason ?? new Error("Request aborted");
          const revision = state.revision(model.id, channel.id);
          const controller = new AbortController();
          const { promise: stopped, reject } = Promise.withResolvers<never>();
          void stopped.catch(() => undefined);
          controller.signal.addEventListener("abort", () => reject(controller.signal.reason), { once: true });
          const onAbort = () => controller.abort(options.signal?.reason ?? new Error("Request aborted"));
          options.signal?.addEventListener("abort", onAbort, { once: true });
          const reasoning = channel.isReasoning ?? logical.reasoning ?? false;
          const contentBudget = Math.min(120_000, firstContentTimeoutMs(inputTokens, reasoning) * timeoutMultiplier);
          const headerBudget = Math.min(120_000, (channel.headerTimeoutMs ?? (reasoning ? firstContentTimeoutMs(inputTokens, reasoning) : HEADER_TIMEOUT_MS)) * timeoutMultiplier);
          eligible++;
          let expiredBudget: number | undefined;
          const expire = (budget: number, reason: string) => {
            if (controller.signal.aborted) return;
            expiredBudget = budget;
            controller.abort(new Error(reason));
          };
          const headerTimer = setTimer(() => expire(headerBudget, "等待响应头超时"), headerBudget);
          const contentTimer = setTimer(() => expire(contentBudget, "等待首个输出超时"), contentBudget);
          const clearDeadlines = () => {
            clearTimer(headerTimer);
            clearTimer(contentTimer);
          };
          let committed = false;
          let firstContentAt = 0;
          let partial: AssistantMessage | undefined;
          const buffered: AssistantMessageEvent[] = [];
          let iterator: AsyncIterator<AssistantMessageEvent> | undefined;
          let responseHeaders: Record<string, string | null> | undefined;
          let responseStatus: number | undefined;
          const noteFailure = (error: unknown) => {
            const fault: AttemptFault = controller.signal.aborted ? { label: controller.signal.reason.message } : attemptFault(error, responseHeaders, responseStatus, now());
            (attempts ??= new Map()).set(channel.id, fault.label);
            if (fault.health && !recordedFailures.has(channel.id)) {
              recordedFailures.add(channel.id);
              state.recordFailure(model.id, channel.id, now(), fault.health, channel.apiKeyEnv);
            }
          };
          try {
            if (options.signal?.aborted) onAbort();
            if (controller.signal.aborted) throw controller.signal.reason;
            state.touchSticky(model.id, sessionId, channel.id, now());
            iterator = open(channel, model, context, { ...options, signal: controller.signal }, (h, s) => {
              clearTimer(headerTimer);
              responseHeaders = h;
              responseStatus = s;
            })[Symbol.asyncIterator]();
            while (true) {
              const next = await Promise.race([iterator.next(), stopped]);
              if (next.done) throw new Error(`Channel '${channel.id}' ended without a terminal event`);
              const event = next.value;
              if (event.type === "error") {
                if (options.signal?.aborted) {
                  const message = errorMessage(model, options.signal?.reason ?? event.error.errorMessage ?? "Request aborted", true, event.error);
                  output.push({ type: "error", reason: "aborted", error: message });
                  output.end(message);
                  return;
                }
                if (committed) {
                  noteFailure(event.error);
                  output.push(event);
                  output.end(event.error);
                  return;
                }
                throw event.error;
              }
              if (event.type === "done") {
                if (!committed) throw new Error(`Channel '${channel.id}' returned no content`);
                clearDeadlines();
                state.recordSuccess(model.id, channel.id, now() - firstContentAt, event.message.usage.tokensMissing ? 0 : event.message.usage.output, revision, now());
                if (inputTokens > 8_000 && channel !== logical.channels[0] && !state.isSlow(model.id, channel.id, now()) && !state.needsProbe(model.id, channel.id)) {
                  state.rememberBackup(model.id, sessionId, channel.id, now());
                }
                output.push(event);
                output.end(event.message);
                return;
              }
              partial = event.partial;
              if (!committed && meaningful(event)) {
                committed = true;
                firstContentAt = now();
                clearDeadlines();
                onCommit?.(channel.id);
                for (const pending of buffered) output.push(pending);
                buffered.length = 0;
              }
              if (committed) output.push(event);
              else buffered.push(event);
            }
          } catch (error) {
            if (options.signal?.aborted) {
              const message = errorMessage(model, options.signal.reason ?? error, true, partial);
              output.push({ type: "error", reason: "aborted", error: message });
              output.end(message);
              return;
            }
            noteFailure(error);
            if (!committed && expiredBudget !== undefined) {
              timedOut++;
              if (expiredBudget >= 120_000) exhausted.add(channel.id);
            }
            if (committed) {
              const message = errorMessage(model, error, false, partial);
              output.push({ type: "error", reason: "error", error: message });
              output.end(message);
              return;
            }
          } finally {
            clearDeadlines();
            options.signal?.removeEventListener("abort", onAbort);
            controller.abort();
            if (iterator?.return) void Promise.resolve(iterator.return()).catch(() => undefined);
          }
        }
        if (eligible > 0 && timedOut === eligible) {
          timeoutMultiplier *= 2;
          continue;
        }
        break;
      }
      if (options.signal?.aborted) throw options.signal.reason ?? new Error("Request aborted");
      const rows = state.snapshot(model.id, logical.channels, now());
      throw new Error(`无可用渠道：${rows.map(row => {
        const cause = attempts?.get(row.channel);
        if (row.state === "ready" && cause) return `${row.channel} ${cause}（未熔断）`;
        return `${row.channel} ${describeHealth(row)}${cause ? ` [${cause}]` : ""}`;
      }).join("；")}`);
    })().catch((error: unknown) => {
      const aborted = options.signal?.aborted ?? false;
      const message = errorMessage(model, error, aborted);
      output.push({ type: "error", reason: aborted ? "aborted" : "error", error: message });
      output.end(message);
    });
    return output;
  };
}

export const routedStream = createRoutedStream();

function describeHealth(row: {state: string; cooldown: number; reason?: Failure["kind"]}): string {
  if (row.state === "balance") return "余额不足，充值后手动复检";
  const reason = row.reason === "rate" ? "限流" : row.reason === "quota" ? "额度受限" : "冷却";
  if (row.cooldown > 0) return `${reason} ${Math.ceil(row.cooldown / 1000)}s 后可重试`;
  return row.state === "ready" ? "就绪" : row.state === "probing" ? "复检中" : "待复检";
}

/** Include only this session's sticky route; health remains shared process-wide. */
export function formatStatus(model: string, channels: ChannelsConfig, sessionId?: string, compact = false, lastChannel?: string): string {
  const config = channels.models[model];
  if (!config) return `Smart Provider: unknown model '${model}'.`;
  const state = getState();
  const sticky = state.sticky(model, sessionId);
  const rows = state.snapshot(model, config.channels);
  const preferred = rows.find(row => row.channel === sticky && row.state === "ready") ?? rows.find(row => row.state === "ready");
  const actual = lastChannel ? `最近出流 ${lastChannel}` : "尚未出流";
  const alerts = rows.filter(row => row.state === "balance" || row.reason === "rate" || row.reason === "quota").map(row => `${row.channel} ${describeHealth(row)}`);
  const summary = [`Router`, actual, ...alerts, model, `${sticky && preferred?.channel === sticky ? "会话绑定" : "健康首选"} ${preferred?.channel ?? "—"}`, `${rows.filter(row => row.state === "ready").length}/${rows.length} 就绪`].join(" · ");
  if (compact) return summary;
  const width = Math.max(4, ...rows.map(row => row.channel.length));
  const lines = rows.map((row, index) => {
    const health = describeHealth(row);
    const rate = row.tps === undefined ? "无样本" : `${row.tps.toFixed(1)} tok/s`;
    return `${index + 1}  ${row.channel.padEnd(width)}  ${health}  ·  ${rate}`;
  });
  return [summary, ...lines].join("\n");
}
