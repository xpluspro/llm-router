import {
  createAssistantMessageEventStream,
  type AssistantMessage,
  type AssistantMessageEvent,
  type AssistantMessageEventStream,
  type Context,
  type Model,
  type SimpleStreamOptions,
} from "@oh-my-pi/pi-ai";
import { failedToConnect, isPreResponseTransportFailure, openAttempt, transportCode, type ChannelConfig } from "./adapters.js";
import type { ChannelsConfig } from "./index.js";
import { classifyFailure, type Failure } from "./failure.js";
import { getState, type RouterState, type SessionUsage } from "./state.js";

export const FIRST_CONTENT_TIMEOUT_MS = 120_000;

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

function usefulDelta(event: AssistantMessageEvent): boolean {
  return (event.type === "text_delta" || event.type === "thinking_delta" || event.type === "toolcall_delta") &&
    event.delta.length > 0;
}

function meaningful(event: AssistantMessageEvent): boolean {
  switch (event.type) {
    case "text_end":
    case "thinking_end": return event.content.length > 0;
    case "toolcall_start":
    case "toolcall_end":
    case "image_end": return true;
    default: return usefulDelta(event);
  }
}

const RETRY_DELAYS = [2000, 5000, 10000, 30000];

export interface RouterRuntime {
  waiting: (attempt?: number, delay?: number) => void;
  openAttempt: typeof openAttempt;
  state: RouterState;
  now: () => number;
  setTimer: (callback: () => void, milliseconds: number) => NodeJS.Timeout;
  clearTimer: (timer: NodeJS.Timeout) => void;
}

interface AttemptFault {
  label: string;
  failure: Failure;
  cool: boolean;
}

function attemptFault(
  error: unknown,
  headers: Record<string, string | null> | undefined,
  status: number | undefined,
  now: number,
  timeout: Error | undefined,
): AttemptFault {
  if (timeout) return { label: timeout.message, failure: { kind: "other" }, cool: true };
  if (isPreResponseTransportFailure(error)) {
    const code = transportCode(error);
    return { label: `连接失败（未收到 HTTP 响应）${code ? ` ${code}` : ""}`, failure: { kind: "other" }, cool: false };
  }
  const sdkStatus = error && typeof error === "object" && "errorStatus" in error ? error.errorStatus : undefined;
  if (typeof sdkStatus === "number" && sdkStatus >= 400 && sdkStatus <= 599) status = sdkStatus;
  const failure = classifyFailure(error, headers, status, now);
  if (status === 400) return { label: "HTTP 400", failure, cool: false };
  const label = status !== undefined
    ? `HTTP ${status}`
    : error instanceof Error && error.message
      ? error.message
      : "上游连接中断或无输出";
  return { label, failure, cool: true };
}

export function recoverBalance(channel: ChannelConfig, runtime: Partial<RouterRuntime> = {}): string {
  const state = runtime.state ?? getState();
  return state.clearBalanceBlock(channel.apiKeyEnv)
    ? `${channel.id} 已解除余额暂停，下次请求直接恢复`
    : `${channel.id} 未因余额不足暂停`;
}

export function createRoutedStream(runtime: Partial<RouterRuntime> = {}) {
  const open = runtime.openAttempt ?? openAttempt;
  const now = runtime.now ?? Date.now;
  const setTimer = runtime.setTimer ?? setTimeout;
  const clearTimer = runtime.clearTimer ?? clearTimeout;

  function wait(ms: number, signal?: AbortSignal) {
    const { promise, resolve } = Promise.withResolvers<void>();
    const finish = () => {
      clearTimer(timer);
      signal?.removeEventListener("abort", finish);
      resolve();
    };
    const timer = setTimer(finish, ms);
    signal?.addEventListener("abort", finish, { once: true });
    if (signal?.aborted) finish();
    return promise;
  }

  return function route(
    model: Model,
    context: Context,
    options: SimpleStreamOptions,
    channels: ChannelsConfig,
    _sessionId?: string,
    onCommit?: (channel: string) => void,
  ): AssistantMessageEventStream {
    const output = createAssistantMessageEventStream();
    const state = runtime.state ?? getState();
    const logical = channels.models[model.id];
    void (async () => {
      if (!logical?.channels.length) throw new Error(`No channels configured for '${model.id}'`);
      const startedAt = now();
      const allowed = state.allowExpensive ? logical.channels : logical.channels.filter(c => c.tier !== "expensive");
      if (!allowed.length) throw new Error("仅剩高价渠道，已由 /router 成本保护拦截");
      const ordered = [...allowed].sort(
        (a, b) => Number(state.isSlow(model.id, a.id, startedAt)) - Number(state.isSlow(model.id, b.id, startedAt)),
      );
      let attempts: Map<string, string> | undefined;

      // One recovery POST per backoff, never a second sweep of paid tiers.
      const reconnect = new Set<ChannelConfig>();
      let retries = 0;
      let deadline = 0;
      for (let index = 0; ; index++) {
        let channel = ordered[index];
        if (!channel) {
          if (!reconnect.size || options.signal?.aborted) break;
          if (!deadline) deadline = now() + 10 * 60_000;
          const delay = RETRY_DELAYS[retries] ?? 60_000;
          if (now() + delay >= deadline) break;
          channel = reconnect.values().next().value!;
          reconnect.delete(channel);
          retries++;
          try {
            runtime.waiting?.(retries, delay);
            await wait(delay, options.signal);
          } finally {
            runtime.waiting?.();
          }
          if (now() >= deadline) break;
        }
        if (options.signal?.aborted) throw options.signal.reason ?? new Error("Request aborted");
        if (state.isBalanceBlocked(channel.apiKeyEnv) || state.isCooling(model.id, channel.id, now())) continue;

        const revision = state.revision(model.id, channel.id);
        const controller = new AbortController();
        const { promise: stopped, reject } = Promise.withResolvers<never>();
        void stopped.catch(() => undefined);
        controller.signal.addEventListener("abort", () => reject(controller.signal.reason), { once: true });
        const onAbort = () => controller.abort(options.signal?.reason ?? new Error("Request aborted"));
        options.signal?.addEventListener("abort", onAbort, { once: true });

        // Keep the first-content/recovery cap even when the idle limit is off.
        const idleMs = state.idleMs;
        const firstMs = deadline ? Math.min(FIRST_CONTENT_TIMEOUT_MS, deadline - now()) : FIRST_CONTENT_TIMEOUT_MS;
        let idleUntil = 0;
        let timeout: Error | undefined;
        const expire = () => {
          if (controller.signal.aborted) return;
          // Progress only moves the deadline forward. Re-arm for the remaining
          // gap here instead of allocating a new timer for every token.
          if (idleUntil) {
            const remaining = idleUntil - now();
            if (remaining > 0) {
              timer = setTimer(expire, remaining);
              return;
            }
          }
          timeout = new Error(idleUntil ? "ETIMEDOUT: 上游输出空闲超时" : "ETIMEDOUT: 等待首个输出超时");
          controller.abort(timeout);
        };
        let timer = setTimer(expire, idleMs > 0 ? Math.min(firstMs, idleMs) : firstMs);

        let request: SessionUsage | undefined;
        let committed: SessionUsage | undefined;
        let finalUsage: AssistantMessage["usage"] | undefined;
        let firstContentAt = 0;
        let partial: AssistantMessage | undefined;
        const buffered: AssistantMessageEvent[] = [];
        let iterator: AsyncIterator<AssistantMessageEvent> | undefined;
        let responseHeaders: Record<string, string | null> | undefined;
        let responseStatus: number | undefined;

        const recordFault = (error: unknown) => {
          const fault = attemptFault(error, responseHeaders, responseStatus, now(), timeout);
          if (!committed && !timeout && !responseHeaders && responseStatus === undefined &&
              channel.tier !== "expensive" && isPreResponseTransportFailure(error) &&
              (failedToConnect(error) || transportCode(error))) reconnect.add(channel);
          (attempts ??= new Map()).set(channel.id, fault.label);
          if (fault.cool) state.recordFailure(model.id, channel.id, now(), fault.failure, channel.apiKeyEnv);
        };

        try {
          if (options.signal?.aborted) onAbort();
          if (controller.signal.aborted) throw controller.signal.reason;
          const attemptStartedAt = now();
          iterator = open(channel, model, context, { ...options, signal: controller.signal }, (h, s) => {
            responseHeaders = h;
            responseStatus = s;
          }, () => { request = state.recordRequest(model.id, channel, now()); })[Symbol.asyncIterator]();

          while (true) {
            const next = await Promise.race([iterator.next(), stopped]);
            controller.signal.throwIfAborted();
            if (next.done) throw new Error(`Channel '${channel.id}' ended without a terminal event`);
            const event = next.value;
            if (event.type === "error") {
              finalUsage = event.error.usage;
              if (options.signal?.aborted) {
                const message = errorMessage(model, options.signal.reason ?? event.error.errorMessage ?? "Request aborted", true, event.error);
                output.push({ type: "error", reason: "aborted", error: message });
                output.end(message);
                return;
              }
              if (committed) {
                recordFault(event.error);
                const message = event.reason === "aborted" || event.error.stopReason === "aborted"
                  ? errorMessage(model, event.error.errorMessage ?? "Upstream connection aborted", false, event.error)
                  : event.error;
                output.push({ type: "error", reason: "error", error: message });
                output.end(message);
                return;
              }
              throw event.error;
            }
            if (event.type === "done") {
              finalUsage = event.message.usage;
              if (!committed) throw new Error(`Channel '${channel.id}' returned no content`);
              const finishedAt = now();
              state.recordSuccess(
                model.id,
                channel.id,
                finishedAt - firstContentAt,
                event.message.usage.tokensMissing ? 0 : event.message.usage.output,
                revision,
                finishedAt,
                committed,
              );
              output.push(event);
              output.end(event.message);
              return;
            }
            partial = event.partial;
            if (!committed && meaningful(event)) {
              firstContentAt = now();
              if (idleMs > 0) idleUntil = firstContentAt + idleMs;
              else clearTimer(timer);
              committed = state.recordCommit(model.id, channel, firstContentAt - attemptStartedAt, firstContentAt, request);
              onCommit?.(channel.id);
              for (const pending of buffered) output.push(pending);
              buffered.length = 0;
            } else if (idleUntil && usefulDelta(event)) {
              idleUntil = now() + idleMs;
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
          recordFault(error);
          if (committed) {
            const message = errorMessage(model, timeout ?? error, false, partial);
            // A stream stall is not an HTTP rejection; allow agent_end to resume.
            if (timeout) delete message.errorStatus;
            output.push({ type: "error", reason: "error", error: message });
            output.end(message);
            return;
          }
        } finally {
          clearTimer(timer);
          const row = request ?? committed;
          if (row) {
            const usage = finalUsage ?? partial?.usage;
            const tokens = usage && !usage.tokensMissing ? usage.totalTokens ||
              (usage.input + usage.output + usage.cacheRead + usage.cacheWrite) : undefined;
            state.settle(row, tokens || undefined, Boolean(committed));
          }
          options.signal?.removeEventListener("abort", onAbort);
          controller.abort();
          if (iterator?.return) void Promise.resolve(iterator.return()).catch(() => undefined);
        }
      }

      if (options.signal?.aborted) throw options.signal.reason ?? new Error("Request aborted");
      const rows = state.snapshot(model.id, allowed, now());
      throw new Error(`无可用渠道：${rows.map(row => {
        const cause = attempts?.get(row.channel);
        if (row.state === "ready" && cause) return `${row.channel} ${cause}（未冷却）`;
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

function describeHealth(row: { state: string; cooldown: number; reason?: Failure["kind"] }): string {
  if (row.state === "balance") return "余额不足，充值后在 /router 选择渠道解锁";
  const reason = row.reason === "rate" ? "限流" : row.reason === "quota" ? "额度受限" : "冷却";
  if (row.cooldown > 0) return `${reason} ${Math.ceil(row.cooldown / 1000)}s 后可重试`;
  return row.state === "slow" ? "低速降级" : "就绪";
}

interface StatusOptions {
  state?: RouterState;
  compact?: boolean;
  color?: boolean;
  columns?: number;
}

function usageInfo(state: RouterState, row: SessionUsage) {
  const balance = state.balances.peek(row);
  const blocked = state.isBalanceBlocked(row.apiKeyEnv);
  const usd = balance?.value.kind === "usd" ? balance.value.usd : undefined;
  const amount = usd !== undefined ? `$${usd.toFixed(2)}` : balance ? "不限额" : "余额未知";
  return {
    blocked,
    low: !blocked && usd !== undefined && usd < (state.lowUsd ?? row.lowBalanceUsd ?? 2),
    amount: blocked ? "" : balance?.stale ? `${amount}（过期）` : amount,
    ttft: !row.commits ? "—" : `${(row.lastTtftMs / 1000).toFixed(1)}s`,
    tps: row.lastTps === undefined ? "" : `${Math.round(row.lastTps)}t/s`,
  };
}

declare const Bun: { stringWidth(text: string): number };

function tokenLabel(count: number) {
  if (count < 1000) return String(count);
  const unit = count >= 1_000_000 ? 1_000_000 : 1000;
  return `${Number((count / unit).toFixed(1))}${unit === 1000 ? "k" : "M"}`;
}

function compactStatus(state: RouterState, usage: readonly SessionUsage[], columns: number, color = false): string {
  const groups = new Map<string, SessionUsage>();
  for (const row of usage) {
    const group = groups.get(row.channelId);
    if (!group) {
      groups.set(row.channelId, { ...row });
      continue;
    }
    if (!group.inFlight && row.inFlight) group.lastTtftMs = row.lastTtftMs;
    group.inFlight += row.inFlight;
    group.requests += row.requests;
    group.missing += row.missing;
    group.commits += row.commits;
    group.tokens += row.tokens;
    group.lastTps ??= row.lastTps;
    if (row.tier === "expensive") group.tier = row.tier;
  }
  const parts = Array.from(groups.values(), row => {
    const { blocked, low, amount, ttft, tps } = usageInfo(state, row);
    const active = row.inFlight > 0;
    const risk = row.tier === "expensive" || low || blocked;
    const balance = blocked ? "余额不足" : low ? `低余额 ${amount}` : amount;
    const label = `${active ? "● " : ""}${row.tier === "expensive" ? "⚠ " : ""}${row.channelId} ${balance} ${row.requests}次/${tokenLabel(row.tokens)}${row.missing ? "+?" : ""}`;
    return { label, active, risk, speed: ` ${ttft}${tps ? ` ${tps}` : ""}` };
  });
  parts.sort((a, b) => Number(b.active) - Number(a.active));
  for (const id of state.blockedChannels()) {
    if (!groups.has(id)) parts.push({ label: `${id} 余额不足`, risk: true, active: false, speed: "" });
  }
  if (!parts.length) return "Router · 待出流";
  const divider = " │ ";
  let hidden = 0;
  let width = parts.reduce((n, part) => n + Bun.stringWidth(part.label + part.speed), (parts.length - 1) * 3);
  for (let j = parts.length - 1; j >= 0 && width > columns; j--) {
    const part = parts[j]!;
    if (part.active) break;
    width -= Bun.stringWidth(part.speed);
    part.speed = "";
  }
  for (let j = parts.length - 1; j > 0 && width > columns; j--) {
    const part = parts[j]!;
    if (part.active || part.risk) continue;
    width -= Bun.stringWidth(part.label) + 3;
    width += hidden ? String(hidden + 1).length - String(hidden).length : 5;
    hidden++;
    parts.splice(j, 1);
  }
  const labels = parts.map(({ active, risk, label, speed }) => {
    const text = label + (width <= columns ? speed : "");
    if (!color) return text;
    return `\x1b[${active ? "1;32" : risk ? "33" : "90"}m${text}\x1b[0m`;
  });
  if (hidden) labels.push(`+${hidden}`);
  return labels.join(divider);
}

export function formatStatus(model: string, channels: ChannelsConfig, options: StatusOptions = {}): string {
  const state = options.state ?? getState();
  const usage = state.sessionUsage();
  if (options.compact) return compactStatus(state, usage, options.columns ?? 120, options.color);
  const lines = ["本会话实际使用"];
  if (!usage.length) lines.push("待出流");
  for (const row of usage) {
    const { blocked, low, amount, ttft, tps } = usageInfo(state, row);
    const price = row.tier === "expensive" ? "  ⚠ 高价" : "";
    const risk = blocked ? "⛔ 余额不足" : low ? `⚠ 低余额 ${amount}` : amount || "未知";
    lines.push(`${row.channelId}  ${row.modelId}  出流 ${row.commits} 次  ·  ${row.tokens} tokens  ·  请求 ${row.requests} 次${row.missing ? ` · 缺用量 ${row.missing} 次` : ""}  ·  余额 ${risk}  ·  TTFT ${ttft}  ·  TPS ${tps || "无样本"}${price}`);
  }
  lines.push(`当前模型路由池 · ${model} · 历史 TPS`);
  const config = channels.models[model];
  if (!config) return [...lines, `Smart Provider: unknown model '${model}'.`].join("\n");
  const rows = state.snapshot(model, config.channels);
  const width = Math.max(4, ...rows.map(row => row.channel.length));
  rows.forEach((row, index) => {
    const rate = row.tps === undefined ? "无样本" : `${row.tps.toFixed(1)} tok/s`;
    lines.push(`${index + 1}  ${row.channel.padEnd(width)}  ${describeHealth(row)}  ·  ${rate}`);
  });
  return lines.join("\n");
}
