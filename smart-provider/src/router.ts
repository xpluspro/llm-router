import {
  createAssistantMessageEventStream,
  type AssistantMessage,
  type AssistantMessageEvent,
  type AssistantMessageEventStream,
  type Context,
  type Model,
  type SimpleStreamOptions,
} from "@oh-my-pi/pi-ai";
import { isPreResponseTransportFailure, openAttempt, type ChannelConfig } from "./adapters.js";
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
  timedOut: boolean,
): AttemptFault {
  if (timedOut) return { label: "等待首个输出超时", failure: { kind: "other" }, cool: true };
  if (isPreResponseTransportFailure(error)) {
    return { label: "连接失败（未收到 HTTP 响应）", failure: { kind: "other" }, cool: false };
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
      const ordered = [...logical.channels].sort(
        (a, b) => Number(state.isSlow(model.id, a.id, startedAt)) - Number(state.isSlow(model.id, b.id, startedAt)),
      );
      let attempts: Map<string, string> | undefined;

      for (const channel of ordered) {
        if (options.signal?.aborted) throw options.signal.reason ?? new Error("Request aborted");
        if (state.isBalanceBlocked(channel.apiKeyEnv) || state.isCooling(model.id, channel.id, now())) continue;

        const revision = state.revision(model.id, channel.id);
        const controller = new AbortController();
        const { promise: stopped, reject } = Promise.withResolvers<never>();
        void stopped.catch(() => undefined);
        controller.signal.addEventListener("abort", () => reject(controller.signal.reason), { once: true });
        const onAbort = () => controller.abort(options.signal?.reason ?? new Error("Request aborted"));
        options.signal?.addEventListener("abort", onAbort, { once: true });

        let timedOut = false;
        const timer = setTimer(() => {
          if (controller.signal.aborted) return;
          timedOut = true;
          controller.abort(new Error("等待首个输出超时"));
        }, FIRST_CONTENT_TIMEOUT_MS);

        let committed: SessionUsage | undefined;
        let firstContentAt = 0;
        let partial: AssistantMessage | undefined;
        const buffered: AssistantMessageEvent[] = [];
        let iterator: AsyncIterator<AssistantMessageEvent> | undefined;
        let responseHeaders: Record<string, string | null> | undefined;
        let responseStatus: number | undefined;

        const recordFault = (error: unknown) => {
          const fault = attemptFault(error, responseHeaders, responseStatus, now(), timedOut);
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
          })[Symbol.asyncIterator]();

          while (true) {
            const next = await Promise.race([iterator.next(), stopped]);
            if (next.done) throw new Error(`Channel '${channel.id}' ended without a terminal event`);
            const event = next.value;
            if (event.type === "error") {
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
              if (!committed) throw new Error(`Channel '${channel.id}' returned no content`);
              clearTimer(timer);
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
              clearTimer(timer);
              committed = state.recordCommit(model.id, channel, firstContentAt - attemptStartedAt, firstContentAt);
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
          recordFault(error);
          if (committed) {
            const message = errorMessage(model, error, false, partial);
            output.push({ type: "error", reason: "error", error: message });
            output.end(message);
            return;
          }
        } finally {
          clearTimer(timer);
          if (committed) state.finishCommit(committed);
          options.signal?.removeEventListener("abort", onAbort);
          controller.abort();
          if (iterator?.return) void Promise.resolve(iterator.return()).catch(() => undefined);
        }
      }

      if (options.signal?.aborted) throw options.signal.reason ?? new Error("Request aborted");
      const rows = state.snapshot(model.id, logical.channels, now());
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
  if (row.state === "balance") return "余额不足，充值后运行 /router recover";
  const reason = row.reason === "rate" ? "限流" : row.reason === "quota" ? "额度受限" : "冷却";
  if (row.cooldown > 0) return `${reason} ${Math.ceil(row.cooldown / 1000)}s 后可重试`;
  return row.state === "slow" ? "低速降级" : "就绪";
}

interface StatusOptions {
  state?: RouterState;
  compact?: boolean;
  columns?: number;
}

function usageInfo(state: RouterState, row: SessionUsage) {
  const balance = state.balances.peek(row);
  const blocked = state.isBalanceBlocked(row.apiKeyEnv);
  const usd = balance?.value.kind === "usd" ? balance.value.usd : undefined;
  const amount = usd !== undefined ? `$${usd.toFixed(2)}` : balance ? "不限额" : "";
  return {
    blocked,
    low: !blocked && usd !== undefined && usd < (row.lowBalanceUsd ?? 2),
    amount: blocked ? "" : balance?.stale ? `${amount}（过期）` : amount,
    ttft: `${(row.lastTtftMs / 1000).toFixed(1)}s`,
    tps: row.lastTps === undefined ? "" : `${Math.round(row.lastTps)}t/s`,
  };
}

function shortModel(id: string): string {
  return id.replace(/^.*\//, "").replace(/^(?:gpt|gemini|claude)-[\d.]+-/i, "");
}

// omp runs on Bun, which measures terminal cells (not UTF-16 code units).
declare const Bun: { stringWidth(text: string): number };

interface Segment {
  label: string;
  speed: string;
  risk: boolean;
  active: boolean;
}

function fitFooter(parts: Segment[], columns: number): string {
  if (!parts.length) return "Router · 待出流";
  const divider = " │ ";
  let width = (parts.length - 1) * Bun.stringWidth(divider);
  for (const part of parts) width += Bun.stringWidth(part.label) + Bun.stringWidth(part.speed);
  for (const active of [false, true]) {
    for (let i = parts.length - 1; i >= 0 && width > columns; i--) {
      const part = parts[i]!;
      if (part.active !== active) continue;
      width -= Bun.stringWidth(part.speed);
      part.speed = "";
    }
  }
  let hidden = 0;
  for (let i = parts.length - 1; i >= 0 && width > columns; i--) {
    const part = parts[i]!;
    if (part.risk || part.active) continue;
    width -= Bun.stringWidth(part.label) + Bun.stringWidth(divider);
    width += hidden === 0 ? Bun.stringWidth(`${divider}+1`) : String(hidden + 1).length - String(hidden).length;
    hidden++;
    parts.splice(i, 1);
  }
  // The budget is soft: never hide a billing alert just to fit the terminal.
  const visible = parts.map(part => part.label + part.speed);
  if (hidden) visible.push(`+${hidden}`);
  return visible.join(divider);
}

function compactStatus(state: RouterState, usage: readonly SessionUsage[], columns: number): string {
  const parts: Segment[] = [];
  for (const id of state.blockedChannels()) {
    parts.push({ label: `⛔ ${id} 余额不足`, speed: "", risk: true, active: false });
  }
  const names = new Map<string, Map<string, number>>();
  for (const { channelId, modelId } of usage) {
    let models = names.get(channelId);
    if (!models) names.set(channelId, models = new Map());
    const name = shortModel(modelId);
    models.set(name, (models.get(name) ?? 0) + 1);
  }
  for (const row of usage) {
    const { blocked, low, amount, ttft, tps } = usageInfo(state, row);
    const expensive = row.tier === "expensive";
    if (blocked && !expensive) continue;
    const active = row.inFlight > 0 || row === usage[0];
    const short = shortModel(row.modelId);
    const models = names.get(row.channelId)!;
    const collision = models.get(short)! > 1;
    const multi = collision || models.size > 1;
    const id = multi || expensive ? `${collision ? row.modelId : short}@${row.channelId}` : row.channelId;
    const prefix = expensive ? (active ? "⚠ 高价 " : "⚠ 曾用 ") : low ? "⚠ " : "";
    parts.push({
      label: `${prefix}${id}${low ? " 低余额" : ""}${amount ? ` ${amount}` : ""}`,
      speed: ` (${ttft}${tps ? ` · ${tps}` : ""})`,
      risk: expensive || low,
      active,
    });
  }
  return fitFooter(parts, columns);
}

export function formatStatus(model: string, channels: ChannelsConfig, options: StatusOptions = {}): string {
  const state = options.state ?? getState();
  const usage = state.sessionUsage();
  if (options.compact) return compactStatus(state, usage, options.columns ?? 120);
  const lines = ["本会话实际使用"];
  if (!usage.length) lines.push("待出流");
  for (const row of usage) {
    const { blocked, low, amount, ttft, tps } = usageInfo(state, row);
    const price = row.tier === "expensive" ? "  ⚠ 高价" : "";
    const risk = blocked ? "⛔ 余额不足" : low ? `⚠ 低余额 ${amount}` : amount || "未知";
    lines.push(`${row.channelId}  ${row.modelId}  出流 ${row.commits} 次  ·  余额 ${risk}  ·  TTFT ${ttft}  ·  TPS ${tps || "无样本"}${price}`);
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
