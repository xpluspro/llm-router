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
import { openAttempt, type ChannelConfig } from "./adapters.js";
import type { ChannelsConfig } from "./index.js";
import { getState, type RouterState } from "./state.js";

const HEADER_TIMEOUT_MS = 10_000;
const PROBE_TIMEOUT_MS = 8_000;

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

/** Dependency boundary for isolated engines and deterministic, unbilled tests. */
export function createRoutedStream(runtime: Partial<RouterRuntime> = {}) {
  const open = runtime.openAttempt ?? openAttempt;
  const now = runtime.now ?? Date.now;
  const setTimer = runtime.setTimer ?? setTimeout;
  const clearTimer = runtime.clearTimer ?? clearTimeout;

  async function probe(channel: ChannelConfig, model: Model, options: SimpleStreamOptions, state: RouterState): Promise<boolean> {
    const lease = state.beginProbe(model.id, channel.id, now());
    if (lease === undefined) return false;
    const controller = new AbortController();
    const { promise: stopped, reject } = Promise.withResolvers<never>();
    void stopped.catch(() => undefined);
    controller.signal.addEventListener("abort", () => reject(controller.signal.reason), { once: true });
    const onAbort = () => controller.abort(options.signal?.reason ?? new Error("Request aborted"));
    options.signal?.addEventListener("abort", onAbort, { once: true });
    const timer = setTimer(() => controller.abort(new Error("Recovery probe timed out")), PROBE_TIMEOUT_MS);
    let success = false;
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
      }, () => undefined)[Symbol.asyncIterator]();
      while (true) {
        const result = await Promise.race([iterator.next(), stopped]);
        if (result.done || result.value.type === "error") break;
        if (result.value.type === "done") break;
        if (meaningful(result.value)) {
          success = true;
          return true;
        }
      }
      return success;
    } catch {
      return false;
    } finally {
      clearTimer(timer);
      options.signal?.removeEventListener("abort", onAbort);
      state.endProbe(model.id, channel.id, lease, options.signal?.aborted ? undefined : success, now());
      controller.abort();
      if (iterator?.return) void Promise.resolve(iterator.return()).catch(() => undefined);
    }
  }

  return function route(
    model: Model,
    context: Context,
    options: SimpleStreamOptions,
    channels: ChannelsConfig,
    sessionId?: string,
  ): AssistantMessageEventStream {
    const output = createAssistantMessageEventStream();
    const state = runtime.state ?? getState();
    const logical = channels.models[model.id];
    const inputTokens = estimateInputTokens(context);
    void (async () => {
      if (!logical?.channels.length) throw new Error(`No channels configured for '${model.id}'`);
      const stickyId = state.sticky(model.id, sessionId, now());
      const sticky = logical.channels.find((channel) => channel.id === stickyId);
      const ordered = sticky ? [sticky, ...logical.channels.filter((channel) => channel !== sticky)] : logical.channels;
      let lastFailure: unknown = new Error(`No available channels for '${model.id}'`);
      let lastTerminal: Extract<AssistantMessageEvent, { type: "error" }> | undefined;
      for (const channel of ordered) {
        if (options.signal?.aborted) throw options.signal.reason ?? new Error("Request aborted");
        if (state.isCooling(model.id, channel.id, now())) continue;
        if (state.needsProbe(model.id, channel.id) && !(await probe(channel, model, options, state))) continue;
        if (options.signal?.aborted) throw options.signal.reason ?? new Error("Request aborted");
        const revision = state.revision(model.id, channel.id);
        const controller = new AbortController();
        const { promise: stopped, reject } = Promise.withResolvers<never>();
        void stopped.catch(() => undefined);
        controller.signal.addEventListener("abort", () => reject(controller.signal.reason), { once: true });
        const onAbort = () => controller.abort(options.signal?.reason ?? new Error("Request aborted"));
        options.signal?.addEventListener("abort", onAbort, { once: true });
        const headerTimer = setTimer(() => controller.abort(new Error(`Header timeout on '${channel.id}'`)), HEADER_TIMEOUT_MS);
        const contentTimer = setTimer(() => controller.abort(new Error(`First-content timeout on '${channel.id}'`)), firstContentTimeoutMs(inputTokens, channel.isReasoning ?? logical.reasoning ?? false));
        const clearDeadlines = () => {
          clearTimer(headerTimer);
          clearTimer(contentTimer);
        };
        let committed = false;
        let firstContentAt = 0;
        let partial: AssistantMessage | undefined;
        const buffered: AssistantMessageEvent[] = [];
        let iterator: AsyncIterator<AssistantMessageEvent> | undefined;
        try {
          if (options.signal?.aborted) onAbort();
          if (controller.signal.aborted) throw controller.signal.reason;
          state.touchSticky(model.id, sessionId, channel.id, now());
          lastTerminal = undefined;
          iterator = open(channel, model, context, { ...options, signal: controller.signal }, () => clearTimer(headerTimer))[Symbol.asyncIterator]();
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
                state.recordFailure(model.id, channel.id, now());
                output.push(event);
                output.end(event.error);
                return;
              }
              lastTerminal = event;
              throw new Error(event.error.errorMessage ?? `Channel '${channel.id}' failed`);
            }
            if (event.type === "done") {
              if (!committed) throw new Error(`Channel '${channel.id}' returned no content`);
              clearDeadlines();
              if (!event.message.usage.tokensMissing) {
                state.recordSuccess(model.id, channel.id, now() - firstContentAt, event.message.usage.output, revision, now());
              }
              if (inputTokens > 8_000 && channel !== logical.channels[0] && !state.needsProbe(model.id, channel.id)) {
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
          state.recordFailure(model.id, channel.id, now());
          lastFailure = error;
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
      if (options.signal?.aborted) throw options.signal.reason ?? new Error("Request aborted");
      if (lastTerminal) {
        output.push(lastTerminal);
        output.end(lastTerminal.error);
        return;
      }
      throw lastFailure;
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

/** Include only this session's sticky route; health remains shared process-wide. */
export function formatStatus(model: string, channels: ChannelsConfig, sessionId?: string): string {
  const config = channels.models[model];
  if (!config) return `Smart Provider: unknown model '${model}'.`;
  const state = getState();
  const sticky = state.sticky(model, sessionId);
  return state.snapshot(model, config.channels).map((row) => {
    const cooldown = row.cooldown > 0 ? ` ${Math.ceil(row.cooldown / 1_000)}s` : "";
    const tps = row.tps === undefined ? "TPS unknown" : `${row.tps.toFixed(1)} tok/s`;
    return `${row.channel}: ${row.state}${cooldown}, ${tps}${row.channel === sticky ? ", session sticky" : ""}`;
  }).join("\n");
}
