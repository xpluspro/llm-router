import assert from "node:assert/strict";
import test from "node:test";
import type { AssistantMessage, AssistantMessageEvent, Context, Model, SimpleStreamOptions } from "@oh-my-pi/pi-ai";
import type { ChannelConfig, openAttempt } from "../src/adapters.js";
import type { ChannelsConfig } from "../src/index.js";
import { createRoutedStream, estimateInputTokens, firstContentTimeoutMs, recoverBalance } from "../src/router.js";
import { RouterState, STICKY_TTL_MS } from "../src/state.js";

const model = { id: "logical", api: "openai-completions", provider: "smart-provider", reasoning: false } as Model;
const context: Context = { messages: [{ role: "user", content: "Hello", timestamp: 0 }] };
const primary: ChannelConfig = { id: "primary", protocol: "openai", baseUrl: "http://unused.invalid", apiKeyEnv: "NOT_USED", upstreamModel: "a" };
const backup: ChannelConfig = { ...primary, id: "backup", upstreamModel: "b" };

function config(channels = [primary, backup]): ChannelsConfig {
  return { models: { logical: { channels, contextWindow: 1_000_000, maxTokens: 4096 } } };
}

function message(id: string, text = "answer", outputTokens = 30): AssistantMessage {
  return {
    role: "assistant", content: text ? [{ type: "text", text }] : [],
    api: "openai-completions", provider: "smart-provider", model: id, stopReason: "stop", timestamp: 0,
    usage: {
      input: 5, output: outputTokens, cacheRead: 0, cacheWrite: 0, totalTokens: 5 + outputTokens,
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
    },
  };
}

interface Attempt {
  channel: ChannelConfig;
  context: Context;
  options: SimpleStreamOptions;
  headers: () => void;
}
type Plan = (attempt: Attempt) => AsyncIterable<AssistantMessageEvent>;

async function* successful(attempt: Attempt): AsyncIterable<AssistantMessageEvent> {
  attempt.headers();
  const result = message(attempt.channel.id);
  yield { type: "start", partial: result };
  yield { type: "text_start", contentIndex: 0, partial: result };
  yield { type: "text_delta", contentIndex: 0, delta: "answer", partial: result };
  yield { type: "done", reason: "stop", message: result };
}

async function* empty(attempt: Attempt): AsyncIterable<AssistantMessageEvent> {
  attempt.headers();
  const result = message(attempt.channel.id, "", 0);
  yield { type: "start", partial: result };
  yield { type: "text_start", contentIndex: 0, partial: result };
  yield { type: "done", reason: "stop", message: result };
}

async function flush(): Promise<void> {
  for (let i = 0; i < 50; i++) await Promise.resolve();
}

class Clock {
  time = 0;
  timers = new Map<NodeJS.Timeout, { at: number; callback: () => void }>();
  now = () => this.time;
  setTimer = (callback: () => void, milliseconds: number): NodeJS.Timeout => {
    const id = {} as NodeJS.Timeout;
    this.timers.set(id, { at: this.time + milliseconds, callback });
    return id;
  };
  clearTimer = (id: NodeJS.Timeout) => { this.timers.delete(id); };
  async advance(milliseconds: number): Promise<void> {
    const target = this.time + milliseconds;
    while (true) {
      let due: [NodeJS.Timeout, { at: number; callback: () => void }] | undefined;
      for (const item of this.timers) if (item[1].at <= target && (!due || item[1].at < due[1].at)) due = item;
      if (!due) break;
      this.time = due[1].at;
      this.timers.delete(due[0]);
      due[1].callback();
      await flush();
    }
    this.time = target;
    await flush();
  }
}

function harness(plan: Plan = successful) {
  const state = new RouterState();
  const clock = new Clock();
  const calls: Attempt[] = [];
  const open: typeof openAttempt = (channel, _model, requestContext, options, headers) => {
    const attempt = { channel, context: requestContext, options, headers: () => headers({}) };
    calls.push(attempt);
    return plan(attempt);
  };
  const route = createRoutedStream({ state, openAttempt: open, now: clock.now, setTimer: clock.setTimer, clearTimer: clock.clearTimer });
  return { state, clock, calls, route };
}

async function collect(events: AsyncIterable<AssistantMessageEvent>) {
  const result: AssistantMessageEvent[] = [];
  for await (const event of events) result.push(event);
  return result;
}

test("empty precommit success discards buffered starts and retries; terminal result uses the backup", async () => {
  const h = harness((attempt) => attempt.channel.id === "primary" ? empty(attempt) : successful(attempt));
  const stream = h.route(model, context, {}, config(), "s");
  const events = await collect(stream);
  assert.deepEqual(h.calls.map((call) => call.channel.id), ["primary", "backup"]);
  assert.equal(events.filter((event) => event.type === "start").length, 1);
  assert.equal((await stream.result()).model, "backup");
  assert.equal(h.state.needsProbe("logical", "primary"), false);
  assert.equal(h.clock.timers.size, 0);
});

for (const [label, error, expected] of [
  ["offline transport", { preResponseTransportFailure: true }, /连接失败/],
  ["shared invalid request", { errorStatus: 400 }, /HTTP 400/],
  ["shared gateway outage", { errorStatus: 502 }, /HTTP 502/],
  ["local SDK failure", new TypeError("private request details"), /SDK 错误/],
] as const) {
  test(`${label} fails this turn, not the next one`, async () => {
    let restored = false;
    const h = harness(async function* (attempt) {
      if (!restored) throw error;
      yield* successful(attempt);
    });
    const routes = [primary, backup, { ...backup, id: "third" }];
    const first = await h.route(model, context, {}, config(routes)).result();
    assert.match(first.errorMessage!, expected);
    assert.doesNotMatch(first.errorMessage!, /private request details/);
    assert.deepEqual(h.calls.map(c => c.channel.id), routes.map(c => c.id));
    for (const channel of routes) assert.equal(h.state.needsProbe("logical", channel.id), false);
    restored = true;
    assert.equal((await h.route(model, context, {}, config(routes)).result()).model, "primary");
    assert.equal(h.calls.length, 4);
  });
}

test("balance blocks a credential across models without probes until an explicit successful check", async () => {
  const h = harness(async function* (attempt) {
    if (attempt.channel === primary && !attempt.options.maxTokens) throw new Error("insufficient balance");
    yield* successful(attempt);
  });
  const spare = { ...backup, apiKeyEnv: "SPARE" };
  const cfg = config([primary, spare]);
  const first = h.route(model, context, {}, cfg);
  assert.equal((await first.result()).model, spare.id);
  await h.clock.advance(3600_000);
  const other = { ...model, id: "other" };
  const unavailable = await h.route(other, context, {}, { models: { other: config([primary]).models.logical! } }).result();
  assert.match(unavailable.errorMessage!, /primary.*余额不足/);
  assert.equal(h.calls.length, 2);
  const msg = await recoverBalance(primary, model, {}, {state: h.state, now: h.clock.now, openAttempt: async function* (_c, _m, _ctx, options) {
    assert.equal(options.maxTokens, 5);
    yield { type: "text_delta", contentIndex: 0, delta: "OK", partial: message("primary") };
  }});
  assert.match(msg, /已恢复/);
  assert.equal(h.state.isBalanceBlocked(primary.apiKeyEnv), false);
});

for (const kind of ["text_delta", "thinking_delta", "toolcall_start"] as const) {
  test(`a committed ${kind} prevents replay after an upstream error`, async () => {
    const h = harness(async function* (attempt): AsyncGenerator<AssistantMessageEvent> {
      attempt.headers();
      const result = message(attempt.channel.id);
      yield { type: "start", partial: result };
      if (kind === "toolcall_start") yield { type: kind, contentIndex: 0, partial: result };
      else if (kind === "text_delta") yield { type: "text_delta", contentIndex: 0, delta: "x", partial: result };
      else yield { type: "thinking_delta", contentIndex: 0, delta: "x", partial: result };
      result.stopReason = "error";
      result.errorMessage = "upstream broke";
      yield { type: "error", reason: "error", error: result };
    });
    const stream = h.route(model, context, {}, config(), "s");
    const events = await collect(stream);
    assert.deepEqual(h.calls.map((call) => call.channel.id), ["primary"]);
    assert.equal(events.at(-1)?.type, "error");
    assert.equal((await stream.result()).errorMessage, "upstream broke");
    assert.equal(h.clock.timers.size, 0);
  });
}

test("a single channel retries after an all-timeout round with a longer deadline", async () => {
  const wait = Promise.withResolvers<void>();
  const only = [primary];
  const h = harness(async function* (attempt) {
    if (h.calls.length < 3) await wait.promise;
    yield* successful(attempt);
  });
  const result = collect(h.route(model, context, {}, config(only)));
  await flush();
  await h.clock.advance(9_999);
  assert.equal(h.calls.length, 1);
  await h.clock.advance(1);
  assert.equal(h.calls.length, 2);
  await h.clock.advance(19_999);
  assert.equal(h.calls.length, 2);
  await h.clock.advance(1);
  assert.equal((await result).at(-1)?.type, "done");
  assert.equal(h.calls.length, 3);
  assert.equal(h.calls[0]!.options.signal!.aborted, true);
  assert.equal(h.calls[1]!.options.signal!.aborted, true);
  assert.equal(h.clock.timers.size, 0);
  wait.resolve();
  await flush();
});

for (const mixed of [false, true]) {
  test(mixed ? "mixed failures do not extend startup deadlines" : "Neon stops after one 120s attempt without opening its circuit", async () => {
    const wait = Promise.withResolvers<void>();
    const h = harness(async function* (attempt) {
      if (attempt.channel.id === backup.id) throw new Error("not a timeout");
      await wait.promise;
      yield* successful(attempt);
    });
    const neon = { ...primary, headerTimeoutMs: 45_000, isReasoning: true };
    const stream = h.route(model, context, {}, config(mixed ? [neon, backup] : [neon]));
    for (const ms of mixed ? [45_000] : [45_000, 90_000, 120_000]) {
      const attempts = h.calls.length;
      await h.clock.advance(ms - 1);
      assert.equal(h.calls.length, attempts);
      await h.clock.advance(1);
    }
    assert.equal((await stream.result()).stopReason, "error");
    assert.deepEqual(h.calls.map(c => c.channel.id), mixed ? ["primary", "backup"] : ["primary", "primary", "primary"]);
    assert.equal(h.state.needsProbe(model.id, primary.id), false);
    wait.resolve();
  });
}
test("the independent header watchdog aborts an unresponsive attempt at ten seconds", async () => {
  const wait = Promise.withResolvers<void>();
  const h = harness(async function* (attempt) {
    if (attempt.channel.id === "backup") { yield* successful(attempt); return; }
    await wait.promise;
    yield* successful(attempt);
  });
  const result = collect(h.route(model, context, {}, config(), "s"));
  await flush();
  await h.clock.advance(9_999);
  assert.equal(h.calls.length, 1);
  await h.clock.advance(1);
  const events = await result;
  assert.equal(h.calls[0]!.options.signal!.aborted, true);
  assert.equal(events.at(-1)?.type, "done");
  assert.deepEqual(h.calls.map((call) => call.channel.id), ["primary", "backup"]);
  assert.equal(h.clock.timers.size, 0);
  wait.resolve();
  await flush();
});

test("a channel can wait forty-five seconds for headers before failing over", async () => {
  const wait = Promise.withResolvers<void>();
  const channels = [{ ...primary, isReasoning: true, headerTimeoutMs: 45_000 }, backup];
  const h = harness(async function* (attempt) {
    if (attempt.channel.id === "backup") { yield* successful(attempt); return; }
    await wait.promise;
    yield* successful(attempt);
  });
  const result = collect(h.route(model, context, {}, config(channels), "s"));
  await flush();
  await h.clock.advance(44_999);
  assert.deepEqual(h.calls.map(call => call.channel.id), ["primary"]);
  assert.equal(h.calls[0]!.options.signal!.aborted, false);
  await h.clock.advance(1);
  assert.equal((await result).at(-1)?.type, "done");
  assert.deepEqual(h.calls.map(call => call.channel.id), ["primary", "backup"]);
  assert.equal(h.calls[0]!.options.signal!.aborted, true);
  assert.equal(h.clock.timers.size, 0);
  wait.resolve();
  await flush();
});

test("a longer header deadline does not extend the first-content deadline", async () => {
  const wait = Promise.withResolvers<void>();
  const h = harness(async function* (attempt) {
    if (attempt.channel.id === "backup") { yield* successful(attempt); return; }
    attempt.headers();
    await wait.promise;
  });
  const result = collect(h.route(model, context, {}, config([{ ...primary, headerTimeoutMs: 45_000 }, backup]), "s"));
  await flush();
  await h.clock.advance(20_000);
  assert.equal((await result).at(-1)?.type, "done");
  assert.deepEqual(h.calls.map(call => call.channel.id), ["primary", "backup"]);
  assert.equal(h.clock.timers.size, 0);
  wait.resolve();
  await flush();
});

test("empty text/thinking starts do not commit; headers clear only the header watchdog", async () => {
  const wait = Promise.withResolvers<void>();
  const h = harness(async function* (attempt) {
    if (attempt.channel.id === "backup") { yield* successful(attempt); return; }
    attempt.headers();
    const partial = message("primary", "", 0);
    yield { type: "start", partial };
    yield { type: "thinking_start", contentIndex: 0, partial };
    yield { type: "thinking_delta", contentIndex: 0, delta: "", partial };
    yield { type: "text_start", contentIndex: 1, partial };
    await wait.promise;
  });
  const result = collect(h.route(model, context, {}, config(), "s"));
  await flush();
  await h.clock.advance(10_000);
  assert.equal(h.calls.length, 1);
  await h.clock.advance(10_000);
  const events = await result;
  assert.deepEqual(h.calls.map((call) => call.channel.id), ["primary", "backup"]);
  assert.equal(events.some((event) => event.type === "thinking_start"), false);
  assert.equal(h.clock.timers.size, 0);
  wait.resolve();
});

test("meaningful output clears both watchdogs while a long generation continues", async () => {
  const wait = Promise.withResolvers<void>();
  const h = harness(async function* (attempt) {
    attempt.headers();
    const result = message("primary");
    yield { type: "start", partial: result };
    yield { type: "text_delta", contentIndex: 0, delta: "answer", partial: result };
    await wait.promise;
    yield { type: "done", reason: "stop", message: result };
  });
  const result = collect(h.route(model, context, {}, config(), "s"));
  await flush();
  assert.equal(h.clock.timers.size, 0);
  await h.clock.advance(130_000);
  assert.equal(h.calls[0]!.options.signal!.aborted, false);
  wait.resolve();
  assert.equal((await result).at(-1)?.type, "done");
  assert.equal(h.calls.length, 1);
});

test("caller cancellation is terminal and neutral, clears timers, and does not try a backup", async () => {
  const wait = Promise.withResolvers<void>();
  const h = harness(async function* (attempt) { attempt.headers(); await wait.promise; });
  const controller = new AbortController();
  const stream = h.route(model, context, { signal: controller.signal }, config(), "s");
  const result = collect(stream);
  await flush();
  controller.abort(new Error("user stopped"));
  const events = await result;
  assert.equal(events.at(-1)?.type, "error");
  assert.equal((await stream.result()).stopReason, "aborted");
  assert.equal(h.state.needsProbe("logical", "primary"), false);
  assert.equal(h.calls.length, 1);
  assert.equal(h.clock.timers.size, 0);
  wait.resolve();
});

test("prompt size, not contextWindow or generated output, controls sticky backup selection", async () => {
  for (const tokens of [8_000, 8_001]) {
    const h = harness((attempt) => attempt.channel.id === "primary" ? empty(attempt) : successful(attempt));
    const large: Context = { messages: [{ role: "user", content: "x".repeat(tokens * 4), timestamp: 0 }] };
    await collect(h.route(model, large, {}, config(), "s"));
    assert.equal(h.state.sticky("logical", "s", 0), tokens > 8_000 ? "backup" : undefined);
    if (tokens > 8_000) {
      await h.clock.advance(60_000);
      await collect(h.route(model, context, {}, config(), "s"));
      assert.equal(h.calls.at(-1)!.channel.id, "backup");
      assert.equal(h.calls.filter((call) => call.options.maxTokens === 5).length, 0);
    }
  }
});

test("net TPS excludes prefill, counts normalized reasoning once, and cannot rebind a cooled backup", async () => {
  const releasePrefill = Promise.withResolvers<void>();
  const releaseOutput = Promise.withResolvers<void>();
  const h = harness(async function* (attempt) {
    if (attempt.channel.id === "primary") { yield* empty(attempt); return; }
    attempt.headers();
    await releasePrefill.promise;
    const result = message("backup", "answer", 30);
    result.usage.reasoningTokens = 20;
    yield { type: "text_delta", contentIndex: 0, delta: "answer", partial: result };
    await releaseOutput.promise;
    yield { type: "done", reason: "stop", message: result };
  });
  const large: Context = { messages: [{ role: "user", content: "x".repeat(32_004), timestamp: 0 }] };
  const result = collect(h.route(model, large, {}, config(), "s"));
  await flush();
  await h.clock.advance(9_000);
  releasePrefill.resolve();
  await flush();
  await h.clock.advance(2_000);
  releaseOutput.resolve();
  assert.equal((await result).at(-1)?.type, "done");
  assert.equal(h.state.snapshot("logical", [backup], h.clock.time)[0]!.tps, 15);
  assert.equal(h.state.cooldownRemaining("logical", "backup", h.clock.time), 0);
  assert.equal(h.state.isSlow("logical", "backup", h.clock.time), true);
  assert.equal(h.state.sticky("logical", "s", h.clock.time), undefined);
  assert.equal(h.calls.length, 2);
});

test("recovery probes are demand-only, single-flight, tiny, and stop at the first valid payload", async () => {
  const releaseProbe = Promise.withResolvers<void>();
  const h = harness(async function* (attempt) {
    if (attempt.options.maxTokens === 5) {
      await releaseProbe.promise;
      const result = message("primary", "OK");
      yield { type: "text_delta", contentIndex: 0, delta: "OK", partial: result };
      throw new Error("probe should stop reading immediately");
    }
    yield* successful(attempt);
  });
  h.state.recordFailure("logical", "primary", -60_000, { kind: "rate" });
  assert.equal(h.calls.length, 0);
  const first = collect(h.route(model, context, {}, config(), "one"));
  await flush();
  const second = await collect(h.route(model, context, {}, config(), "two"));
  assert.equal(second.at(-1)?.type, "done");
  const probe = h.calls.find((call) => call.options.maxTokens === 5)!;
  assert.match(probe.context.messages[0]!.content as string, /^Reply OK: [0-9a-f]{4}$/);
  assert.equal(probe.context.messages.length, 1);
  assert.equal(h.calls.filter((call) => call.options.maxTokens === 5).length, 1);
  releaseProbe.resolve();
  assert.equal((await first).at(-1)?.type, "done");
  assert.equal(probe.options.signal!.aborted, true);
  assert.equal(h.state.needsProbe("logical", "primary"), false);
  assert.equal(h.clock.timers.size, 0);
});

test("reasoning probe uses the normal first-output budget and its local timeout does not extend cooldown", async () => {
  const wait = Promise.withResolvers<void>();
  const reasoning = { ...primary, isReasoning: true };
  const h = harness(async function* (attempt) {
    if (attempt.options.maxTokens === 25) { await wait.promise; return; }
    yield* successful(attempt);
  });
  h.state.recordFailure("logical", "primary", -60_000, { kind: "rate" });
  const result = collect(h.route(model, context, {}, config([reasoning, backup]), "s"));
  await flush();
  assert.equal(h.calls[0]!.options.maxTokens, 25);
  await h.clock.advance(44_999);
  assert.equal(h.calls.length, 1);
  await h.clock.advance(1);
  assert.equal((await result).at(-1)?.type, "done");
  assert.equal(h.state.cooldownRemaining("logical", "primary", h.clock.time), 0);
  assert.equal(h.state.snapshot("logical", [primary], h.clock.time)[0]!.state, "awaiting probe");
  assert.equal(h.clock.timers.size, 0);
  assert.equal(h.calls[0]!.options.signal!.aborted, true);
  wait.resolve();
});

test("sticky inactivity TTL refreshes on use but status-like reads do not extend it", () => {
  const state = new RouterState();
  state.rememberBackup("logical", "s", "backup", 0);
  state.sticky("logical", "s", STICKY_TTL_MS - 1);
  assert.equal(state.sticky("logical", "s", STICKY_TTL_MS), undefined);
  state.rememberBackup("logical", "s", "backup", 0);
  state.touchSticky("logical", "s", "backup", STICKY_TTL_MS - 1);
  assert.equal(state.sticky("logical", "s", STICKY_TTL_MS), "backup");
  state.recordFailure("logical", "backup", STICKY_TTL_MS, { kind: "rate" });
  assert.equal(state.sticky("logical", "s", STICKY_TTL_MS), undefined);
});

test("first-content tiers use full ten-thousand input-token steps and cap at 120 seconds", () => {
  assert.equal(estimateInputTokens({ messages: [{ role: "user", content: "x".repeat(32_000), timestamp: 0 }] }), 8_000);
  assert.equal(firstContentTimeoutMs(9_999, false), 20_000);
  assert.equal(firstContentTimeoutMs(10_000, false), 24_000);
  assert.equal(firstContentTimeoutMs(9_999, true), 45_000);
  assert.equal(firstContentTimeoutMs(10_000, true), 49_000);
  assert.equal(firstContentTimeoutMs(1_000_000, true), 120_000);
});
