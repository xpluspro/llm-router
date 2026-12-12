import assert from "node:assert/strict";
import test from "node:test";
import type { AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream, Context, Model, SimpleStreamOptions } from "@oh-my-pi/pi-ai";
import type { ChannelConfig, HeadersReceived, openAttempt } from "../src/adapters.js";
import type { ChannelsConfig } from "../src/index.js";
import { createRoutedStream, recoverBalance } from "../src/router.js";
import { RouterState } from "../src/state.js";

const model = { id: "logical", api: "openai-completions", provider: "smart-provider", reasoning: false } as Model;
const context: Context = { messages: [{ role: "user", content: "Hello", timestamp: 0 }] };
const primary: ChannelConfig = { id: "primary", protocol: "openai", baseUrl: "http://unused.invalid", apiKeyEnv: "NOT_USED", upstreamModel: "a" };
const backup: ChannelConfig = { ...primary, id: "backup", apiKeyEnv: "BACKUP_KEY", upstreamModel: "b" };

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
  options: SimpleStreamOptions;
  headers: HeadersReceived;
}
type Plan = (attempt: Attempt) => AsyncIterable<AssistantMessageEvent>;

async function* successful(attempt: Attempt): AsyncIterable<AssistantMessageEvent> {
  attempt.headers({}, 200);
  const result = message(attempt.channel.id);
  yield { type: "start", partial: result };
  yield { type: "text_start", contentIndex: 0, partial: result };
  yield { type: "text_delta", contentIndex: 0, delta: "answer", partial: result };
  yield { type: "done", reason: "stop", message: result };
}

async function* empty(attempt: Attempt): AsyncIterable<AssistantMessageEvent> {
  attempt.headers({}, 200);
  const result = message(attempt.channel.id, "", 0);
  yield { type: "start", partial: result };
  yield { type: "text_start", contentIndex: 0, partial: result };
  yield { type: "done", reason: "stop", message: result };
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
  advance(milliseconds: number) {
    this.time += milliseconds;
    for (const [id, timer] of this.timers) {
      if (timer.at > this.time) continue;
      this.timers.delete(id);
      timer.callback();
    }
  }
}

function harness(plan: Plan) {
  const state = new RouterState();
  const clock = new Clock();
  const calls: Attempt[] = [];
  const open: typeof openAttempt = (channel, _model, _context, options, headers) => {
    const attempt = { channel, options, headers };
    calls.push(attempt);
    return plan(attempt);
  };
  const route = createRoutedStream({ state, openAttempt: open, now: clock.now, setTimer: clock.setTimer, clearTimer: clock.clearTimer });
  const commits: string[] = [];
  const request = (channels = [primary, backup], options: SimpleStreamOptions = {}) =>
    route(model, context, options, config(channels), "session", id => commits.push(id));
  const attempted = () => calls.map(call => call.channel.id);
  const cooldown = () => state.cooldownRemaining(model.id, primary.id, clock.now());
  return { state, clock, calls, route, request, attempted, commits, cooldown };
}

async function collect(events: AsyncIterable<AssistantMessageEvent>) {
  const result: AssistantMessageEvent[] = [];
  for await (const event of events) result.push(event);
  return result;
}

async function expectBackup(stream: AssistantMessageEventStream) {
  const events = await collect(stream);
  assert.deepEqual(events.map(event => event.type), ["start", "text_start", "text_delta", "done"]);
  for (const event of events) {
    if ("partial" in event) assert.equal(event.partial.model, backup.id);
  }
  assert.equal((await stream.result()).model, backup.id);
}

test("no data discards buffered events, fails over silently, then returns directly to primary at 60s", async () => {
  let first = true;
  const h = harness(attempt => {
    if (!first) return successful(attempt);
    first = false;
    return empty(attempt);
  });
  await expectBackup(h.request());
  assert.deepEqual(h.attempted(), ["primary", "backup"]);
  assert.deepEqual(h.commits, ["backup"]);
  assert.equal(h.cooldown(), 60_000);
  h.clock.advance(59_999);
  assert.equal((await h.request().result()).model, backup.id);
  h.clock.advance(1);
  assert.equal((await h.request().result()).model, primary.id);
  assert.deepEqual(h.attempted(), ["primary", "backup", "backup", "primary"]);
  assert.deepEqual(h.commits, ["backup", "backup", "primary"]);
  assert.equal(h.clock.timers.size, 0);
});

for (const failure of [new DOMException("client gone", "AbortError"), new Error("connection reset")]) {
  for (const committed of [false, true]) {
    test(`${failure.name} with a live caller ${committed ? "after" : "before"} first content cools for 60s`, async () => {
      const h = harness(async function* (attempt) {
        if (attempt.channel === backup) return yield* successful(attempt);
        attempt.headers({}, 200);
        const partial = message(primary.id, "x");
        yield { type: "start", partial };
        if (committed) yield { type: "text_delta", contentIndex: 0, delta: "x", partial };
        throw failure;
      });
      const { signal } = new AbortController();
      const stream = h.request([primary, backup], { signal });
      if (committed) {
        const events = await collect(stream);
        assert.deepEqual(events.map(event => event.type), ["start", "text_delta", "error"]);
        const result = await stream.result();
        assert.equal(result.stopReason, "error");
        assert.equal(result.errorMessage, failure.message);
        assert.deepEqual(result.content, [{ type: "text", text: "x" }]);
        assert.deepEqual(h.attempted(), ["primary"]);
        assert.deepEqual(h.commits, ["primary"]);
      } else {
        await expectBackup(stream);
        assert.deepEqual(h.attempted(), ["primary", "backup"]);
        assert.deepEqual(h.commits, ["backup"]);
      }
      assert.equal(signal.aborted, false);
      assert.equal(h.cooldown(), 60_000);
      assert.equal(h.clock.timers.size, 0);
    });
  }
}

for (const committed of [false, true]) {
  test(`caller cancellation ${committed ? "after" : "before"} commit stops a stalled iterator without failover`, async () => {
    const waiting = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const h = harness(async function* () {
      const partial = message(primary.id);
      yield { type: "start", partial };
      if (committed) yield { type: "text_delta", contentIndex: 0, delta: "answer", partial };
      waiting.resolve();
      await release.promise;
    });
    const caller = new AbortController();
    const stream = h.request([primary, backup], { signal: caller.signal });
    await waiting.promise;
    assert.equal(h.clock.timers.size, committed ? 0 : 1);
    caller.abort(new Error("user stopped"));
    const events = await collect(stream);
    assert.deepEqual(events.map(event => event.type), committed ? ["start", "text_delta", "error"] : ["error"]);
    const result = await stream.result();
    assert.equal(result.stopReason, "aborted");
    assert.equal(result.errorMessage, "user stopped");
    assert.equal(h.calls[0]!.options.signal!.aborted, true);
    assert.deepEqual(h.attempted(), ["primary"]);
    assert.equal(h.cooldown(), 0);
    assert.equal(h.clock.timers.size, 0);
    release.resolve();
  });
}

test("headers and empty deltas do not reset the single 120s first-content timeout", async () => {
  const waiting = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const h = harness(async function* (attempt) {
    if (attempt.channel === backup) return yield* successful(attempt);
    h.clock.advance(45_000);
    attempt.headers({}, 200);
    const partial = message(primary.id, "", 0);
    yield { type: "start", partial };
    yield { type: "thinking_start", contentIndex: 0, partial };
    yield { type: "thinking_delta", contentIndex: 0, delta: "", partial };
    yield { type: "text_start", contentIndex: 1, partial };
    yield { type: "text_delta", contentIndex: 1, delta: "", partial };
    waiting.resolve();
    await release.promise;
  });
  const stream = h.request();
  await waiting.promise;
  h.clock.advance(74_999);
  assert.deepEqual(h.attempted(), ["primary"]);
  assert.equal(h.calls[0]!.options.signal!.aborted, false);
  h.clock.advance(1);
  await expectBackup(stream);
  assert.deepEqual(h.attempted(), ["primary", "backup"]);
  assert.equal(h.calls[0]!.options.signal!.aborted, true);
  assert.equal(h.cooldown(), 60_000);
  assert.equal(h.clock.timers.size, 0);
  release.resolve();
});

test("a sole channel with no headers times out once at 120s without a doubled retry", async () => {
  const release = Promise.withResolvers<void>();
  const h = harness(async function* () { await release.promise; });
  const stream = h.request([primary]);
  h.clock.advance(119_999);
  assert.equal(h.calls[0]!.options.signal!.aborted, false);
  h.clock.advance(1);
  const result = await stream.result();
  assert.equal(result.stopReason, "error");
  assert.match(result.errorMessage!, /超时/);
  assert.equal(h.cooldown(), 60_000);
  assert.deepEqual(h.attempted(), ["primary"]);
  assert.equal(h.clock.timers.size, 0);
  release.resolve();
});

test("first content cancels the timer so long generation is not interrupted", async () => {
  const waiting = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const h = harness(async function* () {
    const result = message(primary.id);
    yield { type: "text_delta", contentIndex: 0, delta: "answer", partial: result };
    waiting.resolve();
    await release.promise;
    yield { type: "done", reason: "stop", message: result };
  });
  const stream = h.request();
  await waiting.promise;
  assert.equal(h.clock.timers.size, 0);
  h.clock.advance(130_000);
  assert.equal(h.calls[0]!.options.signal!.aborted, false);
  release.resolve();
  assert.equal((await stream.result()).stopReason, "stop");
  assert.deepEqual(h.attempted(), ["primary"]);
  assert.equal(h.cooldown(), 0);
});

for (const [label, error, cooldown] of [
  ["pre-response transport failure", { preResponseTransportFailure: true }, 0],
  ["HTTP 400", { errorStatus: 400 }, 0],
  ["HTTP 502", { errorStatus: 502 }, 60_000],
] as const) {
  test(`${label} switches channels with ${cooldown}ms cooldown`, async () => {
    let failed = false;
    const h = harness(async function* (attempt) {
      if (!failed) {
        failed = true;
        throw error;
      }
      yield* successful(attempt);
    });
    await expectBackup(h.request());
    assert.deepEqual(h.attempted(), ["primary", "backup"]);
    assert.equal(h.cooldown(), cooldown);
    assert.equal((await h.request().result()).model, cooldown ? backup.id : primary.id);
  });
}

test("HTTP 402 pauses the shared key across models until immediate recovery without a probe", async () => {
  let funded = false;
  const h = harness(async function* (attempt) {
    if (attempt.channel === primary && !funded) {
      attempt.headers({}, 402);
      throw new Error("rejected");
    }
    yield* successful(attempt);
  });
  await expectBackup(h.request());
  assert.equal(h.state.isBalanceBlocked(primary.apiKeyEnv), true);
  assert.equal(h.cooldown(), 0);
  funded = true;
  h.clock.advance(3_600_000);
  const other = { ...model, id: "other" };
  const cfg = { models: { other: config([primary]).models.logical! } };
  const blocked = await h.route(other, context, {}, cfg).result();
  assert.match(blocked.errorMessage!, /primary.*余额不足/);
  assert.match(recoverBalance(primary, { state: h.state }), /已解除余额暂停/);
  assert.equal(h.state.isBalanceBlocked(primary.apiKeyEnv), false);
  assert.deepEqual(h.attempted(), ["primary", "backup"]);
  assert.equal((await h.route(other, context, {}, cfg).result()).model, primary.id);
  assert.equal((await h.request().result()).model, primary.id);
  assert.deepEqual(h.attempted(), ["primary", "backup", "primary", "primary"]);
});

test("HTTP 429 passes Retry-After to state and routes directly to primary at expiry", async () => {
  let limited = true;
  const h = harness(async function* (attempt) {
    if (limited) {
      limited = false;
      attempt.headers({ "Retry-After": "3600" }, 429);
      throw new Error("rejected");
    }
    yield* successful(attempt);
  });
  await expectBackup(h.request());
  assert.equal(h.cooldown(), 3_600_000);
  h.clock.advance(3_599_999);
  assert.equal((await h.request().result()).model, backup.id);
  h.clock.advance(1);
  assert.equal((await h.request().result()).model, primary.id);
  assert.deepEqual(h.attempted(), ["primary", "backup", "backup", "primary"]);
});

test("slow output is kept, ranked last for 120s, and still usable as the only channel", async () => {
  let first = true;
  const h = harness(async function* (attempt) {
    if (!first) return yield* successful(attempt);
    first = false;
    h.clock.advance(9_000); // Prefill is not part of decode time.
    const result = message(primary.id, "slow answer", 30);
    result.usage.reasoningTokens = 20;
    yield { type: "text_delta", contentIndex: 0, delta: "slow answer", partial: result };
    h.clock.advance(2_000);
    yield { type: "done", reason: "stop", message: result };
  });
  const result = await h.request().result();
  assert.equal(result.stopReason, "stop");
  assert.deepEqual(result.content, [{ type: "text", text: "slow answer" }]);
  assert.equal(h.state.snapshot(model.id, [primary], h.clock.now())[0]!.tps, 15);
  assert.equal(h.cooldown(), 0);
  assert.equal((await h.request().result()).model, backup.id);
  assert.equal((await h.request([primary]).result()).model, primary.id);
  h.clock.advance(119_999);
  assert.equal((await h.request().result()).model, backup.id);
  h.clock.advance(1);
  assert.equal((await h.request().result()).model, primary.id);
  assert.deepEqual(h.attempted(), ["primary", "backup", "primary", "backup", "primary"]);
});

for (const kind of ["text_delta", "thinking_delta", "toolcall_start"] as const) {
  test(`a committed ${kind} prevents replay after an upstream error`, async () => {
    const h = harness(async function* (attempt): AsyncGenerator<AssistantMessageEvent> {
      attempt.headers({}, 200);
      const result = message(attempt.channel.id);
      yield { type: "start", partial: result };
      if (kind === "toolcall_start") yield { type: kind, contentIndex: 0, partial: result };
      else if (kind === "text_delta") yield { type: "text_delta", contentIndex: 0, delta: "x", partial: result };
      else yield { type: "thinking_delta", contentIndex: 0, delta: "x", partial: result };
      result.stopReason = "error";
      result.errorMessage = "upstream broke";
      yield { type: "error", reason: "error", error: result };
    });
    const stream = h.request();
    const events = await collect(stream);
    assert.deepEqual(h.attempted(), ["primary"]);
    assert.deepEqual(h.commits, ["primary"]);
    assert.equal(h.cooldown(), 60_000);
    assert.deepEqual(events.map(event => event.type), ["start", kind, "error"]);
    assert.equal((await stream.result()).errorMessage, "upstream broke");
    assert.equal(h.clock.timers.size, 0);
  });
}
