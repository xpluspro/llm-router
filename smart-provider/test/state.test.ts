import assert from "node:assert/strict";
import test from "node:test";
import { INITIAL_FAULT_COOLDOWN_MS, MAX_PROBE_BACKOFF_MS, RouterState, SLOW_CHANNEL_COOLDOWN_MS, STICKY_TTL_MS, getState } from "../src/state.js";

test("sticky backup routes are isolated by session and model and expire at twenty minutes", () => {
  const state = new RouterState();
  state.rememberBackup("logical", "session-a", "backup", 10_000);
  assert.equal(state.sticky("logical", "session-a", 10_000 + STICKY_TTL_MS - 1), "backup");
  assert.equal(state.sticky("other", "session-a", 10_000), undefined);
  assert.equal(state.sticky("logical", "session-b", 10_000), undefined);
  assert.equal(state.sticky("logical", "session-a", 10_000 + STICKY_TTL_MS), undefined);
  state.rememberBackup("logical", "session-a", "backup", 0);
  state.clearSession("session-a");
  assert.equal(state.sticky("logical", "session-a", 0), undefined);
});

test("TPS requires thirty net output tokens and one second; fifteen TPS cools for 120 seconds", () => {
  const state = new RouterState();
  state.recordSuccess("m", "short", 999, 30, 0, 1_000);
  state.recordSuccess("m", "few", 2_000, 29, 0, 1_000);
  state.recordSuccess("m", "slow", 2_000, 30, 0, 1_000);
  state.recordSuccess("m", "fast", 1_000, 30, 0, 1_000);
  assert.equal(state.snapshot("m", [{ id: "short" }], 1_000)[0]!.tps, undefined);
  assert.equal(state.snapshot("m", [{ id: "few" }], 1_000)[0]!.tps, undefined);
  assert.equal(state.cooldownRemaining("m", "slow", 1_000), SLOW_CHANNEL_COOLDOWN_MS);
  assert.equal(state.cooldownRemaining("m", "fast", 1_000), 0);
  assert.equal(state.snapshot("m", [{ id: "fast" }], 1_000)[0]!.tps, 30);
});

test("half-open trials are single-flight, double failed revival backoff, and cap at ten minutes", () => {
  const state = new RouterState();
  state.recordFailure("m", "ch", 0);
  assert.equal(state.beginProbe("m", "ch", INITIAL_FAULT_COOLDOWN_MS - 1), undefined);
  let now = INITIAL_FAULT_COOLDOWN_MS;
  let expected = INITIAL_FAULT_COOLDOWN_MS;
  for (let i = 0; i < 6; i++) {
    const lease = state.beginProbe("m", "ch", now);
    assert.notEqual(lease, undefined);
    assert.equal(state.beginProbe("m", "ch", now), undefined);
    state.endProbe("m", "ch", lease!, false, now);
    expected = Math.min(MAX_PROBE_BACKOFF_MS, expected * 2);
    assert.equal(state.cooldownRemaining("m", "ch", now), expected);
    now += expected;
  }
  const lease = state.beginProbe("m", "ch", now)!;
  state.endProbe("m", "ch", lease, true, now);
  assert.equal(state.needsProbe("m", "ch"), false);
});

test("shared channel IDs do not share models; stale concurrent successes cannot close a new circuit", () => {
  const state = new RouterState();
  const revision = state.revision("a", "ch");
  state.recordFailure("a", "ch", 0);
  state.recordSuccess("a", "ch", 1_000, 60, revision, 0);
  assert.equal(state.isCooling("a", "ch", 0), true);
  assert.equal(state.isCooling("b", "ch", 0), false);
  const lease = state.beginProbe("a", "ch", INITIAL_FAULT_COOLDOWN_MS)!;
  state.endProbe("a", "ch", lease, undefined, INITIAL_FAULT_COOLDOWN_MS);
  assert.equal(state.snapshot("a", [{ id: "ch" }], INITIAL_FAULT_COOLDOWN_MS)[0]!.state, "awaiting probe");
  assert.equal(getState(), getState());
});
