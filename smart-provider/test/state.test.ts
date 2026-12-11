import assert from "node:assert/strict";
import test from "node:test";
import { INITIAL_FAULT_COOLDOWN_MS, MAX_PROBE_BACKOFF_MS, RouterState, STICKY_TTL_MS, getState } from "../src/state.js";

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

test("only measured slow streams affect ranking, never availability", () => {
  const state = new RouterState();
  state.recordSuccess("m", "short", 999, 30, 0, 1_000);
  state.recordSuccess("m", "few", 2_000, 29, 0, 1_000);
  state.recordSuccess("m", "slow", 2_000, 30, 0, 1_000);
  state.recordSuccess("m", "fast", 1_000, 30, 0, 1_000);
  assert.equal(state.snapshot("m", [{ id: "short" }], 1_000)[0]!.tps, undefined);
  assert.equal(state.snapshot("m", [{ id: "few" }], 1_000)[0]!.tps, undefined);
  assert.equal(state.isSlow("m", "short", 1_000), false);
  assert.equal(state.isSlow("m", "few", 1_000), false);
  assert.equal(state.isSlow("m", "slow", 1_000), true);
  assert.equal(state.snapshot("m", [{ id: "slow" }], 1_000)[0]!.state, "ready");
  assert.equal(state.needsProbe("m", "slow"), false);
  assert.equal(state.isSlow("m", "slow", 121_000), false);
  state.recordSuccess("m", "slow", 1_000, 31, state.revision("m", "slow"), 2_000);
  assert.equal(state.isSlow("m", "slow", 2_000), false);
  assert.equal(state.isSlow("m", "fast", 1_000), false);
  assert.equal(state.snapshot("m", [{ id: "fast" }], 1_000)[0]!.tps, 30);
});

test("attributable faults need two recent failures without an intervening success", () => {
  const state = new RouterState();
  const fault = { kind: "other" } as const;
  state.recordFailure("m", "ch", 0, fault);
  assert.equal(state.needsProbe("m", "ch"), false);
  state.recordFailure("m", "ch", 60_000, fault); // The first observation has expired.
  assert.equal(state.needsProbe("m", "ch"), false);
  state.recordSuccess("m", "ch", 1, 0, state.revision("m", "ch"), 60_001);
  state.recordFailure("m", "ch", 60_002, fault);
  assert.equal(state.needsProbe("m", "ch"), false);
  state.recordFailure("m", "ch", 60_003, fault);
  assert.equal(state.cooldownRemaining("m", "ch", 60_003), INITIAL_FAULT_COOLDOWN_MS);
});

test("half-open trials are single-flight, double failed revival backoff, and cap at ten minutes", () => {
  const state = new RouterState();
  state.recordFailure("m", "ch", 0, { kind: "rate" });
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
  state.recordFailure("a", "ch", 0);
  state.recordSuccess("a", "ch", 1_000, 60, revision, 0);
  assert.equal(state.isCooling("a", "ch", 0), true);
  assert.equal(state.isCooling("b", "ch", 0), false);
  const lease = state.beginProbe("a", "ch", INITIAL_FAULT_COOLDOWN_MS)!;
  state.endProbe("a", "ch", lease, undefined, INITIAL_FAULT_COOLDOWN_MS);
  assert.equal(state.snapshot("a", [{ id: "ch" }], INITIAL_FAULT_COOLDOWN_MS)[0]!.state, "awaiting probe");
  assert.equal(getState(), getState());
});

test("a balance fault blocks only the shared credential, with no timer or automatic revival", () => {
  const state = new RouterState();
  const shared = { id: "primary", apiKeyEnv: "KEY_A" };
  const independent = { id: "primary", apiKeyEnv: "KEY_B" };
  state.recordFailure("a", shared.id, 0, { kind: "other" });
  state.recordFailure("a", shared.id, 0, { kind: "balance" }, shared.apiKeyEnv);
  assert.equal(state.beginProbe("a", shared.id, MAX_PROBE_BACKOFF_MS * 100), undefined);
  assert.equal(state.snapshot("b", [shared], MAX_PROBE_BACKOFF_MS * 100)[0]!.state, "balance");
  assert.equal(state.snapshot("b", [shared], 0)[0]!.reason, "balance");
  assert.equal(state.snapshot("b", [independent], 0)[0]!.state, "ready");
  assert.equal(state.beginBalanceCheck(independent.apiKeyEnv), false);
  assert.equal(state.beginBalanceCheck(shared.apiKeyEnv), true);
  assert.equal(state.beginBalanceCheck(shared.apiKeyEnv), false);
  state.recordFailure("b", "alias", 2, { kind: "balance" }, shared.apiKeyEnv);
  assert.equal(state.beginBalanceCheck(shared.apiKeyEnv), false);
  state.endBalanceCheck(shared.apiKeyEnv, true);
  assert.equal(state.isBalanceBlocked(shared.apiKeyEnv), true);
  assert.equal(state.beginBalanceCheck(shared.apiKeyEnv), true);
  state.endBalanceCheck(shared.apiKeyEnv, false);
  assert.equal(state.isBalanceBlocked(shared.apiKeyEnv), true);
  assert.equal(state.beginBalanceCheck(shared.apiKeyEnv), true);
  state.endBalanceCheck(shared.apiKeyEnv, true);
  state.recordFailure("a", shared.id, 3, { kind: "other" }); // Recovery starts with fresh evidence.
  assert.equal(state.snapshot("a", [shared], 3)[0]!.state, "ready");
  assert.equal(state.snapshot("b", [{ ...shared, id: "alias" }], 3)[0]!.state, "ready");
});

test("a half-open trial that discovers insufficient balance needs only manual recovery", () => {
  const state = new RouterState();
  state.recordFailure("m", "ch", 0, { kind: "rate" });
  const lease = state.beginProbe("m", "ch", INITIAL_FAULT_COOLDOWN_MS)!;
  state.endProbe("m", "ch", lease, false, INITIAL_FAULT_COOLDOWN_MS, { kind: "balance" }, "KEY");
  assert.equal(state.needsProbe("m", "ch"), false);
  assert.equal(state.beginBalanceCheck("KEY"), true);
  state.endBalanceCheck("KEY", true);
  assert.equal(state.snapshot("m", [{ id: "ch", apiKeyEnv: "KEY" }], INITIAL_FAULT_COOLDOWN_MS)[0]!.state, "ready");
});

test("rate and ambiguous quota honor outstanding Retry-After deadlines, including long and zero delays", () => {
  const state = new RouterState();
  const delay = MAX_PROBE_BACKOFF_MS + 1000;
  state.recordFailure("m", "ch", 10, { kind: "rate", retryAfterMs: delay }, "KEY");
  state.recordFailure("m", "ch", 20, { kind: "rate", retryAfterMs: 100 }, "KEY");
  assert.equal(state.snapshot("m", [{ id: "ch" }], 20)[0]!.reason, "rate");
  assert.equal(state.beginProbe("m", "ch", delay + 9), undefined);
  const lease = state.beginProbe("m", "ch", delay + 10)!;
  state.endProbe("m", "ch", lease, false, delay + 10, { kind: "quota", retryAfterMs: 0 }, "KEY");
  assert.equal(state.isBalanceBlocked("KEY"), false);
  assert.equal(state.snapshot("m", [{ id: "ch" }], delay + 10)[0]!.reason, "quota");
  const next = state.beginProbe("m", "ch", delay + 10)!;
  assert.notEqual(next, undefined);
  state.endProbe("m", "ch", next, true, delay + 10);
  assert.equal(state.snapshot("m", [{ id: "ch" }], delay + 10)[0]!.reason, undefined);
});

test("without Retry-After, repeated quota and rate failures increase backoff before and after probing", () => {
  const state = new RouterState();
  state.recordFailure("m", "ch", 0, { kind: "quota" });
  assert.equal(state.cooldownRemaining("m", "ch", 0), INITIAL_FAULT_COOLDOWN_MS);
  state.recordFailure("m", "ch", 10, { kind: "rate" });
  assert.equal(state.cooldownRemaining("m", "ch", 10), 2 * INITIAL_FAULT_COOLDOWN_MS);
  const now = 10 + 2 * INITIAL_FAULT_COOLDOWN_MS;
  const lease = state.beginProbe("m", "ch", now)!;
  state.endProbe("m", "ch", lease, false, now, { kind: "quota" });
  assert.equal(state.cooldownRemaining("m", "ch", now), 4 * INITIAL_FAULT_COOLDOWN_MS);
});
