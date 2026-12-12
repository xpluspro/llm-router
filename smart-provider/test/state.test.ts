import assert from "node:assert/strict";
import test from "node:test";
import { RouterState } from "../src/state.js";

test("the first fault cools only its model/channel pair for exactly 60 seconds", () => {
  const state = new RouterState();
  state.recordFailure("a", "primary", 100);
  assert.equal(state.cooldownRemaining("a", "primary", 100), 60_000);
  assert.equal(state.isCooling("b", "primary", 100), false);
  assert.equal(state.isCooling("a", "backup", 100), false);
  assert.equal(state.isCooling("a", "primary", 60_099), true);
  assert.equal(state.isCooling("a", "primary", 60_100), false);
  const [row] = state.snapshot("a", [{ id: "primary" }], 60_100);
  assert.equal(row!.state, "ready");
  assert.equal(row!.reason, undefined);
  assert.equal(row!.cooldown, 0);
});

test("a success that started before a new fault cannot clear it or change its TPS", () => {
  const state = new RouterState();
  const revision = state.revision("a", "primary");
  state.recordFailure("a", "primary", 1_000, { kind: "rate" });
  state.recordSuccess("a", "primary", 2_000, 30, revision, 2_000);
  const [row] = state.snapshot("a", [{ id: "primary" }], 2_000);
  assert.equal(row!.state, "cooldown");
  assert.equal(row!.reason, "rate");
  assert.equal(row!.cooldown, 59_000);
  assert.equal(row!.tps, undefined);
  assert.equal(row!.success, 1);
});

test("TPS ignores short or small samples; 15 tok/s demotes without blocking for exactly 120s", () => {
  const state = new RouterState();
  state.recordSuccess("m", "short", 999, 30, 0, 2_000);
  state.recordSuccess("m", "few", 2_000, 29, 0, 2_000);
  state.recordSuccess("m", "slow", 2_000, 30, 0, 2_000);
  const channels = [{ id: "short" }, { id: "few" }, { id: "slow" }];
  const rows = state.snapshot("m", channels, 2_000);
  assert.deepEqual(rows.map(row => row.tps), [undefined, undefined, 15]);
  assert.deepEqual(rows.map(row => row.state), ["ready", "ready", "slow"]);
  assert.equal(state.isCooling("m", "slow", 2_000), false);
  assert.equal(state.isSlow("other", "slow", 2_000), false);
  assert.equal(state.isSlow("m", "slow", 121_999), true);
  assert.equal(state.isSlow("m", "slow", 122_000), false);
});

test("only a measured fast stream clears an active demotion", () => {
  const state = new RouterState();
  state.recordSuccess("m", "ch", 3_000, 30, 0, 3_000);
  state.recordSuccess("m", "ch", 999, 30, 0, 4_000);
  state.recordSuccess("m", "ch", 1_000, 29, 0, 5_000);
  assert.equal(state.isSlow("m", "ch", 5_000), true);
  assert.equal(state.snapshot("m", [{ id: "ch" }], 5_000)[0]!.tps, 10);
  state.recordSuccess("m", "ch", 1_000, 30, 0, 6_000);
  assert.equal(state.isSlow("m", "ch", 6_000), false);
  assert.equal(state.snapshot("m", [{ id: "ch" }], 6_000)[0]!.tps, 30);
});

test("concurrent commits share usage; late completion after clear cannot change the new board", () => {
  const state = new RouterState();
  const channel = { id: "relay", protocol: "openai" as const, apiKeyEnv: "UNUSED_TEST_ENV", upstreamModel: "a",
    baseUrl: "https://relay.example/v1", headers: { "User-Agent": "safe", Authorization: "unsafe" } };
  const a = state.recordCommit("a", channel, 100, 100);
  const b = state.recordCommit("a", channel, 400, 700);
  assert.equal(a.inFlight, 2);
  assert.equal(a.commits, 2);
  assert.equal(a.lastTtftMs, 400);
  assert.deepEqual(a.headers, { "User-Agent": "safe" });
  state.recordSuccess("a", "relay", 1000, 35, 0, 1100, a);
  state.finishCommit(a);
  assert.equal(b.inFlight, 1);
  assert.equal(b.lastTps, 35);
  state.clearSessionUsage();
  const next = state.recordCommit("a", channel, 50, 1200);
  state.recordSuccess("a", "relay", 1000, 42, 0, 1700, b);
  state.finishCommit(b);
  state.recordSuccess("a", "relay", 999, 50, 0, 2199, next);
  state.finishCommit(next);
  assert.equal(state.sessionUsage()[0]?.commits, 1);
  assert.equal(next.lastTps, undefined);
  assert.equal(next.inFlight, 0);
  assert.equal(state.snapshot("a", [channel])[0]?.tps, 42);
});

test("a balance block follows the credential across models until explicitly cleared", () => {
  const state = new RouterState();
  const primary = { id: "primary", apiKeyEnv: "KEY_A" };
  const alias = { ...primary, id: "alias" };
  const independent = { ...primary, apiKeyEnv: "KEY_B" };
  state.recordFailure("a", primary.id, 0, { kind: "balance" }, primary.apiKeyEnv);
  assert.equal(state.isBalanceBlocked("KEY_A"), true);
  assert.equal(state.isCooling("a", primary.id, 0), false);
  const rows = state.snapshot("b", [alias, independent], 86_400_000);
  assert.deepEqual(rows.map(row => row.state), ["balance", "ready"]);
  assert.equal(rows[0]!.reason, "balance");
  assert.equal(state.clearBalanceBlock("KEY_B"), false);
  assert.equal(state.clearBalanceBlock("KEY_A"), true);
  assert.equal(state.snapshot("a", [primary], 86_400_000)[0]!.state, "ready");
  assert.equal(state.snapshot("b", [alias], 86_400_000)[0]!.state, "ready");
  assert.equal(state.clearBalanceBlock("KEY_A"), false);
});

for (const kind of ["rate", "quota"] as const) {
  test(`${kind} honors long and zero Retry-After values without shortening an existing deadline`, () => {
    const state = new RouterState();
    state.recordFailure("m", "ch", 100, { kind, retryAfterMs: 3_600_000 }, "KEY");
    assert.equal(state.cooldownRemaining("m", "ch", 100), 3_600_000);
    state.recordFailure("m", "ch", 200, { kind, retryAfterMs: 1_000 }, "KEY");
    state.recordFailure("m", "ch", 300, { kind, retryAfterMs: 0 }, "KEY");
    assert.equal(state.snapshot("m", [{ id: "ch" }], 300)[0]!.reason, kind);
    assert.equal(state.cooldownRemaining("m", "ch", 3_600_099), 1);
    assert.equal(state.isCooling("m", "ch", 3_600_100), false);
    state.recordFailure("m", "ch", 3_600_100, { kind, retryAfterMs: 0 }, "KEY");
    assert.equal(state.isCooling("m", "ch", 3_600_100), false);
    assert.equal(state.isBalanceBlocked("KEY"), false);
  });

  test(`${kind} without Retry-After uses 60s even on repeated failures`, () => {
    const state = new RouterState();
    state.recordFailure("m", "ch", 10, { kind });
    assert.equal(state.cooldownRemaining("m", "ch", 10), 60_000);
    state.recordFailure("m", "ch", 20, { kind });
    assert.equal(state.cooldownRemaining("m", "ch", 20), 60_000);
  });
}
