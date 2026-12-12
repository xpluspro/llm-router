import assert from "node:assert/strict";
import test from "node:test";
import { BalanceCache, parseBalance } from "../src/balance.js";
import { RouterState } from "../src/state.js";

const source = { baseUrl: "https://relay.example:8080/openai/v1", apiKeyEnv: "ROUTER_TEST_QUOTA" };

test("only a same-origin canonical slash redirect can receive the balance token", async () => {
  process.env[source.apiKeyEnv] = "test-only";
  try {
    for (const location of ["/api/usage/token/", "https://other.example/api/usage/token/"]) {
      const cache = new BalanceCache({ fetch: async (url, init) => {
        assert.equal(init?.redirect, "manual");
        if (String(url).endsWith("token")) return new Response(null, { status: 301, headers: { location } });
        return Response.json({ data: { total_available: 500_000 } });
      } });
      assert.deepEqual(await cache.refresh(source), location.startsWith("/") ? { kind: "usd", usd: 1 } : undefined);
    }
  } finally { delete process.env[source.apiKeyEnv]; }
});

test("balance uses the smaller valid quota, including zero; unlimited wins", () => {
  for (const [user, usd] of [[600_000, 1.2], [0, 0], [2_000_000, 2], [-1, 2], [NaN, 2], ["0", 2]] as const) {
    assert.deepEqual(parseBalance({ data: { total_available: 1_000_000, user_quota: { total_available: user } } }), { kind: "usd", usd });
  }
  assert.deepEqual(parseBalance({ data: { unlimited_quota: true, total_available: 0 } }), { kind: "unlimited" });
  for (const invalid of [null, "200", Infinity, -1, NaN, undefined]) {
    assert.equal(parseBalance({ data: { total_available: invalid, user_quota: { total_available: 1 } } }), undefined);
  }
  assert.equal(parseBalance({ success: false, data: { total_available: 0 } }), undefined);
});

test("balance is cached by origin and key name, coalescing requests through the 60s TTL", async () => {
  const alias = { ...source, baseUrl: "https://relay.example:8080/v2" };
  const other = { ...source, apiKeyEnv: "ROUTER_TEST_OTHER_QUOTA" };
  const requests: Array<[string, RequestInit]> = [];
  let now = 0;
  const cache = new BalanceCache({ now: () => now, fetch: async (url, init) => {
    requests.push([String(url), init!]);
    return Response.json({ data: { total_available: 4_150_000 } });
  } });
  process.env[source.apiKeyEnv] = process.env[other.apiKeyEnv] = "test-only";
  try {
    const custom = { ...source, headers: { "uSeR-aGeNt": "custom", Cookie: "bad", authorization: "bad", "X-Api-Key": "bad" } };
    await Promise.all([cache.refresh(custom), cache.refresh(alias)]);
    assert.deepEqual(cache.peek(alias), { value: { kind: "usd", usd: 8.3 }, stale: false });
    const [url, init] = requests[0]!;
    assert.equal(url, "https://relay.example:8080/api/usage/token");
    assert.equal(init.method, "GET");
    assert.deepEqual(init.headers, { "User-Agent": "custom", Accept: "application/json", Authorization: "Bearer test-only" });
    assert.ok(init.signal);
    now = 59_999;
    await cache.refresh(alias);
    assert.equal(requests.length, 1);
    now++;
    assert.equal(cache.peek(source)?.stale, true);
    await cache.refresh(alias);
    assert.equal(new Headers(requests[1]![1].headers).get("user-agent"), "omp-smart-provider/0.1");
    await cache.refresh(other);
    await cache.refresh({ ...alias, baseUrl: "https://relay.example" });
    assert.equal(requests.length, 4);
  } finally {
    delete process.env[source.apiKeyEnv];
    delete process.env[other.apiKeyEnv];
  }
});

test("HTTP, JSON, and transport failures never block routing; turn refresh retains stale balances until recovery", async () => {
  let now = 0;
  let calls = 0;
  const cache = new BalanceCache({ now: () => now, fetch: async () => {
    switch (++calls) {
      case 1: return new Response(null, { status: 402 });
      case 2: return Response.json({ data: { total_available: 500_000 } });
      case 3: return new Response("not json");
      case 4: throw new Error("timeout");
      default: return Response.json({ data: { unlimited_quota: true } });
    }
  } });
  const state = new RouterState(cache);
  const channel = { ...source, id: "relay", protocol: "openai" as const, upstreamModel: "m" };
  process.env[source.apiKeyEnv] = "test-only";
  try {
    const row = state.recordCommit("m", channel, 40);
    assert.equal(await cache.refresh(source), undefined);
    assert.equal(state.isBalanceBlocked(channel.apiKeyEnv), false);
    assert.equal(state.isCooling("m", channel.id), false);
    state.finishCommit(row);
    const updated = Promise.withResolvers<void>();
    const off = state.subscribe(updated.resolve);
    state.refreshBalances();
    await updated.promise;
    off();
    assert.equal(cache.peek(source)?.stale, false);
    now += 60_000;
    for (let i = 0; i < 2; i++) {
      await cache.refresh(source);
      assert.deepEqual(cache.peek(source), { value: { kind: "usd", usd: 1 }, stale: true });
    }
    assert.deepEqual(await cache.refresh(source), { kind: "unlimited" });
    assert.equal(cache.peek(source)?.stale, false);
  } finally {
    delete process.env[source.apiKeyEnv];
  }
});
