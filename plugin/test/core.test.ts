import { strict as assert } from "node:assert";
import { test } from "node:test";
import { RouterClient, eventBelongsToSession, normalizeBaseUrl, type ActionRequest } from "../src/core";
import { modelFromDiscovery } from "../src/adapter";

test("normalizes router URL and namespaces discovered models", () => {
  assert.equal(normalizeBaseUrl("http://127.0.0.1:8080///"), "http://127.0.0.1:8080");
  assert.equal(modelFromDiscovery({ id: "gpt-6.2-astra" })?.id, "router/gpt-6.2-astra");
});

test("filters events by native session id", () => {
  assert.equal(eventBelongsToSession({ type: "retry", session_id: "s1" }, "s1"), true);
  assert.equal(eventBelongsToSession({ type: "retry", session_id: "s2" }, "s1"), false);
  assert.equal(eventBelongsToSession({ type: "update" }, "s1"), false);
});

test("sends an unpin action without channel", async () => {
  let body = "";
  const client = new RouterClient({
    baseUrl: "http://router.test",
    fetch: async (_input, init) => {
      body = String(init?.body ?? "");
      return new Response(JSON.stringify({ ok: true }), { status: 200, headers: { "content-type": "application/json" } });
    },
  });
  const action: ActionRequest = { model: "gpt-6.2-astra", action: "unpin", session_id: "s1" };
  await client.action(action);
  assert.deepEqual(JSON.parse(body), action);
});
