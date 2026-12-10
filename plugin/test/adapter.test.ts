import { strict as assert } from "node:assert";
import { test } from "node:test";
import { registerRouterExtension, type HostApi, type HostEventHandler } from "../src/adapter";

test("uses the native session manager for router request headers", () => {
  const handlers = new Map<string, HostEventHandler>();
  const host: HostApi = {
    on: (name, handler) => handlers.set(name, handler),
    registerProvider: () => undefined,
  };
  registerRouterExtension(host, { offline: true });
  const headers: { headers?: Record<string, string | null> } = {};
  handlers.get("before_provider_headers")?.(headers, { model: { id: "router/gpt-6.2-astra", provider: "llm-router" }, sessionManager: { getSessionId: () => "native-session" } });
  assert.equal(headers.headers?.["X-Session-Id"], "native-session");
});

test("does not add router headers to unrelated providers", () => {
  const handlers = new Map<string, HostEventHandler>();
  const host: HostApi = {
    on: (name, handler) => handlers.set(name, handler),
    registerProvider: () => undefined,
  };
  registerRouterExtension(host, { offline: true });
  const headers: { headers?: Record<string, string | null> } = {};
  handlers.get("before_provider_headers")?.(headers, { model: { id: "gpt-4", provider: "openai" }, sessionManager: { getSessionId: () => "foreign-session" } });
  assert.equal(headers.headers?.["X-Session-Id"], undefined);
});

test("normalizes the namespaced model before the gateway request", () => {
  const handlers = new Map<string, HostEventHandler>();
  const host: HostApi = {
    on: (name, handler) => handlers.set(name, handler),
    registerProvider: () => undefined,
  };
  registerRouterExtension(host, { offline: true });
  const rewritten = handlers.get("before_provider_request")?.({ payload: { model: "router/gpt-6.2-astra" } }, {});
  assert.deepEqual(rewritten, { model: "gpt-6.2-astra" });
});
test("registered router mode command persists strategy for active native session", async () => {
  const commands = new Map<string, { handler: (args: string, context: { sessionManager?: { getSessionId?: () => string }; ui?: { notify?: (message: string, level?: "info" | "warning" | "error") => void } }) => unknown }>();
  const requests: Array<{ url: string; body: string }> = [];
  const host: HostApi = {
    on: () => undefined,
    registerCommand: (name, config) => commands.set(name, config),
  };
  registerRouterExtension(host, {
    offline: false,
    baseUrl: "http://router.test",
    fetch: async (input, init) => {
      requests.push({ url: String(input), body: String(init?.body ?? "") });
      return new Response(JSON.stringify({ ok: true }), { status: 200, headers: { "content-type": "application/json" } });
    },
  });
  await commands.get("router")?.handler("mode cost_first", { sessionManager: { getSessionId: () => "native-session" } });
  assert.equal(requests[0].url, "http://router.test/api/strategy");
  assert.deepEqual(JSON.parse(requests[0].body), { scope: "session", target: "native-session", strategy: "cost_first" });
});

test("shows immediate SSE strategy and route cost updates", async () => {
  const statuses: string[] = [];
  const { promise, resolve } = Promise.withResolvers<void>();
  const host: HostApi = { on: () => undefined };
  const runtime = registerRouterExtension(host, {
    baseUrl: "http://router.test",
    fetch: async input => {
      if (String(input).includes("/api/events")) {
        const encoder = new TextEncoder();
        const stream = new ReadableStream({ start(controller) {
          controller.enqueue(encoder.encode('data: {"type":"strategy","scope":"global","strategy":"speed_first"}\n\n'));
          controller.enqueue(encoder.encode('data: {"type":"route","session_id":"s1","model":"m","channel":"p","strategy":"speed_first","effective_cost_cny":0.125}\n\n'));
          controller.close();
        } });
        return new Response(stream, { headers: { "content-type": "text/event-stream" } });
      }
      return new Response(JSON.stringify({ effective_strategy: "strict_priority" }), { status: 200, headers: { "content-type": "application/json" } });
    },
  });
  const context = { sessionId: "s1", model: { id: "m" }, ui: { setStatus: (_key: string, value: string | undefined) => { if (value) statuses.push(value); if (statuses.length >= 2) resolve(); } } };
  runtime.startEvents(context, 5000);
  await promise;
  runtime.stop();
  assert.equal(statuses.some(value => value.includes("strategy=strict_priority")), true);
  assert.equal(statuses.some(value => value.includes("price_cny_per_million=0.1250")), true);
});
