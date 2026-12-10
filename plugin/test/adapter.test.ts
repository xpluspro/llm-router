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
  handlers.get("before_provider_headers")?.(headers, { sessionManager: { getSessionId: () => "native-session" } });
  assert.equal(headers.headers?.["X-Session-Id"], "native-session");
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
