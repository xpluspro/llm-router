import { createServer } from "node:http";
import type { IncomingHttpHeaders } from "node:http";
import type { AddressInfo } from "node:net";
import assert from "node:assert/strict";
import test from "node:test";
import type { Context, Model, SimpleStreamOptions } from "@oh-my-pi/pi-ai";
import { isPreResponseTransportFailure, openAttempt, type ChannelConfig } from "../src/adapters";
import { classifyFailure } from "../src/failure.js";
const model = {
  id: "logical",
  name: "Logical",
  provider: "smart",
  api: "openai-completions",
  baseUrl: "https://invalid.example/v1",
  reasoning: false,
  contextWindow: 4096,
  maxTokens: 128,
  input: ["text"],
  output: ["text"],
  identity: { class: "unknown" },
  compat: {},
} as unknown as Model;
const context = {
  messages: [{ role: "user", content: "hello", timestamp: Date.now() }],
} as Context;
const onHeaders = () => {};

function channel(overrides: Partial<ChannelConfig> = {}): ChannelConfig {
  return {
    id: "primary",
    protocol: "openai",
    baseUrl: "https://provider.example/v1",
    apiKeyEnv: "SMART_PROVIDER_TEST_KEY",
    upstreamModel: "upstream-model",
    ...overrides,
  };
}

test("OpenAI Responses uses the channel key and reports response headers", async () => {
  const original = process.env.SMART_PROVIDER_TEST_KEY;
  process.env.SMART_PROVIDER_TEST_KEY = "channel-secret";
  let requestUrl = "";
  let requestAuthorization: string | undefined;
  let requestHeaders: IncomingHttpHeaders = {};
  let requestBody = "";
  let receivedHeaders: Record<string, string | null> | undefined;
  let headerCalls = 0;
  const server = createServer((request, response) => {
    requestUrl = request.url ?? "";
    requestAuthorization = request.headers.authorization;
    requestHeaders = request.headers;
    const chunks: Buffer[] = [];
    request.on("data", (chunk: Buffer | string) => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
    request.on("end", () => {
      requestBody = Buffer.concat(chunks).toString("utf8");
      response.writeHead(200, { "content-type": "text/event-stream", "x-response-ready": "yes", "set-cookie": "fixture-cookie" });
      response.end('data: {"type":"response.completed","response":{"id":"resp_test","status":"completed","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}\n\n');
    });
  });
  const listening = Promise.withResolvers<void>();
  server.once("error", listening.reject);
  server.listen(0, "127.0.0.1", listening.resolve);
  await listening.promise;
  const address = server.address() as AddressInfo;
  try {
    const stream = openAttempt(
      channel({
        api: "openai-responses", baseUrl: `http://127.0.0.1:${address.port}/v1`,
        headers: { "User-Agent": "codex_cli_rs/0.77.0", authorization: "wrong-channel-secret", "x-api-key": "wrong-channel-secret" },
      }),
      model,
      context,
      {
        apiKey: "caller-secret",
        maxTokens: 23,
        headers: { authorization: "caller-secret", "x-api-key": "caller-secret", "x-request-id": "safe-header" },
      },
      (headers) => { headerCalls++; receivedHeaders = headers; },
    );
    let failureMessage = "";
    try {
      for await (const event of stream) {
        if (event.type === "error") failureMessage = event.error.errorMessage ?? "provider error";
      }
    } catch (error) {
      failureMessage = error instanceof Error ? error.message : "provider stream threw";
    }
    const safeFailureMessage = failureMessage.replace(/channel-secret|caller-secret/g, "[redacted]");
    assert.match(requestUrl, /\/v1\/responses$/, `stream ended before loopback request: ${safeFailureMessage}`);
    assert.equal(requestAuthorization === `Bearer ${process.env.SMART_PROVIDER_TEST_KEY}`, true);
    assert.equal(requestHeaders["x-api-key"] === undefined, true);
    assert.equal(requestHeaders["x-request-id"], "safe-header");
    assert.equal(requestHeaders["user-agent"], "codex_cli_rs/0.77.0");
    assert.equal(requestBody.includes("caller-secret"), false);
    assert.match(requestBody, /"max_output_tokens":23/);
    assert.equal(receivedHeaders?.["x-response-ready"], "yes");
    assert.equal(headerCalls, 1);
    assert.equal(receivedHeaders?.["set-cookie"], undefined);
  } finally {
    if (original === undefined) delete process.env.SMART_PROVIDER_TEST_KEY;
    else process.env.SMART_PROVIDER_TEST_KEY = original;
    const closed = Promise.withResolvers<void>();
    server.close((error) => error ? closed.reject(error) : closed.resolve());
    await closed.promise;
  }
});

test("native HTTP adapters surface one rejection with its Retry-After or billing code", async () => {
  const apiKeyEnv = "SMART_PROVIDER_LOOPBACK_QUOTA_KEY";
  const original = process.env[apiKeyEnv];
  let requests = 0;
  let code = "";
  const server = createServer((request, response) => {
    requests++;
    request.resume();
    response.writeHead(429, { "content-type": "application/json", "Retry-After": "12" });
    response.end(JSON.stringify({ error: { code, message: "Request rejected (private diagnostic)" } }));
  });
  const listening = Promise.withResolvers<void>();
  server.once("error", listening.reject);
  server.listen(0, "127.0.0.1", listening.resolve);
  await listening.promise;
  try {
    process.env[apiKeyEnv] = "local-fixture";
    const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}/v1`;
    for (const [protocol, api, machineCode, kind] of [
      ["openai", "openai-completions", "", "rate"],
      ["openai", "openai-responses", "insufficient_balance", "balance"],
      ["anthropic", "anthropic-messages", "insufficient_quota", "quota"],
      ["google", "google-generative-ai", "", "rate"],
    ] as const) {
      const before = requests;
      code = machineCode;
      let metadata: { headers: Record<string, string | null>; status?: number } | undefined;
      let terminal;
      const stream = openAttempt(channel({ protocol, api, apiKeyEnv, baseUrl }), model, context,
        { signal: AbortSignal.timeout(4_000) }, (headers, status) => { metadata = { headers, status }; });
      for await (const event of stream) if (event.type === "error") terminal = event;
      assert.equal(requests - before, 1, api);
      assert.equal(metadata?.status, 429, api);
      assert.equal(metadata?.headers["retry-after"], "12", api);
      assert.equal(terminal?.reason, "error", api);
      assert.equal(terminal.error.errorStatus, 429, api);
      assert.equal(isPreResponseTransportFailure(terminal.error), false, api);
      assert.doesNotMatch(terminal.error.errorMessage ?? "", /private diagnostic/);
      const failure = classifyFailure(terminal.error, metadata.headers, metadata.status);
      assert.deepEqual(failure, kind === "balance" ? { kind } : { kind, retryAfterMs: 12000 }, api);
    }
  } finally {
    if (original === undefined) delete process.env[apiKeyEnv];
    else process.env[apiKeyEnv] = original;
    server.closeAllConnections();
    const closed = Promise.withResolvers<void>();
    server.close((error) => error ? closed.reject(error) : closed.resolve());
    await closed.promise;
  }
});

test("one attempt does not resend an empty chat turn or a transient Responses failure", async () => {
  const apiKeyEnv = "SMART_PROVIDER_REPLAY_TEST_KEY";
  const original = process.env[apiKeyEnv];
  process.env[apiKeyEnv] = "fixture";
  try {
    for (const api of ["openai-completions", "openai-responses"] as const) {
      let requests = 0;
      const emptyChat = api === "openai-completions";
      const stream = openAttempt(channel({ api, apiKeyEnv }), model, context, {
        signal: AbortSignal.timeout(3_000),
        fetch: async () => {
          requests++;
          return emptyChat ? new Response([
            'data: {"choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}]}',
            'data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}',
            "data: [DONE]", "",
          ].join("\n\n"), { headers: { "content-type": "text/event-stream" } })
            : Response.json({ error: { message: "Busy" } }, { status: 503 });
        },
      }, onHeaders);
      let terminal;
      for await (const event of stream) if (event.type === "done" || event.type === "error") terminal = event;
      assert.equal(requests, 1, api);
      if (emptyChat) {
        assert.equal(terminal?.type, "done");
        assert.deepEqual(terminal.message.content, []);
      } else {
        assert.equal(terminal?.type, "error");
        assert.equal(terminal.error.errorStatus, 503);
      }
    }
  } finally {
    if (original === undefined) delete process.env[apiKeyEnv];
    else process.env[apiKeyEnv] = original;
  }
});

test("aborting a live attempt reaches the fetch body after response headers", async () => {
  const apiKeyEnv = "SMART_PROVIDER_STREAM_FIXTURE";
  const original = process.env[apiKeyEnv];
  process.env[apiKeyEnv] = "fixture";
  const attempt = new AbortController();
  let body: ReadableStreamDefaultController<Uint8Array> | undefined;
  let requestSignal: AbortSignal | null | undefined;
  try {
    const stream = openAttempt(channel({ apiKeyEnv }), model, context, {
      signal: attempt.signal,
      fetch: async (_input, init) => {
        requestSignal = init?.signal;
        return new Response(new ReadableStream<Uint8Array>({
          start(controller) {
            body = controller;
            controller.enqueue(new TextEncoder().encode('data: {"choices":[{"index":0,"delta":{"content":"hello"}}]}\n\n'));
          },
        }), { headers: { "content-type": "text/event-stream" } });
      },
    }, onHeaders);
    for await (const event of stream) {
      if (event.type !== "text_delta") continue;
      assert.equal(requestSignal?.aborted, false);
      attempt.abort(new Error("ETIMEDOUT"));
      break;
    }
    assert.equal(requestSignal?.aborted, true);
  } finally {
    body?.error(new Error("fixture closed"));
    if (original === undefined) delete process.env[apiKeyEnv];
    else process.env[apiKeyEnv] = original;
  }
});
test("fetch failures retain their origin across SDK wrappers without exposing credentials", async () => {
  const apiKeyEnv = "SMART_PROVIDER_TRANSPORT_FIXTURE";
  const original = process.env[apiKeyEnv];
  process.env[apiKeyEnv] = "private-fixture";
  try {
    for (const [protocol, api] of [
      ["openai", "openai-completions"], ["openai", "openai-responses"],
      ["anthropic", "anthropic-messages"], ["google", "google-generative-ai"],
    ] as const) {
      let calls = 0;
      let headers = 0;
      const stream = openAttempt(channel({ protocol, api, apiKeyEnv }), model, context, {
        fetch: async () => { calls++; throw new TypeError("fetch failed: private-fixture"); },
      }, () => { headers++; });
      let terminal;
      for await (const event of stream) if (event.type === "error") terminal = event;
      assert.equal(terminal?.reason, "error", api);
      assert.equal(isPreResponseTransportFailure(terminal.error), true, api);
      assert.equal(terminal.error.errorStatus, undefined, api);
      assert.doesNotMatch(JSON.stringify(terminal.error), /private-fixture/);
      assert.equal(headers, 0, api);
      assert.equal(calls, 1, api);
    }
  } finally {
    if (original === undefined) delete process.env[apiKeyEnv];
    else process.env[apiKeyEnv] = original;
  }
});

test("HTTP errors remain upstream faults, including when fetch wraps the response status", async () => {
  const apiKeyEnv = "SMART_PROVIDER_HTTP_FIXTURE";
  const original = process.env[apiKeyEnv];
  process.env[apiKeyEnv] = "private-fixture";
  try {
    for (const wrapped of [false, true]) {
      const stream = openAttempt(channel({ apiKeyEnv }), model, context, {
        fetch: async () => {
          if (wrapped) throw new Error("SDK error", { cause: { response: { status: 403 }, code: "insufficient_balance" } });
          return Response.json({ error: { message: "Invalid request" } }, { status: 422 });
        },
      }, onHeaders);
      let terminal;
      for await (const event of stream) if (event.type === "error") terminal = event;
      assert.equal(terminal?.reason, "error");
      assert.equal(terminal.error.errorStatus, wrapped ? 403 : 422);
      assert.equal(classifyFailure(terminal.error).kind, wrapped ? "balance" : "other");
      assert.equal(isPreResponseTransportFailure(terminal.error), false);
    }
  } finally {
    if (original === undefined) delete process.env[apiKeyEnv];
    else process.env[apiKeyEnv] = original;
  }
});

test("protocol mismatches are rejected instead of falling through to another adapter", () => {
  assert.throws(
    () => openAttempt(channel({ protocol: "anthropic", api: "openai-responses" }), model, context, {}, onHeaders),
    /Unsupported Anthropic API/,
  );
});

test("a caller API key cannot substitute for a missing channel credential", () => {
  const original = process.env.SMART_PROVIDER_TEST_KEY;
  delete process.env.SMART_PROVIDER_TEST_KEY;
  try {
    const options: SimpleStreamOptions = { apiKey: "caller-secret", maxTokens: 23 };
    assert.throws(
      () => openAttempt(channel(), model, context, options, onHeaders),
      /Missing API key environment variable 'SMART_PROVIDER_TEST_KEY'/,
    );
  } finally {
    if (original !== undefined) process.env.SMART_PROVIDER_TEST_KEY = original;
  }
});
