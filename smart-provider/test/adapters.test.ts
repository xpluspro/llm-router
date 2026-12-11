import { createServer } from "node:http";
import type { IncomingHttpHeaders } from "node:http";
import type { AddressInfo } from "node:net";
import assert from "node:assert/strict";
import test from "node:test";
import type { Context, Model, SimpleStreamOptions } from "@oh-my-pi/pi-ai";
import { openAttempt, type ChannelConfig } from "../src/adapters";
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
  const server = createServer((request, response) => {
    requestUrl = request.url ?? "";
    requestAuthorization = request.headers.authorization;
    requestHeaders = request.headers;
    const chunks: Buffer[] = [];
    request.on("data", (chunk: Buffer | string) => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
    request.on("end", () => {
      requestBody = Buffer.concat(chunks).toString("utf8");
      response.writeHead(200, { "content-type": "text/event-stream", "x-response-ready": "yes" });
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
      channel({ api: "openai-responses", baseUrl: `http://127.0.0.1:${address.port}/v1` }),
      model,
      context,
      {
        apiKey: "caller-secret",
        maxTokens: 23,
        headers: { authorization: "caller-secret", "x-api-key": "caller-secret", "x-request-id": "safe-header" },
      },
      (headers) => { receivedHeaders = headers; },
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
    assert.equal(requestBody.includes("caller-secret"), false);
    assert.match(requestBody, /"max_output_tokens":23/);
    assert.equal(receivedHeaders?.["x-response-ready"], "yes");
  } finally {
    if (original === undefined) delete process.env.SMART_PROVIDER_TEST_KEY;
    else process.env.SMART_PROVIDER_TEST_KEY = original;
    const closed = Promise.withResolvers<void>();
    server.close((error) => error ? closed.reject(error) : closed.resolve());
    await closed.promise;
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
