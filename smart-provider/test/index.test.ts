import assert from "node:assert/strict";
import test from "node:test";
import { getState } from "../src/state.js";
import smartProviderExtension, { parseChannelsConfig } from "../src/index.js";

const valid: {
  models: Record<string, {
    channels: Array<Record<string, unknown>>;
    contextWindow: number;
    maxTokens: number;
  }>;
} = {
  models: {
    fast: {
      channels: [
        {
          id: "primary",
          protocol: "openai",
          baseUrl: "https://api.example.com/v1",
          apiKeyEnv: "PRIMARY_KEY",
          upstreamModel: "model-a",
        },
        {
          id: "backup",
          protocol: "anthropic",
          baseUrl: "https://anthropic.example.com",
          apiKeyEnv: "BACKUP_KEY",
          upstreamModel: "model-b",
        },
      ],
      contextWindow: 128000,
      maxTokens: 4096,
    },
  },
};

test("validates channel configuration while preserving failover order", () => {
  const parsed = parseChannelsConfig(valid);
  assert.deepEqual(parsed.models.fast.channels.map(channel => channel.id), ["primary", "backup"]);
  assert.equal(parsed.models.fast.channels[0]?.baseUrl, "https://api.example.com/v1");
});

test("validates optional channel headers and header deadlines", () => {
  const custom = structuredClone(valid);
  custom.models.fast.channels[0]!.headers = { "User-Agent": "router-test" };
  custom.models.fast.channels[0]!.headerTimeoutMs = 45_000;
  const parsed = parseChannelsConfig(custom);
  assert.deepEqual(parsed.models.fast.channels[0]?.headers, { "User-Agent": "router-test" });
  assert.equal(parsed.models.fast.channels[0]?.headerTimeoutMs, 45_000);

  for (const timeout of [0, -1, 1.5, NaN, Infinity, "45000", null]) {
    const invalid = structuredClone(valid);
    invalid.models.fast.channels[0]!.headerTimeoutMs = timeout;
    assert.throws(() => parseChannelsConfig(invalid), /headerTimeoutMs must be a positive integer/);
  }
  const badHeaders = structuredClone(valid);
  badHeaders.models.fast.channels[0]!.headers = { "User-Agent": 1 };
  assert.throws(() => parseChannelsConfig(badHeaders), /headers must be an object of string values/);
});

test("static and discovered channels accept only known tiers and finite positive USD thresholds", () => {
  for (const isProvider of [false, true]) {
    const parse = (tier: unknown, lowBalanceUsd: unknown) => {
      const entry = { ...valid.models.fast.channels[0], tier, lowBalanceUsd };
      return isProvider ? parseChannelsConfig({ providers: [entry] }).providers![0]!
        : parseChannelsConfig({ models: { fast: { ...valid.models.fast, channels: [entry] } } }).models.fast.channels[0]!;
    };
    assert.equal(parse("standard", 0.25).lowBalanceUsd, 0.25);
    assert.equal(parse("expensive", 3).tier, "expensive");
    for (const tier of [null, 0, "cheap"]) assert.throws(() => parse(tier, 2), /tier/);
    for (const limit of [null, 0, -1, NaN, Infinity, "2"]) assert.throws(() => parse("standard", limit), /lowBalanceUsd/);
  }
});

test("rejects empty channel chains and duplicate channel identities", () => {
  assert.throws(() => parseChannelsConfig({ models: { fast: { ...valid.models.fast, channels: [] } } }), /non-empty ordered array/);
  const duplicate = structuredClone(valid);
  duplicate.models.fast.channels[1]!.id = "primary";
  assert.throws(() => parseChannelsConfig(duplicate), /duplicate channel id/);
});

test("rejects unsafe or malformed channel inputs before provider registration", () => {
  const badProtocol = structuredClone(valid);
  badProtocol.models.fast.channels[0]!.protocol = "other";
  assert.throws(() => parseChannelsConfig(badProtocol), /protocol must be openai, anthropic, or google/);

  const badKeyName = structuredClone(valid);
  badKeyName.models.fast.channels[0]!.apiKeyEnv = "not-a-variable!";
  assert.throws(() => parseChannelsConfig(badKeyName), /apiKeyEnv must be an environment variable name/);

  const badUrl = structuredClone(valid);
  badUrl.models.fast.channels[0]!.baseUrl = "file:///tmp/provider";
  assert.throws(() => parseChannelsConfig(badUrl), /absolute HTTP\(S\) URL/);
});

test("rejects an API that does not match its channel protocol", () => {
  const mismatch = structuredClone(valid);
  mismatch.models.fast.channels[0]!.api = "anthropic-messages";
  assert.throws(() => parseChannelsConfig(mismatch), /api is unsupported for protocol openai/);
});

test("requires finite positive integer model capacities", () => {
  assert.throws(() => parseChannelsConfig({ models: { fast: { ...valid.models.fast, maxTokens: 0 } } }), /maxTokens must be a positive integer/);
  assert.throws(() => parseChannelsConfig({ models: { fast: { ...valid.models.fast, contextWindow: 1.5 } } }), /contextWindow must be a positive integer/);
});

test("validates provider-based auto-discovery configuration", () => {
  const parsed = parseChannelsConfig({
    discovery: { contextWindow: 272_000, maxTokens: 8_192, maxContextWindow: 272_000, timeoutMs: 5_000, cacheTtlMs: 0 },
    providers: [
      {
        id: "micu-cheap",
        protocol: "openai",
        api: "openai-responses",
        baseUrl: "https://www.micuapi.ai/v1/",
        apiKeyEnv: "MICU_GPT_CHEAP_API_KEY",
        exclude: ["^gemini-"],
        aliases: { "gpt-6.2-astra-preview": "gpt-6.2-astra" },
      },
    ],
  });
  assert.equal(parsed.providers?.length, 1);
  assert.equal(parsed.providers?.[0]?.baseUrl, "https://www.micuapi.ai/v1");
  assert.equal(parsed.discovery?.maxContextWindow, 272_000);
  assert.equal(parsed.discovery?.cacheTtlMs, 0);

  assert.throws(() => parseChannelsConfig({ providers: [] }), /non-empty ordered array/);
  assert.throws(() => parseChannelsConfig({
    providers: [
      { id: "dup", protocol: "openai", baseUrl: "https://a.example/v1", apiKeyEnv: "KEY_A" },
      { id: "dup", protocol: "openai", baseUrl: "https://b.example/v1", apiKeyEnv: "KEY_B" },
    ],
  }), /duplicate provider id/);
  assert.throws(() => parseChannelsConfig({
    providers: [
      { id: "bad-regex", protocol: "openai", baseUrl: "https://a.example/v1", apiKeyEnv: "KEY_A", include: ["[unclosed"] },
    ],
  }), /invalid regex/);
});


test("interrupted router turns continue once, respecting cancellation, pending input and limits", async () => {
  let end!: (event: object, ctx: object) => Promise<void>;
  const sent: string[] = [];
  await smartProviderExtension({
    registerProvider() {}, registerCommand() {},
    on(name: string, handler: typeof end) { if (name === "agent_end") end = handler; },
    async sendUserMessage(text: string, opts: {deliverAs: string}) {
      assert.equal(opts.deliverAs, "followUp");
      sent.push(text);
    },
  } as unknown as Parameters<typeof smartProviderExtension>[0]);
  const ctx = { model: {provider: "router"}, hasPendingMessages: () => false, ui: {notify() {}} };
  const cut = {role: "assistant", stopReason: "error", content: [{type: "text", text: "partial"}], errorMessage: "ECONNRESET"};
  const event = { messages: [cut] };
  await end({ messages: [{...cut, stopReason: "aborted"}] }, ctx);
  await end({ ...event, willContinue: true }, ctx);
  await end(event, {...ctx, hasPendingMessages: () => true});
  await end({ messages: [{...cut, errorStatus: 401}] }, ctx);
  assert.equal(sent.length, 0);
  await end(event, ctx);
  await end(event, ctx);
  assert.equal(sent.length, 1);
  assert.match(sent[0]!, /^continue/);
  for (let n = 0; n < 3; n++) await end({messages: [{...cut, stopReason: "length"}]}, ctx);
  assert.equal(sent.length, 3);
  const state = getState();
  const timeout = () => end({ messages: [{ ...cut, errorMessage: "ETIMEDOUT" }] }, ctx);
  try {
    for (const limit of [0, 1, 5]) {
      state.resumeLimit = limit;
      const before: number = sent.length;
      for (let i = 0; i <= limit; i++) await timeout();
      assert.equal(sent.length - before, limit);
    }
  } finally { state.resumeLimit = 3; }
});
