import assert from "node:assert/strict";
import test from "node:test";
import { parseChannelsConfig } from "../src/index.js";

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
