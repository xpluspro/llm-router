import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
  aggregateDiscoveredModels,
  DEFAULT_DISCOVERY,
  discoverProviderCatalogs,
  parseModelsResponse,
  type ProviderSourceConfig,
} from "../src/discovery.js";
import { parseChannelsConfig, resolveChannelsConfig } from "../src/index.js";

function withTempDir<T>(fn: (dir: string) => Promise<T>): Promise<T> {
  const dir = mkdtempSync(join(tmpdir(), "smart-provider-discovery-"));
  return fn(dir).finally(() => rmSync(dir, { recursive: true, force: true }));
}

async function withMockServer(
  handler: (req: { url: string; headers: Record<string, string | string[] | undefined> }) => { status: number; body: unknown },
  fn: (baseUrl: string) => Promise<void>,
): Promise<void> {
  const server = createServer((req, res) => {
    const result = handler({ url: req.url ?? "", headers: req.headers });
    res.writeHead(result.status, { "Content-Type": "application/json" });
    res.end(JSON.stringify(result.body));
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", () => resolve()));
  const { port } = server.address() as AddressInfo;
  try {
    await fn(`http://127.0.0.1:${port}/v1`);
  } finally {
    await new Promise<void>(resolve => server.close(() => resolve()));
  }
}

test("parses OpenAI, Anthropic, and Google model list payloads", () => {
  const openai = parseModelsResponse({
    data: [
      { id: "gpt-6.2-astra", context_length: 400_000, max_output_tokens: 16_384, reasoning: true },
      { id: "gpt-6.2-astra" },
    ],
  }, "openai");
  assert.deepEqual(openai, [
    { upstreamModel: "gpt-6.2-astra", contextWindow: 400_000, maxTokens: 16_384, reasoning: true },
  ]);

  const google = parseModelsResponse({
    models: [
      { name: "models/gemini-4-neon", inputTokenLimit: 1_000_000, outputTokenLimit: 65_536 },
    ],
  }, "google");
  assert.deepEqual(google, [
    { upstreamModel: "gemini-4-neon", contextWindow: 1_000_000, maxTokens: 65_536 },
  ]);
});

test("aggregates multi-provider models in priority order with filters, aliases, caps, and static overrides", () => {
  const providers: ProviderSourceConfig[] = [
    {
      id: "cheap",
      protocol: "openai",
      api: "openai-responses",
      baseUrl: "https://cheap.example/v1",
      apiKeyEnv: "CHEAP_KEY",
      headers: { "User-Agent": "codex_cli_rs/0.77.0" },
      exclude: ["^gemini-"],
    },
    {
      id: "backup",
      protocol: "openai",
      api: "openai-responses",
      baseUrl: "https://backup.example/v1",
      apiKeyEnv: "BACKUP_KEY",
      tier: "expensive",
      lowBalanceUsd: 3.75,
      aliases: { "gpt-6.2-astra-preview": "gpt-6.2-astra" },
    },
    {
      id: "gemini-relay",
      protocol: "openai",
      api: "openai-completions",
      baseUrl: "https://gem.example/v1",
      apiKeyEnv: "GEM_KEY",
      headerTimeoutMs: 45_000,
      include: ["^gemini-"],
    },
  ];

  const catalog = {
    cheap: [
      { upstreamModel: "gpt-6.2-astra", contextWindow: 400_000, maxTokens: 32_000 },
      { upstreamModel: "gemini-4-neon", contextWindow: 1_000_000, maxTokens: 65_536 },
    ],
    backup: [
      { upstreamModel: "gpt-6.2-astra-preview", contextWindow: 200_000, maxTokens: 16_000 },
      { upstreamModel: "gpt-6.1-sol" },
    ],
    "gemini-relay": [
      { upstreamModel: "gemini-4-neon", contextWindow: 1_000_000, maxTokens: 65_536 },
      { upstreamModel: "gpt-6.2-astra" },
    ],
  };

  const models = aggregateDiscoveredModels(
    providers,
    catalog,
    { ...DEFAULT_DISCOVERY, maxContextWindow: 272_000, maxTokens: 8_192 },
    {
      "custom-pinned": {
        channels: [{
          id: "static-only",
          protocol: "openai",
          baseUrl: "https://static.example/v1",
          apiKeyEnv: "STATIC_KEY",
          upstreamModel: "custom-model",
        }],
        contextWindow: 64_000,
        maxTokens: 4_096,
      },
    },
  );

  assert.deepEqual(models["gpt-6.2-astra"]?.channels.map(c => [c.id, c.upstreamModel]), [
    ["cheap", "gpt-6.2-astra"],
    ["backup", "gpt-6.2-astra-preview"],
  ]);
  assert.equal(models["gpt-6.2-astra"]?.contextWindow, 200_000);
  assert.equal(models["gpt-6.2-astra"]?.channels[1]?.tier, "expensive");
  assert.equal(models["gpt-6.1-sol"]?.channels[0]?.lowBalanceUsd, 3.75);
  assert.equal(models["gpt-6.2-astra"]?.channels[0]?.tier, undefined);
  assert.equal(models["gpt-6.2-astra"]?.maxTokens, 16_000);
  assert.equal(models["gpt-6.2-astra"]?.reasoning, true);

  assert.deepEqual(models["gemini-4-neon"]?.channels.map(c => c.id), ["gemini-relay"]);
  assert.equal(models["gemini-4-neon"]?.contextWindow, 272_000);
  assert.equal(models["gemini-4-neon"]?.channels[0]?.headerTimeoutMs, 45_000);

  assert.deepEqual(models["gpt-6.1-sol"]?.channels.map(c => c.id), ["backup"]);
  assert.equal(models["gpt-6.1-sol"]?.contextWindow, 272_000);
  assert.equal(models["gpt-6.1-sol"]?.maxTokens, 8_192);

  assert.deepEqual(models["custom-pinned"]?.channels.map(c => c.id), ["static-only"]);
});

test("discovers live /models over HTTP, filters credential headers, caches results, and falls back on outage", async () => {
  await withTempDir(async dir => {
    const cachePath = join(dir, ".cache.json");
    let failRequests = false;
    let seenAuth: string | string[] | undefined;
    let seenUa: string | string[] | undefined;
    let calls = 0;

    await withMockServer(req => {
      calls += 1;
      seenAuth = req.headers.authorization;
      seenUa = req.headers["user-agent"];
      if (failRequests) return { status: 503, body: { error: "down" } };
      return {
        status: 200,
        body: {
          data: [
            { id: "gpt-6.2-astra", context_length: 400_000 },
            { id: "gpt-6.1-sol" },
          ],
        },
      };
    }, async baseUrl => {
      const config = parseChannelsConfig({
        discovery: { maxContextWindow: 272_000, cacheTtlMs: 60_000 },
        providers: [
          {
            id: "relay-a",
            protocol: "openai",
            api: "openai-responses",
            baseUrl,
            apiKeyEnv: "TEST_RELAY_A_KEY",
            headers: { "User-Agent": "custom-agent", Authorization: "Bearer spoofed" },
          },
          {
            id: "relay-missing-key",
            protocol: "openai",
            baseUrl,
            apiKeyEnv: "UNSET_KEY_FOR_TEST",
          },
        ],
      });

      let now = 1_000_000;
      const env = { TEST_RELAY_A_KEY: "real-secret" };

      const first = await resolveChannelsConfig(config, join(dir, "channels.json"), {
        cachePath,
        env,
        now: () => now,
      });
      assert.equal(calls, 1);
      assert.equal(seenAuth, "Bearer real-secret");
      assert.equal(seenUa, "custom-agent");
      assert.deepEqual(first.discovery?.liveProviders, ["relay-a"]);
      assert.deepEqual(first.discovery?.failedProviders, [{ id: "relay-missing-key", reason: "missing UNSET_KEY_FOR_TEST" }]);
      assert.deepEqual(Object.keys(first.config.models).sort(), ["gpt-6.1-sol", "gpt-6.2-astra"]);

      // Within TTL: served from cache without hitting HTTP.
      now += 10_000;
      const cached = await resolveChannelsConfig(config, join(dir, "channels.json"), {
        cachePath,
        env,
        now: () => now,
      });
      assert.equal(calls, 1);
      assert.deepEqual(cached.discovery?.cachedProviders, ["relay-a"]);
      assert.deepEqual(Object.keys(cached.config.models).sort(), ["gpt-6.1-sol", "gpt-6.2-astra"]);

      // Force refresh during outage: attempts HTTP and falls back to disk cache.
      failRequests = true;
      const fallback = await resolveChannelsConfig(config, join(dir, "channels.json"), {
        cachePath,
        env,
        now: () => now,
        forceRefresh: true,
      });
      assert.equal(calls, 2);
      assert.deepEqual(fallback.discovery?.cachedProviders, ["relay-a"]);
      assert.equal(fallback.discovery?.failedProviders.some(f => f.id === "relay-a" && f.reason === "HTTP 503"), true);
      assert.deepEqual(Object.keys(fallback.config.models).sort(), ["gpt-6.1-sol", "gpt-6.2-astra"]);
    });
  });
});

test("discoverProviderCatalogs keeps per-provider isolation when one provider fails", async () => {
  await withTempDir(async dir => {
    const cachePath = join(dir, ".cache.json");
    const providers: ProviderSourceConfig[] = [
      { id: "ok", protocol: "openai", baseUrl: "https://ok.example/v1", apiKeyEnv: "OK_KEY" },
      { id: "bad", protocol: "openai", baseUrl: "https://bad.example/v1", apiKeyEnv: "BAD_KEY" },
    ];
    const mockFetch: typeof fetch = async input => {
      const url = String(input);
      if (url.startsWith("https://ok.example")) {
        return new Response(JSON.stringify({ data: [{ id: "gpt-6.1-sol" }] }), { status: 200 });
      }
      throw new Error("connection refused");
    };
    const result = await discoverProviderCatalogs(providers, DEFAULT_DISCOVERY, {
      fetch: mockFetch,
      env: { OK_KEY: "k1", BAD_KEY: "k2" },
      cachePath,
    });
    assert.deepEqual(result.liveProviders, ["ok"]);
    assert.equal(result.failedProviders.length, 1);
    assert.equal(result.failedProviders[0]?.id, "bad");
    assert.deepEqual(result.catalog.ok?.map(m => m.upstreamModel), ["gpt-6.1-sol"]);
  });
});
