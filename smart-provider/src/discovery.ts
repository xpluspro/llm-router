import { mkdirSync, readFileSync, renameSync, unlinkSync, writeFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import type { ChannelConfig, ChannelProtocol } from "./adapters.js";

export interface ProviderSourceConfig {
  tier?: "standard" | "expensive";
  lowBalanceUsd?: number;
  id: string;
  protocol: ChannelProtocol;
  baseUrl: string;
  apiKeyEnv: string;
  api?: string;
  headers?: Record<string, string>;
  headerTimeoutMs?: number;
  /** Optional regex patterns (case-insensitive) an upstream model ID must match to be included. */
  include?: string[];
  /** Optional regex patterns (case-insensitive) that exclude matching upstream model IDs. */
  exclude?: string[];
  /** Optional exact upstreamModel -> logicalModel mapping. */
  aliases?: Record<string, string>;
  /** Optional default reasoning flag for discovered models from this provider. */
  isReasoning?: boolean;
  /** Optional fallback contextWindow when upstream /models omits it. */
  contextWindow?: number;
  /** Optional fallback maxTokens when upstream /models omits it. */
  maxTokens?: number;
}

export interface DiscoveryDefaults {
  contextWindow: number;
  maxTokens: number;
  /** Upper bound applied to discovered contextWindow values when set. */
  maxContextWindow?: number;
  reasoning?: boolean;
  timeoutMs: number;
  cacheTtlMs: number;
  /** Cache file path (relative to channels.json directory if not absolute). */
  cacheFile?: string;
}

export interface DiscoveredModel {
  upstreamModel: string;
  contextWindow?: number;
  maxTokens?: number;
  reasoning?: boolean;
}

export interface DiscoveryCacheEntry {
  fetchedAt: number;
  models: DiscoveredModel[];
}

export interface DiscoveryCache {
  version: 1;
  providers: Record<string, DiscoveryCacheEntry>;
}

export interface DiscoveryResult {
  catalog: Record<string, DiscoveredModel[]>;
  liveProviders: string[];
  cachedProviders: string[];
  failedProviders: Array<{ id: string; reason: string }>;
}

export interface DiscoveryOptions {
  fetch?: typeof fetch;
  now?: () => number;
  env?: NodeJS.ProcessEnv;
  forceRefresh?: boolean;
  cachePath?: string;
}

export const DEFAULT_DISCOVERY: DiscoveryDefaults = {
  contextWindow: 272_000,
  maxTokens: 8_192,
  timeoutMs: 10_000,
  cacheTtlMs: 30 * 60 * 1000,
};

const AUTH_HEADER_NAMES: Record<string, true> = {
  authorization: true,
  "proxy-authorization": true,
  cookie: true,
  "set-cookie": true,
  "x-api-key": true,
  "api-key": true,
  "anthropic-api-key": true,
  "x-goog-api-key": true,
};

const REASONING_NAME_RE =
  /(?:^|[-_./])(o1|o3|o4|r1|qwq|thinking|reasoner|gpt-5|gpt-6|gemini-2\.5|gemini-3|gemini-4|claude-(?:3-7|3\.7|4|sonnet-4|opus-4))(?:$|[-_./])/i;

function safeHeaders(headers: Record<string, string> | undefined): Record<string, string> {
  const result: Record<string, string> = {};
  if (!headers) return result;
  for (const [name, value] of Object.entries(headers)) {
    if (AUTH_HEADER_NAMES[name.toLowerCase()] !== true) result[name] = value;
  }
  return result;
}

function positiveInt(value: unknown): number | undefined {
  return typeof value === "number" && Number.isSafeInteger(value) && value > 0 ? value : undefined;
}

function modelsEndpoint(provider: ProviderSourceConfig, apiKey: string): { url: string; headers: Record<string, string> } {
  const base = provider.baseUrl.endsWith("/") ? provider.baseUrl.slice(0, -1) : provider.baseUrl;
  const headers = safeHeaders(provider.headers);
  if (provider.protocol === "anthropic") {
    const url = /[/]v\d+$/.test(base) ? `${base}/models` : `${base}/v1/models`;
    headers["x-api-key"] = apiKey;
    headers["anthropic-version"] ??= "2023-06-01";
    return { url, headers };
  }
  if (provider.protocol === "google") {
    const url = /[/]v1(?:beta)?$/.test(base) ? `${base}/models` : `${base}/v1beta/models`;
    headers["x-goog-api-key"] = apiKey;
    return { url, headers };
  }
  headers.Authorization = `Bearer ${apiKey}`;
  return { url: `${base}/models`, headers };
}

function parseModelRecord(raw: unknown, protocol: ChannelProtocol): DiscoveredModel | undefined {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return undefined;
  const entry = raw as Record<string, unknown>;
  let id: string | undefined;
  if (typeof entry.id === "string" && entry.id.trim() !== "") {
    id = entry.id.trim();
  } else if (protocol === "google" && typeof entry.name === "string" && entry.name.trim() !== "") {
    const trimmed = entry.name.trim();
    id = trimmed.startsWith("models/") ? trimmed.slice("models/".length) : trimmed;
  }
  if (!id) return undefined;

  const contextWindow =
    positiveInt(entry.context_length) ??
    positiveInt(entry.contextWindow) ??
    positiveInt(entry.context_window) ??
    positiveInt(entry.max_context_length) ??
    positiveInt(entry.inputTokenLimit);

  const maxTokens =
    positiveInt(entry.max_output_tokens) ??
    positiveInt(entry.maxTokens) ??
    positiveInt(entry.max_completion_tokens) ??
    positiveInt(entry.outputTokenLimit);

  let reasoning: boolean | undefined;
  if (typeof entry.reasoning === "boolean") reasoning = entry.reasoning;
  else if (typeof entry.thinking === "boolean") reasoning = entry.thinking;
  else if (typeof entry.supports_reasoning === "boolean") reasoning = entry.supports_reasoning;

  return {
    upstreamModel: id,
    ...(contextWindow === undefined ? {} : { contextWindow }),
    ...(maxTokens === undefined ? {} : { maxTokens }),
    ...(reasoning === undefined ? {} : { reasoning }),
  };
}

export function parseModelsResponse(payload: unknown, protocol: ChannelProtocol): DiscoveredModel[] {
  if (!payload || typeof payload !== "object") return [];
  const obj = payload as Record<string, unknown>;
  const list = Array.isArray(payload)
    ? payload
    : Array.isArray(obj.data)
      ? obj.data
      : Array.isArray(obj.models)
        ? obj.models
        : [];
  const seen = new Set<string>();
  const models: DiscoveredModel[] = [];
  for (const item of list) {
    const parsed = parseModelRecord(item, protocol);
    if (!parsed || seen.has(parsed.upstreamModel)) continue;
    seen.add(parsed.upstreamModel);
    models.push(parsed);
  }
  return models;
}

export function readDiscoveryCache(cachePath: string): DiscoveryCache {
  try {
    const raw = JSON.parse(readFileSync(cachePath, "utf8")) as unknown;
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) return { version: 1, providers: {} };
    const record = raw as Record<string, unknown>;
    if (record.version !== 1 || !record.providers || typeof record.providers !== "object" || Array.isArray(record.providers)) {
      return { version: 1, providers: {} };
    }
    const providers: Record<string, DiscoveryCacheEntry> = {};
    for (const [id, entry] of Object.entries(record.providers as Record<string, unknown>)) {
      if (!entry || typeof entry !== "object" || Array.isArray(entry)) continue;
      const e = entry as Record<string, unknown>;
      if (typeof e.fetchedAt !== "number" || !Number.isFinite(e.fetchedAt) || !Array.isArray(e.models)) continue;
      const models = e.models
        .map(item => parseModelRecord(item, "openai") ?? (
          item && typeof item === "object" && typeof (item as Record<string, unknown>).upstreamModel === "string"
            ? {
                upstreamModel: ((item as Record<string, unknown>).upstreamModel as string).trim(),
                ...(positiveInt((item as Record<string, unknown>).contextWindow) === undefined ? {} : { contextWindow: (item as Record<string, unknown>).contextWindow as number }),
                ...(positiveInt((item as Record<string, unknown>).maxTokens) === undefined ? {} : { maxTokens: (item as Record<string, unknown>).maxTokens as number }),
                ...(typeof (item as Record<string, unknown>).reasoning === "boolean" ? { reasoning: (item as Record<string, unknown>).reasoning as boolean } : {}),
              }
            : undefined
        ))
        .filter((m): m is DiscoveredModel => Boolean(m && m.upstreamModel));
      providers[id] = { fetchedAt: e.fetchedAt, models };
    }
    return { version: 1, providers };
  } catch {
    return { version: 1, providers: {} };
  }
}

export function writeDiscoveryCache(cachePath: string, cache: DiscoveryCache): void {
  const fullPath = resolve(cachePath);
  const dir = dirname(fullPath);
  mkdirSync(dir, { recursive: true });
  const tempPath = `${fullPath}.${process.pid}.${Date.now()}.tmp`;
  try {
    writeFileSync(tempPath, `${JSON.stringify(cache, null, 2)}
`, { encoding: "utf8", mode: 0o600 });
    renameSync(tempPath, fullPath);
  } catch {
    try {
      unlinkSync(tempPath);
    } catch {
      // ignore cleanup failure
    }
  }
}

async function fetchProviderModels(
  provider: ProviderSourceConfig,
  apiKey: string,
  timeoutMs: number,
  fetchImpl: typeof fetch,
): Promise<DiscoveredModel[]> {
  const { url, headers } = modelsEndpoint(provider, apiKey);
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const response = await fetchImpl(url, {
      method: "GET",
      headers: { Accept: "application/json", ...headers },
      signal: controller.signal,
    });
    if (!response.ok) {
      throw new Error(`HTTP ${response.status}`);
    }
    const payload = await response.json();
    return parseModelsResponse(payload, provider.protocol);
  } finally {
    clearTimeout(timer);
  }
}

export async function discoverProviderCatalogs(
  providers: readonly ProviderSourceConfig[],
  defaults: DiscoveryDefaults,
  options: DiscoveryOptions = {},
): Promise<DiscoveryResult> {
  const fetchImpl = options.fetch ?? fetch;
  const now = options.now ?? (() => Date.now());
  const env = options.env ?? process.env;
  const cachePath = options.cachePath;
  const cache: DiscoveryCache = cachePath ? readDiscoveryCache(cachePath) : { version: 1, providers: {} };

  const catalog: Record<string, DiscoveredModel[]> = {};
  const liveProviders: string[] = [];
  const cachedProviders: string[] = [];
  const failedProviders: Array<{ id: string; reason: string }> = [];
  let cacheDirty = false;

  await Promise.all(providers.map(async provider => {
    const cached = cache.providers[provider.id];
    const current = now();
    if (!options.forceRefresh && cached && cached.models.length > 0 && current - cached.fetchedAt < defaults.cacheTtlMs) {
      catalog[provider.id] = cached.models;
      cachedProviders.push(provider.id);
      return;
    }

    const apiKey = env[provider.apiKeyEnv]?.trim();
    if (!apiKey) {
      if (cached && cached.models.length > 0) {
        catalog[provider.id] = cached.models;
        cachedProviders.push(provider.id);
      } else {
        failedProviders.push({ id: provider.id, reason: `missing ${provider.apiKeyEnv}` });
      }
      return;
    }

    try {
      const models = await fetchProviderModels(provider, apiKey, defaults.timeoutMs, fetchImpl);
      if (models.length === 0) {
        throw new Error("empty model list");
      }
      catalog[provider.id] = models;
      cache.providers[provider.id] = { fetchedAt: current, models };
      cacheDirty = true;
      liveProviders.push(provider.id);
    } catch (error) {
      const reason = error instanceof Error ? error.message : String(error);
      if (cached && cached.models.length > 0) {
        catalog[provider.id] = cached.models;
        cachedProviders.push(provider.id);
      }
      failedProviders.push({ id: provider.id, reason });
    }
  }));

  if (cachePath && cacheDirty) {
    writeDiscoveryCache(cachePath, cache);
  }

  return { catalog, liveProviders, cachedProviders, failedProviders };
}

function matchesFilters(modelId: string, include?: readonly string[], exclude?: readonly string[]): boolean {
  if (include && include.length > 0) {
    if (!include.some(pattern => new RegExp(pattern, "i").test(modelId))) return false;
  }
  if (exclude && exclude.length > 0) {
    if (exclude.some(pattern => new RegExp(pattern, "i").test(modelId))) return false;
  }
  return true;
}

function inferReasoning(logicalModel: string, upstreamModel: string, provider: ProviderSourceConfig, discovered: DiscoveredModel, defaults: DiscoveryDefaults): boolean {
  if (discovered.reasoning !== undefined) return discovered.reasoning;
  if (provider.isReasoning !== undefined) return provider.isReasoning;
  if (defaults.reasoning !== undefined) return defaults.reasoning;
  return REASONING_NAME_RE.test(logicalModel) || REASONING_NAME_RE.test(upstreamModel);
}

export interface AggregatedLogicalModel {
  channels: ChannelConfig[];
  contextWindow: number;
  maxTokens: number;
  reasoning?: boolean;
}

export function aggregateDiscoveredModels(
  providers: readonly ProviderSourceConfig[],
  catalog: Record<string, readonly DiscoveredModel[]>,
  defaults: DiscoveryDefaults,
  staticModels?: Record<string, AggregatedLogicalModel>,
): Record<string, AggregatedLogicalModel> {
  const models: Record<string, AggregatedLogicalModel> = {};
  const seenChannels = new Map<string, Set<string>>();

  for (const provider of providers) {
    const discoveredList = catalog[provider.id] ?? [];
    for (const discovered of discoveredList) {
      if (!matchesFilters(discovered.upstreamModel, provider.include, provider.exclude)) continue;
      const logicalId = provider.aliases?.[discovered.upstreamModel] ?? discovered.upstreamModel;
      if (!logicalId.trim()) continue;

      let seen = seenChannels.get(logicalId);
      if (!seen) {
        seen = new Set<string>();
        seenChannels.set(logicalId, seen);
      }
      if (seen.has(provider.id)) continue;
      seen.add(provider.id);

      let contextWindow = discovered.contextWindow ?? provider.contextWindow ?? defaults.contextWindow;
      if (defaults.maxContextWindow !== undefined) {
        contextWindow = Math.min(contextWindow, defaults.maxContextWindow);
      }
      const rawMaxTokens = discovered.maxTokens ?? provider.maxTokens ?? defaults.maxTokens;
      const maxTokens = Math.min(rawMaxTokens, contextWindow);
      const isReasoning = inferReasoning(logicalId, discovered.upstreamModel, provider, discovered, defaults);

      const channel: ChannelConfig = {
        id: provider.id,
        protocol: provider.protocol,
        baseUrl: provider.baseUrl,
        apiKeyEnv: provider.apiKeyEnv,
        ...(provider.tier === undefined ? {} : { tier: provider.tier }),
        ...(provider.lowBalanceUsd === undefined ? {} : { lowBalanceUsd: provider.lowBalanceUsd }),
        upstreamModel: discovered.upstreamModel,
        isReasoning,
        ...(provider.api === undefined ? {} : { api: provider.api }),
        ...(provider.headers === undefined ? {} : { headers: { ...provider.headers } }),
        ...(provider.headerTimeoutMs === undefined ? {} : { headerTimeoutMs: provider.headerTimeoutMs }),
      };

      const existing = models[logicalId];
      if (!existing) {
        models[logicalId] = {
          channels: [channel],
          contextWindow,
          maxTokens,
          reasoning: isReasoning,
        };
      } else {
        existing.channels.push(channel);
        existing.contextWindow = Math.min(existing.contextWindow, contextWindow);
        existing.maxTokens = Math.min(existing.maxTokens, maxTokens);
        existing.reasoning = Boolean(existing.reasoning) || isReasoning;
      }
    }
  }

  // Merge static models: explicit static entries override discovered ones with the same ID.
  if (staticModels) {
    for (const [id, entry] of Object.entries(staticModels)) {
      models[id] = {
        channels: entry.channels.map(ch => ({ ...ch, ...(ch.headers ? { headers: { ...ch.headers } } : {}) })),
        contextWindow: entry.contextWindow,
        maxTokens: entry.maxTokens,
        ...(entry.reasoning === undefined ? {} : { reasoning: entry.reasoning }),
      };
    }
  }

  return models;
}
