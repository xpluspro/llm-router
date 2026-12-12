import { readFileSync } from "node:fs";
import { dirname, isAbsolute, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import type { ExtensionAPI, ExtensionContext } from "@oh-my-pi/pi-coding-agent";
import { formatStatus, recoverBalance, routedStream } from "./router.js";
import { getState } from "./state.js";
import type { ChannelConfig, ChannelProtocol } from "./adapters.js";
export type { ChannelConfig } from "./adapters.js";
import {
  aggregateDiscoveredModels,
  DEFAULT_DISCOVERY,
  discoverProviderCatalogs,
  type DiscoveryDefaults,
  type DiscoveryOptions,
  type DiscoveryResult,
  type ProviderSourceConfig,
} from "./discovery.js";
export type { DiscoveryDefaults, DiscoveryOptions, DiscoveryResult, ProviderSourceConfig } from "./discovery.js";

export type Protocol = ChannelProtocol;

export interface LogicalModelConfig {
  channels: ChannelConfig[];
  contextWindow: number;
  maxTokens: number;
  reasoning?: boolean;
}

export interface ChannelsConfig {
  models: Record<string, LogicalModelConfig>;
  providers?: ProviderSourceConfig[];
  discovery?: DiscoveryDefaults;
}

const PROVIDER = "router";
const ENV_CONFIG = "ROUTER_CHANNELS";
const DEFAULT_CONFIG = resolve(dirname(fileURLToPath(import.meta.url)), "../channels.json");
const DEFAULT_CACHE_FILE = ".router-discovery-cache.json";

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

const SUPPORTED_APIS: Record<Protocol, readonly string[]> = {
  openai: ["openai-completions", "openai-responses"],
  anthropic: ["anthropic-messages"],
  google: ["google-generative-ai"],
};

function positiveInteger(value: unknown): value is number {
  return Number.isSafeInteger(value) && (value as number) > 0;
}

function spendingOptions({ tier, lowBalanceUsd }: Record<string, unknown>, label: string): Pick<ChannelConfig, "tier" | "lowBalanceUsd"> {
  if (tier !== undefined && tier !== "standard" && tier !== "expensive") {
    throw new Error(`${label}.tier must be standard or expensive`);
  }
  if (lowBalanceUsd !== undefined && (typeof lowBalanceUsd !== "number" || !Number.isFinite(lowBalanceUsd) || lowBalanceUsd <= 0)) {
    throw new Error(`${label}.lowBalanceUsd must be a positive number`);
  }
  return {
    ...(tier === undefined ? {} : { tier }),
    ...(lowBalanceUsd === undefined ? {} : { lowBalanceUsd }),
  };
}

function validateChannel(value: unknown, model: string, index: number): ChannelConfig {
  const label = `models.${model}.channels[${index}]`;
  if (!isRecord(value)) throw new Error(`${label} must be an object`);
  const { id, protocol, baseUrl, apiKeyEnv, upstreamModel, isReasoning, api, headers, headerTimeoutMs } = value;
  if (typeof id !== "string" || id.trim() === "") throw new Error(`${label}.id must be a non-empty string`);
  if (protocol !== "openai" && protocol !== "anthropic" && protocol !== "google") {
    throw new Error(`${label}.protocol must be openai, anthropic, or google`);
  }
  if (typeof baseUrl !== "string" || baseUrl.trim() === "") throw new Error(`${label}.baseUrl must be a non-empty URL`);
  let parsedUrl: URL;
  try {
    parsedUrl = new URL(baseUrl);
  } catch {
    throw new Error(`${label}.baseUrl must be an absolute HTTP(S) URL`);
  }
  if (parsedUrl.protocol !== "http:" && parsedUrl.protocol !== "https:") {
    throw new Error(`${label}.baseUrl must be an absolute HTTP(S) URL`);
  }
  if (typeof apiKeyEnv !== "string" || !/^[A-Za-z_][A-Za-z0-9_]*$/.test(apiKeyEnv)) {
    throw new Error(`${label}.apiKeyEnv must be an environment variable name`);
  }
  if (typeof upstreamModel !== "string" || upstreamModel.trim() === "") {
    throw new Error(`${label}.upstreamModel must be a non-empty string`);
  }
  if (isReasoning !== undefined && typeof isReasoning !== "boolean") {
    throw new Error(`${label}.isReasoning must be a boolean`);
  }
  if (api !== undefined && (typeof api !== "string" || !SUPPORTED_APIS[protocol].includes(api))) {
    throw new Error(`${label}.api is unsupported for protocol ${protocol}`);
  }
  if (headers !== undefined && (!isRecord(headers) || Object.values(headers).some(header => typeof header !== "string"))) {
    throw new Error(`${label}.headers must be an object of string values`);
  }
  if (headerTimeoutMs !== undefined && !positiveInteger(headerTimeoutMs)) {
    throw new Error(`${label}.headerTimeoutMs must be a positive integer`);
  }
  return {
    id,
    protocol,
    baseUrl: parsedUrl.toString().replace(/\/$/, ""),
    apiKeyEnv,
    upstreamModel,
    ...(isReasoning === undefined ? {} : { isReasoning }),
    ...(api === undefined ? {} : { api }),
    ...(headers === undefined ? {} : { headers: { ...headers } as Record<string, string> }),
    ...(headerTimeoutMs === undefined ? {} : { headerTimeoutMs }),
    ...spendingOptions(value, label),
  };
}

function validatePatternList(value: unknown, label: string): string[] {
  if (!Array.isArray(value) || value.some(item => typeof item !== "string" || item.trim() === "")) {
    throw new Error(`${label} must be an array of non-empty regex strings`);
  }
  for (const pattern of value) {
    try {
      new RegExp(pattern, "i");
    } catch {
      throw new Error(`${label} contains invalid regex: ${pattern}`);
    }
  }
  return [...value];
}

function validateProviderSource(value: unknown, index: number): ProviderSourceConfig {
  const label = `providers[${index}]`;
  if (!isRecord(value)) throw new Error(`${label} must be an object`);
  const {
    id, protocol, baseUrl, apiKeyEnv, api, headers, headerTimeoutMs,
    include, exclude, aliases, isReasoning, contextWindow, maxTokens,
  } = value;
  if (typeof id !== "string" || id.trim() === "") throw new Error(`${label}.id must be a non-empty string`);
  if (protocol !== "openai" && protocol !== "anthropic" && protocol !== "google") {
    throw new Error(`${label}.protocol must be openai, anthropic, or google`);
  }
  if (typeof baseUrl !== "string" || baseUrl.trim() === "") throw new Error(`${label}.baseUrl must be a non-empty URL`);
  let parsedUrl: URL;
  try {
    parsedUrl = new URL(baseUrl);
  } catch {
    throw new Error(`${label}.baseUrl must be an absolute HTTP(S) URL`);
  }
  if (parsedUrl.protocol !== "http:" && parsedUrl.protocol !== "https:") {
    throw new Error(`${label}.baseUrl must be an absolute HTTP(S) URL`);
  }
  if (typeof apiKeyEnv !== "string" || !/^[A-Za-z_][A-Za-z0-9_]*$/.test(apiKeyEnv)) {
    throw new Error(`${label}.apiKeyEnv must be an environment variable name`);
  }
  if (api !== undefined && (typeof api !== "string" || !SUPPORTED_APIS[protocol].includes(api))) {
    throw new Error(`${label}.api is unsupported for protocol ${protocol}`);
  }
  if (headers !== undefined && (!isRecord(headers) || Object.values(headers).some(header => typeof header !== "string"))) {
    throw new Error(`${label}.headers must be an object of string values`);
  }
  if (headerTimeoutMs !== undefined && !positiveInteger(headerTimeoutMs)) {
    throw new Error(`${label}.headerTimeoutMs must be a positive integer`);
  }
  if (isReasoning !== undefined && typeof isReasoning !== "boolean") {
    throw new Error(`${label}.isReasoning must be a boolean`);
  }
  if (contextWindow !== undefined && !positiveInteger(contextWindow)) {
    throw new Error(`${label}.contextWindow must be a positive integer`);
  }
  if (maxTokens !== undefined && !positiveInteger(maxTokens)) {
    throw new Error(`${label}.maxTokens must be a positive integer`);
  }
  const validatedInclude = include === undefined ? undefined : validatePatternList(include, `${label}.include`);
  const validatedExclude = exclude === undefined ? undefined : validatePatternList(exclude, `${label}.exclude`);
  let validatedAliases: Record<string, string> | undefined;
  if (aliases !== undefined) {
    if (!isRecord(aliases) || Object.entries(aliases).some(([k, v]) => k.trim() === "" || typeof v !== "string" || v.trim() === "")) {
      throw new Error(`${label}.aliases must be an object mapping non-empty strings to non-empty strings`);
    }
    validatedAliases = { ...(aliases as Record<string, string>) };
  }
  return {
    id,
    protocol,
    baseUrl: parsedUrl.toString().replace(/[/]$/, ""),
    apiKeyEnv,
    ...(api === undefined ? {} : { api }),
    ...(headers === undefined ? {} : { headers: { ...headers } as Record<string, string> }),
    ...(headerTimeoutMs === undefined ? {} : { headerTimeoutMs }),
    ...spendingOptions(value, label),
    ...(validatedInclude === undefined ? {} : { include: validatedInclude }),
    ...(validatedExclude === undefined ? {} : { exclude: validatedExclude }),
    ...(validatedAliases === undefined ? {} : { aliases: validatedAliases }),
    ...(isReasoning === undefined ? {} : { isReasoning }),
    ...(contextWindow === undefined ? {} : { contextWindow }),
    ...(maxTokens === undefined ? {} : { maxTokens }),
  };
}

function validateDiscoveryDefaults(value: unknown): DiscoveryDefaults {
  if (value === undefined) return { ...DEFAULT_DISCOVERY };
  if (!isRecord(value)) throw new Error("discovery must be an object");
  const { contextWindow, maxTokens, maxContextWindow, reasoning, timeoutMs, cacheTtlMs, cacheFile } = value;
  if (contextWindow !== undefined && !positiveInteger(contextWindow)) {
    throw new Error("discovery.contextWindow must be a positive integer");
  }
  if (maxTokens !== undefined && !positiveInteger(maxTokens)) {
    throw new Error("discovery.maxTokens must be a positive integer");
  }
  if (maxContextWindow !== undefined && !positiveInteger(maxContextWindow)) {
    throw new Error("discovery.maxContextWindow must be a positive integer");
  }
  if (reasoning !== undefined && typeof reasoning !== "boolean") {
    throw new Error("discovery.reasoning must be a boolean");
  }
  if (timeoutMs !== undefined && !positiveInteger(timeoutMs)) {
    throw new Error("discovery.timeoutMs must be a positive integer");
  }
  if (cacheTtlMs !== undefined && (!Number.isSafeInteger(cacheTtlMs) || (cacheTtlMs as number) < 0)) {
    throw new Error("discovery.cacheTtlMs must be a non-negative integer");
  }
  if (cacheFile !== undefined && (typeof cacheFile !== "string" || cacheFile.trim() === "")) {
    throw new Error("discovery.cacheFile must be a non-empty string");
  }
  return {
    contextWindow: contextWindow ?? DEFAULT_DISCOVERY.contextWindow,
    maxTokens: maxTokens ?? DEFAULT_DISCOVERY.maxTokens,
    ...(maxContextWindow === undefined ? {} : { maxContextWindow }),
    ...(reasoning === undefined ? {} : { reasoning }),
    timeoutMs: timeoutMs ?? DEFAULT_DISCOVERY.timeoutMs,
    cacheTtlMs: (cacheTtlMs as number | undefined) ?? DEFAULT_DISCOVERY.cacheTtlMs,
    ...(cacheFile === undefined ? {} : { cacheFile: cacheFile.trim() }),
  };
}

/** Parse and validate channels.json before any provider is registered. */
export function parseChannelsConfig(value: unknown): ChannelsConfig {
  if (!isRecord(value)) throw new Error("channels.json must be an object");
  const hasModels = value.models !== undefined;
  const hasProviders = value.providers !== undefined;
  if (!hasModels && !hasProviders) {
    throw new Error("channels.json must contain a models object or a providers array");
  }

  const models: Record<string, LogicalModelConfig> = {};
  if (hasModels) {
    if (!isRecord(value.models)) throw new Error("channels.json models must be an object");
    for (const [model, raw] of Object.entries(value.models)) {
      if (model.trim() === "") throw new Error("model names must be non-empty strings");
      if (!isRecord(raw)) throw new Error(`models.${model} must be an object`);
      if (!Array.isArray(raw.channels) || raw.channels.length === 0) {
        throw new Error(`models.${model}.channels must be a non-empty ordered array`);
      }
      const channels = raw.channels.map((channel, index) => validateChannel(channel, model, index));
      const seen = new Set<string>();
      for (const channel of channels) {
        if (seen.has(channel.id)) throw new Error(`models.${model} has duplicate channel id ${channel.id}`);
        seen.add(channel.id);
      }
      if (!positiveInteger(raw.contextWindow)) throw new Error(`models.${model}.contextWindow must be a positive integer`);
      if (!positiveInteger(raw.maxTokens)) throw new Error(`models.${model}.maxTokens must be a positive integer`);
      if (raw.reasoning !== undefined && typeof raw.reasoning !== "boolean") {
        throw new Error(`models.${model}.reasoning must be a boolean`);
      }
      models[model] = {
        channels,
        contextWindow: raw.contextWindow,
        maxTokens: raw.maxTokens,
        ...(raw.reasoning === undefined ? {} : { reasoning: raw.reasoning }),
      };
    }
  }

  let providers: ProviderSourceConfig[] | undefined;
  if (hasProviders) {
    if (!Array.isArray(value.providers) || value.providers.length === 0) {
      throw new Error("channels.json providers must be a non-empty ordered array");
    }
    providers = value.providers.map((provider, index) => validateProviderSource(provider, index));
    const seenProviders = new Set<string>();
    for (const provider of providers) {
      if (seenProviders.has(provider.id)) throw new Error(`channels.json has duplicate provider id ${provider.id}`);
      seenProviders.add(provider.id);
    }
  }

  const discovery = value.discovery !== undefined || providers ? validateDiscoveryDefaults(value.discovery) : undefined;

  if (Object.keys(models).length === 0 && (!providers || providers.length === 0)) {
    throw new Error("channels.json must define at least one model or provider");
  }
  return {
    models,
    ...(providers ? { providers } : {}),
    ...(discovery ? { discovery } : {}),
  };
}

export function loadChannelsConfig(path = process.env[ENV_CONFIG] || DEFAULT_CONFIG): ChannelsConfig {
  let source: string;
  try {
    source = readFileSync(resolve(path), "utf8");
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    throw new Error(`Unable to read channels config ${path}: ${message}`);
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(source);
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    throw new Error(`Invalid JSON in channels config ${path}: ${message}`);
  }
  return parseChannelsConfig(parsed);
}

function resolveCachePath(configPath: string, discovery: DiscoveryDefaults): string {
  const file = discovery.cacheFile ?? DEFAULT_CACHE_FILE;
  return isAbsolute(file) ? file : resolve(dirname(resolve(configPath)), file);
}

/** Resolve providers via live /models discovery (with cache fallback) and merge static models. */
export async function resolveChannelsConfig(
  base: ChannelsConfig,
  configPath = process.env[ENV_CONFIG] || DEFAULT_CONFIG,
  options: DiscoveryOptions = {},
): Promise<{ config: ChannelsConfig; discovery?: DiscoveryResult }> {
  if (!base.providers || base.providers.length === 0) {
    return { config: base };
  }
  const defaults = base.discovery ?? DEFAULT_DISCOVERY;
  const cachePath = options.cachePath ?? resolveCachePath(configPath, defaults);
  const discovery = await discoverProviderCatalogs(base.providers, defaults, { ...options, cachePath });
  const models = aggregateDiscoveredModels(base.providers, discovery.catalog, defaults, base.models);
  return {
    config: {
      models,
      providers: base.providers,
      discovery: defaults,
    },
    discovery,
  };
}

function providerModels(channels: ChannelsConfig) {
  return Object.entries(channels.models).map(([id, config]) => ({
    id,
    name: id,
    api: "openai-completions" as const,
    reasoning: config.reasoning ?? config.channels.some(channel => channel.isReasoning === true),
    input: ["text", "image"] as ["text", "image"],
    cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
    contextWindow: config.contextWindow,
    maxTokens: config.maxTokens,
  }));
}

function formatDiscoverySummary(models: Record<string, LogicalModelConfig>, result: DiscoveryResult): string {
  const count = Object.keys(models).length;
  const parts = [`已聚合 ${count} 个模型`];
  if (result.liveProviders.length) parts.push(`实时: ${result.liveProviders.join(", ")}`);
  if (result.cachedProviders.length) parts.push(`缓存: ${result.cachedProviders.join(", ")}`);
  if (result.failedProviders.length) {
    parts.push(`失败: ${result.failedProviders.map(f => `${f.id}(${f.reason})`).join(", ")}`);
  }
  return parts.join(" | ");
}

export default async function smartProviderExtension(pi: ExtensionAPI): Promise<void> {
  const configPath = process.env[ENV_CONFIG] || DEFAULT_CONFIG;
  const baseConfig = loadChannelsConfig(configPath);
  const initial = await resolveChannelsConfig(baseConfig, configPath);
  const channels: ChannelsConfig = {
    models: { ...initial.config.models },
    ...(baseConfig.providers ? { providers: baseConfig.providers } : {}),
    ...(baseConfig.discovery ? { discovery: baseConfig.discovery } : {}),
  };

  const state = getState();
  let current: ExtensionContext | undefined;

  const registerRouterProvider = () => {
    const models = providerModels(channels);
    const firstChannel = Object.values(channels.models)[0]?.channels[0]
      ?? (baseConfig.providers?.[0] ? { apiKeyEnv: baseConfig.providers[0].apiKeyEnv, baseUrl: baseConfig.providers[0].baseUrl } : undefined);
    if (!firstChannel) throw new Error("channels.json has no configured channels");
    if (models.length === 0) return;

    // The provider's stream override owns transport and credentials; this URL only
    // gives the host a valid provider endpoint while it registers the models.
    pi.registerProvider(PROVIDER, {
      api: "openai-completions",
      apiKey: firstChannel.apiKeyEnv,
      baseUrl: firstChannel.baseUrl,
      models,
      stream: (model, context, options) => routedStream(model, context, options, channels),
    });
  };

  registerRouterProvider();

  const refreshStatus = (ctx: ExtensionContext) => {
    current = ctx;
    const active = ctx.model?.provider === PROVIDER;
    const columns = process.stdout.columns || 120;
    ctx.ui.setStatus("router", active ? formatStatus(ctx.model!.id, channels, { compact: true, columns, color: !process.env.NO_COLOR }) : undefined);
  };
  const unsubscribe = state.subscribe(() => {
    if (current) refreshStatus(current);
  });
  pi.on("session_shutdown", () => unsubscribe());
  pi.on("session_start", (_event, ctx) => refreshStatus(ctx));
  pi.on("session_switch", (_event, ctx) => refreshStatus(ctx));
  pi.on("turn_end", (_event, ctx) => {
    refreshStatus(ctx);
    state.refreshBalances();
  });
  pi.on("session_branch", (_event, ctx) => refreshStatus(ctx));
  pi.on("session_clear", (_event, ctx) => {
    current = ctx;
    state.clearSessionUsage();
  });

  const showStatus = async (_args: string, ctx: ExtensionContext): Promise<void> => {
    const status = ctx.model?.provider === PROVIDER
      ? formatStatus(ctx.model.id, channels) : "Router is inactive for the current model.";
    ctx.ui.notify(status, "info");
    refreshStatus(ctx);
  };
  pi.registerCommand("router", {
    description: "Show router channel status, recover balance, or refresh discovered models",
    handler: async (args, ctx) => {
      const trimmed = args.trim();
      if (trimmed === "" || trimmed === "status") {
        await showStatus(args, ctx);
        return;
      }
      if (trimmed === "refresh") {
        const reloaded = loadChannelsConfig(configPath);
        if (!reloaded.providers || reloaded.providers.length === 0) {
          channels.models = { ...reloaded.models };
          registerRouterProvider();
          ctx.ui.notify(`已重新加载静态配置（${Object.keys(channels.models).length} 个模型）`, "info");
          refreshStatus(ctx);
          return;
        }
        const refreshed = await resolveChannelsConfig(reloaded, configPath, { forceRefresh: true });
        if (Object.keys(refreshed.config.models).length === 0) {
          ctx.ui.notify(`刷新失败，保留当前 ${Object.keys(channels.models).length} 个模型。${refreshed.discovery ? formatDiscoverySummary({}, refreshed.discovery) : ""}`, "warning");
          return;
        }
        channels.models = { ...refreshed.config.models };
        channels.providers = reloaded.providers;
        channels.discovery = reloaded.discovery;
        registerRouterProvider();
        ctx.ui.notify(refreshed.discovery ? formatDiscoverySummary(channels.models, refreshed.discovery) : `已刷新 ${Object.keys(channels.models).length} 个模型`, "info");
        refreshStatus(ctx);
        return;
      }
      const [command, id, extra] = trimmed.split(/\s+/);
      if (command === "recover" && id && !extra && ctx.model?.provider === PROVIDER) {
        const channel = channels.models[ctx.model.id]?.channels.find(c => c.id === id);
        if (channel) {
          ctx.ui.notify(recoverBalance(channel), "info");
          refreshStatus(ctx);
          return;
        }
      }
      ctx.ui.notify("用法：/router status | /router refresh | /router recover <当前模型的渠道名>", "warning");
    },
  });
  pi.registerCommand("router-status", {
    description: "Show router channel status",
    handler: async (args, ctx) => showStatus(args, ctx),
  });
}
