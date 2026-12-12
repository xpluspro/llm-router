import { execFile } from "node:child_process";
import { homedir } from "node:os";
import { promisify } from "node:util";
import { readFileSync, writeFileSync, renameSync, existsSync } from "node:fs";
import { dirname, isAbsolute, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import type { ExtensionAPI, ExtensionContext } from "@oh-my-pi/pi-coding-agent";
import { formatStatus, recoverBalance, createRoutedStream } from "./router.js";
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
  const capFile = resolve(dirname(configPath), ".context-cap");
  const baseConfig = loadChannelsConfig(configPath);
  const launcher = resolve(homedir(), ".omp/cap-context.py");
  const managed = configPath === resolve(homedir(), ".omp/agent/extensions/smart-provider/channels.json")
    && existsSync(launcher) && Object.keys(baseConfig.models).length > 0;
  const initial = managed ? { config: baseConfig } : await resolveChannelsConfig(baseConfig, configPath);
  const channels: ChannelsConfig = {
    models: { ...initial.config.models },
    ...(baseConfig.providers ? { providers: baseConfig.providers } : {}),
    ...(baseConfig.discovery ? { discovery: baseConfig.discovery } : {}),
  };

  const state = getState();
  const preferences = resolve(dirname(configPath), ".router-preferences.json");
  const choices = { idleMs: [0, 60_000, 180_000, 300_000], resumeLimit: [0, 1, 3, 5] };
  if (existsSync(preferences)) {
    try {
      const saved = JSON.parse(readFileSync(preferences, "utf8"));
      if (choices.idleMs.includes(saved.idleMs)) state.idleMs = saved.idleMs;
      if (choices.resumeLimit.includes(saved.resumeLimit)) state.resumeLimit = saved.resumeLimit;
    } catch { /* A damaged preference file must not prevent registration. */ }
  }
  let current: ExtensionContext | undefined;
  const routedStream = createRoutedStream({
    waiting(attempt, delay) {
      current?.ui.setStatus("router-retry", delay === undefined ? undefined :
        `网络异常 · 第 ${attempt} 次重试 · ${delay / 1000}s 后重连 · Esc 取消`);
    },
  });

  let defaults = new Map<string, ChannelConfig[]>();
  let disabled = new Set<ChannelConfig>();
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
      stream: (model, context, options) => {
        const pool = channels.models[model.id];
        if (!pool || !disabled.size) return routedStream(model, context, options, channels);
        const enabled = pool.channels.filter(channel => !disabled.has(channel));
        return routedStream(model, context, options, { models: { [model.id]: { ...pool, channels: enabled } } });
      },
    });
  };

  registerRouterProvider();

  const refreshStatus = (ctx: ExtensionContext) => {
    current = ctx;
    const active = ctx.model?.provider === PROVIDER;
    const columns = process.stdout.columns || 120;
    ctx.ui.setStatus("router", active ? formatStatus(ctx.model!.id, channels, { compact: true, columns, color: !process.env.NO_COLOR }) : undefined);
  };
  // Only the root UI subscribes. Children share counters, not render callbacks.
  let unsubscribe: (() => void) | undefined;
  const attach = (ctx: ExtensionContext) => {
    if (ctx.agent.kind === "sub" || !ctx.hasUI) return;
    current = ctx;
    unsubscribe ??= state.subscribe(() => { if (current) refreshStatus(current); });
    state.attachRoot(ctx.sessionManager.getSessionId());
    refreshStatus(ctx);
  };
  pi.on("session_shutdown", () => { unsubscribe?.(); unsubscribe = undefined; current = undefined; });
  pi.on("session_start", (_event, ctx) => attach(ctx));
  pi.on("session_switch", (_event, ctx) => attach(ctx));
  pi.on("turn_end", (_event, ctx) => {
    if (!current) return;
    refreshStatus(ctx);
    state.refreshBalances();
  });
  pi.on("session_branch", (_event, ctx) => attach(ctx));
  pi.on("session_clear", (_event, ctx) => {
    if (ctx.agent.kind === "sub") return;
    current = ctx;
    state.clearSessionUsage();
  });

  let resumed = 0;
  let lastInterrupted: object | undefined;
  const resetResume = () => { resumed = 0; lastInterrupted = undefined; };
  pi.on("session_switch", resetResume);
  pi.on("session_clear", resetResume);
  pi.on("session_branch", resetResume);
  pi.on("agent_end", async (event, ctx) => {
    if (event.willContinue || event.awaitingAsyncWork) return;
    const last = event.messages.at(-1);
    if (last === lastInterrupted) return;
    if (ctx.model?.provider !== PROVIDER || last?.role !== "assistant" || ctx.hasPendingMessages()) {
      resetResume();
      return;
    }
    // Caller cancellation is normalized to aborted by routedStream. Never replay its request.
    const interrupted = last.stopReason === "length" || (last.stopReason === "error" &&
      !last.errorStatus && !last.errorMessage?.startsWith("无可用渠道") &&
      /ECONNRESET|EPIPE|ETIMEDOUT|UND_ERR_SOCKET|socket (?:connection|closed)|connection (?:reset|closed|aborted)|client gone|premature close|unexpected (?:end|eof)|ended without a terminal event|stream (?:closed|ended|interrupted|disconnected)|network error|AbortError/i.test(last.errorMessage ?? ""));
    if (!interrupted || !state.resumeLimit) {
      resetResume();
      return;
    }
    lastInterrupted = last;
    if (resumed >= state.resumeLimit) {
      ctx.ui.notify(`连续 ${state.resumeLimit} 次自动续跑仍中断，已停止，请检查网络或输出限制`, "warning");
      resetResume();
      return;
    }
    resumed++;
    try {
      await pi.sendUserMessage("continue — 上轮输出中断，请从未完成处继续。先核对已有结果，勿重复执行已完成的操作。", { deliverAs: "followUp" });
    } catch {
      ctx.ui.notify("自动续跑未能入队，请手动发送 continue", "warning");
    }
  });

  const reload = async () => {
    if (managed) await promisify(execFile)("python3", [launcher, "--refresh"], { timeout: 90000 });
    const base = loadChannelsConfig(configPath);
    const { config, discovery } = managed ? { config: base, discovery: undefined } : await resolveChannelsConfig(base, configPath, { forceRefresh: true });
    if (!Object.keys(config.models).length) return "没有可用模型，保留原配置";
    const nextDisabled = new Set<ChannelConfig>();
    const nextDefaults = new Map<string, ChannelConfig[]>();
    for (const [id, model] of Object.entries(config.models)) {
      const previous = channels.models[id]?.channels;
      if (!previous) continue;
      const rank = new Map(previous.map((c, i) => [c.id, i]));
      for (const channel of model.channels) {
        const index = rank.get(channel.id);
        if (index !== undefined && disabled.has(previous[index]!)) nextDisabled.add(channel);
      }
      if (defaults.has(id)) {
        nextDefaults.set(id, model.channels.slice());
        model.channels.sort((a, b) => (rank.get(a.id) ?? rank.size) - (rank.get(b.id) ?? rank.size));
      }
    }
    disabled = nextDisabled;
    defaults = nextDefaults;
    channels.models = config.models;
    channels.providers = base.providers;
    channels.discovery = base.discovery;
    registerRouterProvider();
    return discovery ? formatDiscoverySummary(config.models, discovery) : "已重新加载静态配置";
  };

  pi.registerCommand("router", {
    description: "路由面板 · 渠道、用量、优先级和余额恢复",
    handler: async (_args, ctx) => {
      const model = ctx.model?.provider === PROVIDER ? ctx.model.id : "";
      const pool = () => channels.models[model]?.channels ?? [];
      if (!ctx.hasUI) {
        ctx.ui.notify(formatStatus(model, channels), "info");
        return;
      }
      const reset = () => {
        for (const channel of pool()) disabled.delete(channel);
        const original = defaults.get(model);
        if (original) channels.models[model]!.channels = original;
        defaults.delete(model);
      };
      const override = process.env.OMP_CONTEXT_CAP;
      let capped = override !== undefined ? override !== "0" : !existsSync(capFile) || readFileSync(capFile, "utf8").trim() !== "0";
      const tabs = ["渠道", "设置", "会话用量"];
      let tab = model ? 0 : 1;
      const cursors = [0, 0];
      let page = 0;
      let pages = 1;
      let query = "";
      let notice = "";
      let confirm = "";
      const enabled = (c: ChannelConfig) => !disabled.has(c) && (state.allowExpensive || c.tier !== "expensive");
      const visible = () => pool().filter(c => c.id.toLowerCase().includes(query.toLowerCase()));
      const cycle = (key: keyof typeof choices, dir: number) => {
        const values = choices[key];
        const next = values[(values.indexOf(state[key]) + dir + values.length) % values.length]!;
        const tmp = `${preferences}.${process.pid}.tmp`;
        try {
          const saved = { idleMs: state.idleMs, resumeLimit: state.resumeLimit, [key]: next };
          writeFileSync(tmp, JSON.stringify(saved), { mode: 0o600 });
          renameSync(tmp, preferences);
          state[key] = next;
          if (key === "resumeLimit") resetResume();
        } catch { notice = "设置保存失败，保留原值"; }
      };
      const settings = [
        { name: "高价渠道", value: () => state.allowExpensive ? "允许" : "禁止", hint: "本进程 · 允许后可能增加费用", change() {
          state.allowExpensive = !state.allowExpensive;
        }, warn: () => !state.allowExpensive },
        { name: "上下文上限", value: () => capped ? "272K" : "跟随上游", hint: override !== undefined ? "OMP_CONTEXT_CAP 已锁定" : `下次启动生效 · 当前 ${ctx.model?.contextWindow ?? "—"} · 长上下文可能增加费用`, change() {
          if (override !== undefined) return;
          const tmp = `${capFile}.${process.pid}.tmp`;
          try {
            writeFileSync(tmp, capped ? "0" : "1", { mode: 0o600 });
            renameSync(tmp, capFile);
            capped = !capped;
          } catch { notice = "上下文设置保存失败"; }
        }, warn: () => override === undefined && capped },
        { name: "低速降级", value: () => state.slowThreshold ? `${state.slowThreshold} TPS` : "关闭", hint: "本进程 · 低速渠道移至队尾 120 秒", change(dir: number) {
          const values = [0, 10, 15, 25];
          state.setSlowThreshold(values[(values.indexOf(state.slowThreshold) + dir + values.length) % values.length]!);
        } },
        { name: "余额预警", value: () => state.lowUsd === undefined ? "渠道默认" : `$${state.lowUsd}`, hint: "本进程 · 仅提醒，不停用", change(dir: number) {
          const values = [undefined, 1, 2, 5, 10];
          state.lowUsd = values[(values.indexOf(state.lowUsd) + dir + values.length) % values.length];
        } },
        { name: "流式空闲超时", value: () => state.idleMs ? `${state.idleMs / 1000} 秒` : "关闭",
          hint: "自动保存 · 仅计出流停顿，不含工具执行时间", change: (dir: number) => cycle("idleMs", dir) },
        { name: "自动续跑", value: () => state.resumeLimit ? `${state.resumeLimit} 次` : "关闭",
          hint: "自动保存 · 中断后连续续跑上限，Esc 取消不续跑", change: (dir: number) => cycle("resumeLimit", dir) },
        { name: "恢复渠道", value: () => "执行", hint: "恢复当前模型的顺序和启用状态", change: reset },
        { name: "重新发现", value: () => "执行", hint: "保留已有渠道的顺序和启停状态", warn: () => true, change: reload },
      ];

      try {
        await ctx.ui.custom<void>((ui, theme, _keys, done) => {
          let closed = false;
          let busy = false;
          const refresh = () => { if (!closed) ui.requestRender(); };
          const balances = () => Promise.all(pool().map(c => state.balances.refresh(c))).then(refresh, refresh);
          void balances();
          const unsubscribePanel = state.subscribe(refresh);
          const key = (data: string) => {
            // Esc may arrive as a legacy byte, Kitty CSI-u or xterm modifyOtherKeys.
            if (data === "\x1b" || data === "\x03" || /^\x1b\[(?:27(?:;1(?::[12])?)?u|27;1;27~)$/.test(data)) {
              closed = true;
              done();
              return;
            }
            if (busy) return;
            notice = "";
            if (data !== "\r") confirm = "";
            if (data === "\t" || data === "\x1b[Z") { tab = (tab + (data === "\t" ? 1 : 2)) % tabs.length; return; }
            if (tab === 2) {
              if (data === "\x1b[A") page = Math.max(0, page - 1);
              if (data === "\x1b[B") page = Math.min(pages - 1, page + 1);
              return;
            }
            const cursor = cursors[tab]!;
            if (data === "\x1b[A" || data === "\x1b[B") {
              const count = tab === 0 ? visible().length : settings.length;
              cursors[tab] = Math.max(0, Math.min(count - 1, cursor + (data.endsWith("A") ? -1 : 1)));
              return;
            }
            if (tab === 1) {
              if (!["\r", "\x1b[C", "\x1b[D", " "].includes(data)) return;
              const setting = settings[cursor]!;
              if (setting.value() === "执行" && data !== "\r") return;
              if (setting.warn?.() && confirm !== setting.name) { confirm = setting.name; return; }
              confirm = "";
              if (setting.change === reload) {
                busy = true;
                notice = "正在刷新…";
                void reload().then(msg => { notice = msg; }, () => { notice = "刷新失败，请检查配置和网络"; }).finally(() => {
                  busy = false; cursors[0] = 0; refresh();
                });
              } else setting.change(data === "\x1b[D" ? -1 : 1);
              return;
            }
            if (tab !== 0) return;
            if (data === "R" || data === "*") {
              notice = "正在刷新全部余额…";
              busy = true;
              const all = Object.values(channels.models).flatMap(model => model.channels);
              for (const provider of channels.providers ?? []) all.push({ ...provider, upstreamModel: "" });
              void state.balances.refreshAll(all).then(({ success, failed, cooldown }) => {
                notice = cooldown ? "余额刷新冷却中 · 间隔 5 秒" : `余额更新完成 · 成功 ${success} · 失败 ${failed}`;
              }, () => { notice = "余额更新失败"; }).finally(() => {
                busy = false;
                if (current) refreshStatus(current);
                refresh();
              });
              return;
            }
            if (data === "\x7f" || data === "\x15" || /^[\w.-]$/.test(data)) {
              query = data === "\x15" ? "" : data === "\x7f" ? query.slice(0, -1) : query + data;
              cursors[0] = 0;
              return;
            }
            const channel = visible()[cursor];
            if (!channel) return;
            const rows = pool();
            if (data === "\r" || data === " ") {
              if (state.isBalanceBlocked(channel.apiKeyEnv)) notice = recoverBalance(channel);
              else if (disabled.has(channel)) disabled.delete(channel);
              else if (rows.some(other => other !== channel && enabled(other))) disabled.add(channel);
              else notice = "至少保留一个允许使用的渠道";
            } else if (data === "\x1b[C" || data === "\x1b[D") {
              const index = rows.indexOf(channel);
              const target = index + (data.endsWith("D") ? -1 : 1);
              if (!rows[target]) return;
              if (!defaults.has(model)) defaults.set(model, rows.slice());
              rows[index] = rows[target]!;
              rows[target] = channel;
              cursors[0] = visible().indexOf(channel);
            }
          };
          return {
            dispose() { closed = true; unsubscribePanel(); },
            handleInput(data: string) { key(data); refresh(); },
            render(width: number) {
              const rows = pool();
              const health = state.snapshot(model, rows);
              const next = ["ready", "slow"].map(s => rows.find((c,j) => enabled(c) && health[j]!.state === s)).find(Boolean);
              const accent = (text: string) => theme.fg("accent", text);
              const muted = (text: string) => theme.fg("muted", text);
              const dim = (text: string) => theme.fg("dim", text);
              const warning = (text: string) => theme.fg("warning", text);
              const compact = width < 72;
              const span = Math.max(1, Math.min(112, width - 4));
              const rule = dim("─".repeat(span));
              const title = tabs.map((name,j) => j === tab ? theme.bold(accent(name)) : muted(name)).join("    ");
              if (tab === 2) {
                const stats = [...state.sessionUsage()];
                const lines = [`  ${theme.bold("Router")}   ${title}   ${muted("只读")}`, `  ${rule}`];
                let requests = 0, commits = 0, tokens = 0, missing = 0, active = 0;
                for (const row of stats) {
                  requests += row.requests;
                  commits += row.commits;
                  tokens += row.tokens;
                  missing += row.missing;
                  active += row.inFlight;
                }
                if (!requests) {
                  lines.push("  本会话暂无路由请求", muted("  使用 Router 模型后，这里会显示主会话和子代理的用量。"));
                } else {
                  lines.push(`  ${theme.bold("全部模型")}  ${muted("主会话 + 子代理")}`,
                    `  请求 ${accent(String(requests))}   已出流 ${accent(String(commits))}   出流中 ${active}`,
                    `  已知 Tokens ${accent(tokens.toLocaleString("en-US"))}${missing ? warning(`   ${missing} 次未返回用量`) : ""}`,
                    `  ${rule}`, `  ${theme.bold("请求占比")}  ${muted("按渠道 / 模型 · 含重试")}`);
                  stats.sort((a, b) => b.requests - a.requests);
                  const perPage = Math.max(1, Math.floor((ui.size().rows - lines.length - 6) / 3));
                  pages = Math.ceil(stats.length / perPage);
                  page = Math.min(page, pages - 1);
                  const size = compact ? 8 : 16;
                  for (const row of stats.slice(page * perPage, (page + 1) * perPage)) {
                    const fraction = row.requests / requests;
                    const fill = Math.round(fraction * size);
                    const bar = accent("█".repeat(fill)) + dim("─".repeat(size - fill));
                    const speed = row.lastTps === undefined ? "—" : `${row.lastTps.toFixed(1)} tok/s`;
                    const ttft = row.commits ? `${(row.lastTtftMs / 1000).toFixed(2)}s` : "—";
                    lines.push(`  ${bar} ${Math.round(fraction * 100).toString().padStart(3)}%  ${theme.bold(row.channelId)} ${muted("/ " + row.modelId)}`,
                      `    请求 ${row.requests}   已出流 ${row.commits}   Tokens ${row.missing ? warning(row.tokens ? `${row.tokens}+?` : "未返回") : row.tokens}`,
                      muted(`    最近首字 ${ttft}   最近速度 ${speed}`));
                  }
                }
                const paging = requests && pages > 1 ? `   ↑↓ 翻页 ${page + 1}/${pages}` : "";
                return [...lines, `  ${rule}`, dim(`  Esc 退出   Tab 切换${paging}`)];
              }
              const header = [
                `  ${theme.bold("Router")}   ${title}${compact ? "" : dim("     Tab 切换")}`,
                `  ${rule}`,
                `  ${muted(model || "未使用路由")} · 下次 ${next ? accent(next.id) : warning("无可用渠道")}`,
              ];
              let hint = "";
              const cursor = cursors[tab]!;
              let lines: string[];
              if (tab === 0) {
                const stats = state.sessionUsage();
                const filtered = visible();
                const nameWidth = Math.min(compact ? 14 : 24, Math.max(12, ...rows.map(c => c.id.length)));
                const wide = width >= 94;
                header.push(`  ${accent("›")} ${query || dim("输入渠道名筛选")}   ${dim(`${filtered.length}/${rows.length}`)}`);
                header.push(muted(`     ${"渠道".padEnd(nameWidth + 3)}状态        余额        费用${wide ? "      请求     Tokens     TTFT      TPS" : ""}`));
                lines = filtered.map((channel,index) => {
                  const j = rows.indexOf(channel);
                  const h = health[j]!;
                  const b = state.balances.peek(channel);
                  const u = stats.find(row => row.modelId === model && row.channelId === channel.id);
                  const status = disabled.has(channel) ? "已停用" : !enabled(channel) ? "成本拦截" : h.state === "balance" ? "余额不足" : h.cooldown ? `冷却 ${Math.ceil(h.cooldown / 1000)}s` : u?.inFlight ? "出流中" : h.state === "slow" ? "低速降级" : "就绪";
                  const color = status === "就绪" ? (v: string) => theme.fg("success", v) : u?.inFlight ? accent : disabled.has(channel) ? dim : warning;
                  const amount = !b ? "—" : b.value.kind === "usd" ? `$${b.value.usd.toFixed(2)}` : "不限额";
                  const tier = channel.tier === "expensive" ? warning("高价") : muted("标准");
                  const ttft = u?.commits ? `${(u.lastTtftMs / 1000).toFixed(1)}s` : "—";
                  const tps = u?.lastTps?.toFixed(1) ?? "—";
                  const metrics = wide ? muted(`      ${String(u?.requests ?? 0).padEnd(9)}${`${u?.tokens ?? 0}${u?.missing ? "+?" : ""}`.padEnd(11)}${ttft.padEnd(10)}${tps}`) : "";
                  if (index === cursor) {
                    const detail = u ? `请求 ${u.requests} 次 · 出流 ${u.commits} 次 · ${u.tokens} tokens · TTFT ${ttft} · TPS ${tps}` : "本会话未使用";
                    hint = `${channel.id} · ${compact ? "" : `${channel.api ?? channel.protocol} · ${channel.upstreamModel} · `}${b?.stale ? "余额缓存已过期" : !b ? "余额未知" : detail}`;
                  }
                  const id = channel.id.length > nameWidth ? channel.id.slice(0, nameWidth - 1) + "…" : channel.id.padEnd(nameWidth);
                  const pad = (v: string, n: number) => v.padEnd(n - (v.match(/[一-龥]/g)?.length ?? 0));
                  return `${dim(String(j+1).padEnd(3))}${index === cursor ? theme.bold(id) : id}  ${color(pad(status,12))}${b?.stale ? warning(pad(amount,12)) : pad(amount,12)}${tier}${metrics}`;
                });
                if (!lines.length) hint = model ? "无匹配渠道 · Ctrl+U 清空" : "请先在 /model 选择 router 模型";
              } else {
                lines = settings.map((setting,j) => {
                  const value = setting.value();
                  const action = value === "执行";
                  const label = setting.name + " ".repeat(Math.max(2, 18 - setting.name.length * 2));
                  const control = action ? "打开 ›" : `${j === cursor ? "‹ " : "  "}${value}${j === cursor ? " ›" : ""}`;
                  return `${label}${action ? muted(control) : accent(control)}`;
                });
                hint = settings[cursor]!.hint;
              }
              const limit = Math.max(2, Math.min(12, ui.size().rows - header.length - 7));
              const start = Math.max(0, Math.min(cursor - Math.floor(limit / 2), lines.length - limit));
              const body = lines.slice(start,start + limit).map((line,j) => {
                if (j + start !== cursor) return `     ${line}`;
                const row = `${accent("▸")}  ${line}`;
                const plain = row.replace(/\x1b\[[0-9;]*m/g, "");
                const cells = plain.length + (plain.match(/[一-龥]/g)?.length ?? 0);
                return `  ${theme.bg("selectedBg", row + " ".repeat(Math.max(0, span - cells)))}`;
              });
              const keys = tab === 0 ? "Enter 启停/解锁   ←→ 调序   R 刷新余额" : "←→ 修改   Enter 应用";
              return [...header, ...body, `  ${rule}`, `  ${notice ? accent(notice) : muted(hint)}`,
                `  ${confirm ? warning(`确认${confirm}？ Enter 确认 · Esc 退出`) : dim(`Esc 退出   ${compact ? "Tab 切换   " : ""}${keys}`)}`];
            },
          };
        });
      } finally { refreshStatus(ctx); }
    },
  });
}
