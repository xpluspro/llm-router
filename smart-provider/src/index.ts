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
  let current: ExtensionContext | undefined;
  const routedStream = createRoutedStream({
    waiting(elapsed) {
      const seconds = Math.floor((elapsed ?? 0) / 1000);
      const time = `${String(Math.floor(seconds / 60)).padStart(2, "0")}:${String(seconds % 60).padStart(2, "0")}`;
      current?.ui.setStatus("router-offline", elapsed === undefined ? undefined : `网络离线 · 等待恢复 ${time} · Esc 取消`);
    },
  });

  const defaults = new Map<string, ChannelConfig[]>();
  const disabled = new Set<ChannelConfig>();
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
    if (!interrupted) {
      resetResume();
      return;
    }
    lastInterrupted = last;
    if (resumed >= 3) {
      ctx.ui.notify("连续 3 次自动续跑仍中断，已停止，请检查网络或输出限制", "warning");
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
    channels.models = config.models;
    channels.providers = base.providers;
    channels.discovery = base.discovery;
    disabled.clear();
    defaults.clear();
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
      const pick = async (title: string, entries: { label: string; description?: string }[]) => {
        const selected = await ctx.ui.select(title, entries);
        return selected === undefined ? -1 : entries.findIndex(entry => entry.label === selected);
      };
      const reset = () => {
        for (const channel of pool()) disabled.delete(channel);
        const original = defaults.get(model);
        if (original) channels.models[model]!.channels = original;
        defaults.delete(model);
      };
      const updateBalances = () => Promise.all(pool().map(c => state.balances.refresh(c)));
      void updateBalances();
      try {
        while (true) {
          const rows = pool();
          const health = state.snapshot(model, rows);
          const usage = state.sessionUsage();
          const enabled = (c: ChannelConfig) => !disabled.has(c) && (state.allowExpensive || c.tier !== "expensive");
          const next = ["ready", "slow"].map(status => rows.find((c, j) => enabled(c) && health[j]!.state === status)).find(Boolean);
          const entries = rows.map((c, j) => {
            const h = health[j]!;
            const status = disabled.has(c) ? "已停用" : !enabled(c) ? "成本拦截" : h.state === "balance" ? "余额不足" :
              h.cooldown ? `冷却 ${Math.ceil(h.cooldown / 1000)}s` : h.state === "slow" ? "低速降级" : "就绪";
            const b = state.balances.peek(c);
            const amount = !b ? "余额未知" : b.value.kind === "usd" ? `$${b.value.usd.toFixed(2)}` : "不限额";
            const u = usage.find(row => row.modelId === model && row.channelId === c.id);
            return { label: `${j + 1}  ${c.id}  ${status}  ${c.tier === "expensive" ? "高价 · " : ""}${amount}${b?.stale ? " (过期)" : ""}`,
              description: u ? `${u.inFlight ? "出流中 · " : ""}${u.commits} 次 · ${u.tokens} tokens · TTFT ${(u.lastTtftMs / 1000).toFixed(1)}s · TPS ${u.lastTps?.toFixed(1) ?? "—"}` : "未使用" };
          });
          const override = process.env.OMP_CONTEXT_CAP;
          const capped = override !== undefined ? override !== "0" : !existsSync(capFile) || readFileSync(capFile, "utf8").trim() !== "0";
          const currentWindow = ctx.model?.contextWindow;
          const selection = await pick(`Router · ${model || "未使用路由"} · 下次 ${next?.id ?? "无可用渠道"}`, [
            ...entries,
            { label: "会话用量", description: "按渠道和模型查看明细" },
            { label: `高价渠道  ${state.allowExpensive ? "允许" : "禁止"}`, description: "本进程 · 禁止后不自动升级" },
            { label: `上下文上限  ${capped ? "272K" : "跟随上游"}`, description: `当前 ${currentWindow ?? "—"} · ${override === undefined ? "下次启动生效" : "环境变量覆盖"}` },
            { label: `低速降级  ${state.slowThreshold ? `≤ ${state.slowThreshold} TPS` : "关闭"}`, description: "本进程 · 低速移至队尾 120 秒" },
            { label: `余额预警  ${state.lowUsd === undefined ? "渠道默认" : `$${state.lowUsd}`}`, description: "仅提醒，不停用" },
            { label: "更新余额", description: "使用 60 秒缓存，不重置渠道" },
            { label: "恢复当前模型默认顺序与启用状态" },
            { label: "重新发现模型", description: "重置所有临时渠道调整" },
          ]);
          if (selection < 0) return;
          const channel = rows[selection];
          if (channel) {
            const actions = [disabled.has(channel) ? "启用" : "停用", "优先级上移", "优先级下移"];
            if (state.isBalanceBlocked(channel.apiKeyEnv)) actions.unshift("充值后解除共享余额暂停");
            const action = await ctx.ui.select(`渠道 · ${channel.id} · 当前模型`, actions);
            if (!action) return;
            if (action === "启用") disabled.delete(channel);
            else if (action === "停用") {
              if (rows.some(other => other !== channel && enabled(other))) disabled.add(channel);
              else ctx.ui.notify("至少保留一个允许使用的渠道", "warning");
            } else if (action === "充值后解除共享余额暂停") ctx.ui.notify(recoverBalance(channel), "info");
            else {
              const target = selection + (action === "优先级上移" ? -1 : 1);
              if (rows[target]) {
                if (!defaults.has(model)) defaults.set(model, rows.slice());
                rows[selection] = rows[target]!;
                rows[target] = channel;
              }
            }
            continue;
          }
          switch (selection - rows.length) {
            case 0: {
              const lines = formatStatus(model, channels).split("\n");
              if (!await ctx.ui.select("会话用量 · Esc 退出", lines)) return;
              break;
            }
            case 1:
              if (!state.allowExpensive && !await ctx.ui.confirm("允许高价渠道？", "低价渠道不可用或降级时可能增加费用。")) return;
              state.allowExpensive = !state.allowExpensive;
              break;
            case 2: {
              if (override !== undefined) {
                ctx.ui.notify("请先 unset OMP_CONTEXT_CAP 并重新启动，当前由环境变量控制", "warning");
                break;
              }
              if (capped && !await ctx.ui.confirm("解除 272K 上限？", "长上下文可能大幅增加费用。未声明窗口仍为 272K。")) return;
              const tmp = `${capFile}.${process.pid}.tmp`;
              try {
                writeFileSync(tmp, capped ? "0" : "1", { mode: 0o600 });
                renameSync(tmp, capFile);
                ctx.ui.notify("已保存，重新启动 OMP 后生效", "info");
              } catch { ctx.ui.notify("无法保存上下文设置，请检查目录权限", "error"); }
              break;
            }
            case 3: {
              const value = await ctx.ui.select("低速降级 · 新样本生效", ["关闭", "10 TPS", "15 TPS", "25 TPS"]);
              if (!value) return;
              state.setSlowThreshold(parseInt(value) || 0);
              break;
            }
            case 4: {
              const value = await ctx.ui.select("余额预警 · 美元", ["渠道默认", "1", "2", "5", "10"]);
              if (!value) return;
              state.lowUsd = value === "渠道默认" ? undefined : Number(value);
              refreshStatus(ctx);
              break;
            }
            case 5: await updateBalances(); break;
            case 6: reset(); break;
            case 7:
              if (!await ctx.ui.confirm("重新发现模型？", "全部模型的临时顺序与停用项将重置。")) return;
              try { ctx.ui.notify(await reload(), "info"); }
              catch { ctx.ui.notify("刷新失败，请检查配置和网络", "error"); }
          }
        }
      } finally { refreshStatus(ctx); }
    },
  });
}
