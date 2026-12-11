import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import type { ExtensionAPI, ExtensionContext } from "@oh-my-pi/pi-coding-agent";
import { formatStatus, recoverBalance, routedStream } from "./router.js";
import type { ChannelConfig, ChannelProtocol } from "./adapters.js";
export type { ChannelConfig } from "./adapters.js";
import { getState } from "./state.js";

export type Protocol = ChannelProtocol;


export interface LogicalModelConfig {
  channels: ChannelConfig[];
  contextWindow: number;
  maxTokens: number;
  reasoning?: boolean;
}

export interface ChannelsConfig {
  models: Record<string, LogicalModelConfig>;
}

const PROVIDER = "router";
const ENV_CONFIG = "ROUTER_CHANNELS";
const DEFAULT_CONFIG = resolve(dirname(fileURLToPath(import.meta.url)), "../channels.json");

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
  };
}

/** Parse and validate channels.json before any provider is registered. */
export function parseChannelsConfig(value: unknown): ChannelsConfig {
  if (!isRecord(value) || !isRecord(value.models)) throw new Error("channels.json must contain a models object");
  const models: Record<string, LogicalModelConfig> = {};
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
  if (Object.keys(models).length === 0) throw new Error("channels.json must define at least one model");
  return { models };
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

export default function smartProviderExtension(pi: ExtensionAPI): void {
  const channels = loadChannelsConfig();
  const models = providerModels(channels);
  const firstChannel = Object.values(channels.models)[0]?.channels[0];
  if (!firstChannel) throw new Error("channels.json has no configured channels");

  // The provider's stream override owns transport and credentials; this URL only
  // gives the host a valid provider endpoint while it registers the static models.
  let sessionId = "";
  let current: ExtensionContext | undefined;
  const recent = new Map<string, string>();
  const routeKey = (session: string, model: string) => `${session}\u0000${model}`;
  pi.registerProvider(PROVIDER, {
    api: "openai-completions",
    apiKey: firstChannel.apiKeyEnv,
    baseUrl: firstChannel.baseUrl,
    models,
    stream: (model, context, options) => {
      const owner = sessionId;
      return routedStream(model, context, options, channels, options.sessionId ?? owner, channel => {
        recent.set(routeKey(owner, model.id), channel);
        if (current && sessionId === owner && current.model?.provider === PROVIDER && current.model.id === model.id) refreshStatus(current);
      });
    },
  });

  const state = getState();
  const refreshStatus = (ctx: ExtensionContext) => {
    current = ctx;
    sessionId = ctx.sessionManager.getSessionId();
    const activeModel = ctx.model?.provider === PROVIDER ? ctx.model.id : undefined;
    ctx.ui.setStatus("router", activeModel ? formatStatus(activeModel, channels, sessionId, true, recent.get(routeKey(sessionId, activeModel))) : undefined);
  };
  pi.on("session_start", (_event, ctx) => refreshStatus(ctx));
  pi.on("session_switch", (_event, ctx) => refreshStatus(ctx));
  pi.on("turn_end", (_event, ctx) => refreshStatus(ctx));
  pi.on("session_branch", (_event, ctx) => refreshStatus(ctx));
  pi.on("session_clear", (_event, ctx) => {
    sessionId = ctx.sessionManager.getSessionId();
    state.clearSession(sessionId);
    for (const key of recent.keys()) if (key.startsWith(`${sessionId}\u0000`)) recent.delete(key);
    refreshStatus(ctx);
  });

  const showStatus = async (_args: string, ctx: ExtensionContext): Promise<void> => {
    sessionId = ctx.sessionManager.getSessionId();
    const activeModel = ctx.model?.provider === PROVIDER ? ctx.model.id : undefined;
    const status = activeModel ? formatStatus(activeModel, channels, sessionId, false, recent.get(routeKey(sessionId, activeModel))) : "Router is inactive for the current model.";
    ctx.ui.notify(status, "info");
    refreshStatus(ctx);
  };
  pi.registerCommand("router", {
    description: "Show router channel status",
    handler: async (args, ctx) => {
      if (args.trim() === "" || args.trim() === "status") {
        await showStatus(args, ctx);
        return;
      }
      const [command, id, extra] = args.trim().split(/\s+/);
      if (command === "recover" && id && !extra && ctx.model?.provider === PROVIDER) {
        const channel = channels.models[ctx.model.id]?.channels.find(c => c.id === id);
        if (channel) {
          ctx.ui.notify(await recoverBalance(channel, ctx.model), "info");
          refreshStatus(ctx);
          return;
        }
      }
      ctx.ui.notify("用法：/router status 或 /router recover <当前模型的渠道名>", "warning");
    },
  });
  pi.registerCommand("router-status", {
    description: "Show router channel status",
    handler: async (args, ctx) => showStatus(args, ctx),
  });
}
