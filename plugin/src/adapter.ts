import { spawn } from "node:child_process";
import { RouterClient, RouterOfflineError, type RouterClientOptions, type RouterEvent, type StatusMap, eventBelongsToSession, env, sessionIdFromContext } from "./core";

export interface RouterModel {
  id: string;
  name: string;
  api: "openai-completions";
  reasoning: boolean;
  input: ["text"];
  cost: { input: number; output: number; cacheRead: number; cacheWrite: number };
  contextWindow: number;
  maxTokens: number;
  routerModel: string;
}

export interface ProviderHeadersEvent { headers?: Record<string, string | null>; }
export interface ProviderPayloadEvent { payload?: Record<string, unknown>; }
export type HostEventHandler = (payload: unknown, context: HostContext) => unknown;
export interface HostUi {
  notify?: (message: string, level?: "info" | "warning" | "error") => void;
  setStatus?: (key: string, value: string | undefined) => void;
}

export interface HostContext {
  ui?: HostUi;
  model?: { id?: string; provider?: string };
  sessionManager?: { getSessionId?: () => string };
  sessionId?: string;
  cwd?: string;
  setTimeout?: (callback: () => void, delay: number) => unknown;
}

export interface HostCommandContext extends HostContext { waitForIdle?: () => Promise<void>; }

export interface HostApi {
  on: (event: string, handler: HostEventHandler) => void;
  registerProvider?: (name: string, config: Record<string, unknown>) => void;
  registerCommand?: (name: string, config: { description: string; handler: (args: string, context: HostCommandContext) => unknown }) => void;
}

export interface RouterPluginOptions extends RouterClientOptions {
  providerName?: string;
  autostart?: boolean;
  offline?: boolean;
  binary?: string;
  configFile?: string;
  routerBinaryPath?: string;
  configPath?: string;
  eventHighlightMs?: number;
}

interface ProviderModelResponse {
  data?: Array<{ id?: string; name?: string; context_window?: number; max_tokens?: number; reasoning?: boolean }>;
}

interface Highlight { text: string; level: "info" | "warning" | "error"; }

const STATUS_KEY = "llm-router";

export function modelFromDiscovery(row: { id?: string; name?: string; context_window?: number; max_tokens?: number; reasoning?: boolean }): RouterModel | undefined {
  if (!row.id) return undefined;
  return {
    id: `router/${row.id}`,
    name: row.name ?? row.id,
    api: "openai-completions",
    reasoning: row.reasoning ?? false,
    input: ["text"],
    cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
    contextWindow: row.context_window ?? 128000,
    maxTokens: row.max_tokens ?? 16384,
    routerModel: row.id,
  };
}

export async function discoverModels(client: RouterClient, signal?: AbortSignal): Promise<RouterModel[]> {
  try {
    const payload = await client.request<ProviderModelResponse>("/v1/models", { signal });
    return (payload.data ?? []).map(modelFromDiscovery).filter((model): model is RouterModel => model !== undefined);
  } catch {
    return [];
  }
}

function delay(milliseconds: number): Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  setTimeout(resolve, milliseconds);
  return promise;
}


export function logicalRouterModel(value: string | undefined): string | undefined {
  if (!value) return undefined;
  return value.startsWith("router/") ? value.slice("router/".length) : value;
}

function parseModelChannel(context: HostContext, args: string): { model?: string; channel?: string } {
  const parts = args.trim().split(/\s+/).filter(Boolean);
  return { model: logicalRouterModel(parts[0] || context.model?.id), channel: parts[1] };
}

function statusText(status: StatusMap): string {
  const rows = Object.values(status).flat();
  if (!rows.length) return "Router: Offline or no models";
  return rows.map(row => {
    const fingerprint = row.fingerprint_status ?? "Unknown";
    const tokenizer = row.tokenizer_delta === undefined ? "" : ` tokenizer=${row.tokenizer_delta}`;
    const divergence = row.js_divergence === undefined ? "" : ` js=${row.js_divergence.toFixed(3)}`;
    const strategy = row.model_strategy ?? row.strategy;
    const cost = row.effective_cost_cny === null || row.effective_cost_cny === undefined ? "" : ` price_cny_per_million=${row.effective_cost_cny.toFixed(4)}`;
    return `${row.model}/${row.channel} ${row.state}${strategy ? ` strategy=${strategy}` : ""}${cost} ttft=${row.ttft.toFixed(2)}s tps=${row.tps.toFixed(1)} fingerprint=${fingerprint}${tokenizer}${divergence}`;
  }).join(" | ");
}

function highlightForEvent(event: RouterEvent): Highlight | undefined {
  const strategy = event.strategy ?? event.model_strategy;
  const cost = event.effective_cost_cny === null || event.effective_cost_cny === undefined ? "" : ` price_cny_per_million=${event.effective_cost_cny.toFixed(4)}`;
  if (event.type === "retry") return { text: `Router: ${event.from ?? "previous"} -> ${event.channel ?? "next"}${event.reason ? ` (${event.reason})` : ""}`, level: "warning" };
  if (event.type === "route" || event.type === "update") {
    const fingerprint = event.fingerprint_status ? ` - ${event.fingerprint_status}` : "";
    const timing = event.ttft === undefined && event.tps === undefined ? "" : ` - ${event.ttft?.toFixed(1) ?? "?"}s - ${event.tps?.toFixed(1) ?? "?"}t/s`;
    return { text: `Router: ${event.channel ?? "provider"}${strategy ? ` strategy=${strategy}` : ""}${cost}${timing} [${event.type === "update" ? "updated" : "ok"}]${fingerprint}`, level: "info" };
  }
  if (event.type === "fingerprint") return { text: `Router: ${event.channel ?? "provider"} - ${event.fingerprint_status ?? event.reason ?? "fingerprint warning"}`, level: "warning" };
  if (event.type === "circuit") return { text: `Router: ${event.channel ?? "provider"} - circuit ${event.reason ?? "changed"}`, level: "warning" };
  return undefined;
}

export function registerRouterExtension(host: HostApi, options: RouterPluginOptions = {}): RouterPluginRuntime {
  const client = new RouterClient(options);
  const providerName = options.providerName ?? "llm-router";
  const offline = options.offline ?? env("LLM_ROUTER_OFFLINE") === "1";
  const highlightMs = options.eventHighlightMs ?? 5000;
  const runtime: RouterPluginRuntime = {
    client,
    providerName,
    controllers: new Set<AbortController>(),
    normalStatus: undefined,
    activeContext: undefined,
    stop: () => runtime.stopEvents(),
    stopEvents: () => {
      runtime.activeContext?.ui?.setStatus?.(STATUS_KEY, undefined);
      runtime.activeContext = undefined;
      runtime.normalStatus = undefined;
      for (const controller of runtime.controllers) controller.abort();
      runtime.controllers.clear();
    },
    startEvents: (context, duration) => {
      runtime.stopEvents();
      const sessionId = sessionIdFromContext(context);
      if (!sessionId) return;
      runtime.activeContext = context;
      const controller = new AbortController();
      runtime.controllers.add(controller);
      void consumeEvents(runtime, context, sessionId, duration, controller).finally(() => runtime.controllers.delete(controller));
    },
    ensureStarted: async (context, startOptions) => {
      try {
        await client.status();
        return;
      } catch {
        // The process is started below only when the health endpoint is unavailable.
      }
      const binary = startOptions.binary ?? startOptions.routerBinaryPath ?? env("LLM_ROUTER_BINARY") ?? "llm-router";
      const args = startOptions.configFile ?? startOptions.configPath ?? env("LLM_ROUTER_CONFIG");
      try {
        const child = spawn(binary, args ? ["-config", args] : [], { cwd: context.cwd, detached: true, stdio: "ignore" });
        child.unref();
        for (let attempt = 0; attempt < 20; attempt++) {
          await delay(250);
          try {
            await client.status();
            context.ui?.notify?.("LLM router started", "info");
            return;
          } catch {
            // Keep polling until the startup window expires.
          }
        }
      } catch (error) {
        context.ui?.notify?.(`LLM router could not start: ${error instanceof Error ? error.message : String(error)}`, "warning");
        return;
      }
      context.ui?.notify?.("LLM router is offline", "warning");
    },
  };

  host.registerProvider?.(providerName, {
    baseUrl: `${client.baseUrl}/v1`,
    apiKey: client.apiKey || "llm-router",
    api: "openai-completions",
    refreshModels: async (input?: unknown) => discoverModels(client, providerSignal(input)),
    fetchDynamicModels: async (input?: unknown) => discoverModels(client, providerSignal(input)),
  });

  host.on("before_provider_headers", (payload, context) => {
    if (!isProviderHeadersEvent(payload)) return;
    const provider = context.model?.provider;
    const model = context.model?.id;
    if (provider && provider !== providerName) return;
    if (!provider && model && !model.startsWith("router/")) return;
    if (!provider && !model) return;
    const id = sessionIdFromContext(context);
    if (!id) return;
    payload.headers ??= {};
    payload.headers["X-Session-Id"] = id;
  });

  host.on("before_provider_request", payload => {
    if (!isProviderPayloadEvent(payload) || typeof payload.payload?.model !== "string") return;
    if (!payload.payload.model.startsWith("router/")) return;
    return { ...payload.payload, model: payload.payload.model.slice("router/".length) };
  });

  host.on("session_start", (_event, context) => {
    if (!offline) runtime.startEvents(context, highlightMs);
    if (options.autostart ?? env("LLM_ROUTER_AUTOSTART") === "1") void runtime.ensureStarted(context, options);
  });
  host.on("session_shutdown", () => runtime.stopEvents());
  host.on("session_switch", (_event, context) => runtime.startEvents(context, highlightMs));

  registerCommands(host, runtime, offline);
  return runtime;
}

export interface RouterPluginRuntime {
  readonly client: RouterClient;
  readonly providerName: string;
  readonly controllers: Set<AbortController>;
  normalStatus?: string;
  activeContext?: HostContext;
  stop: () => void;
  stopEvents: () => void;
  startEvents: (context: HostContext, highlightMs: number) => void;
  ensureStarted: (context: HostContext, options: RouterPluginOptions) => Promise<void>;
}

function isProviderHeadersEvent(value: unknown): value is ProviderHeadersEvent {
  return typeof value === "object" && value !== null && ("headers" in value || Object.getPrototypeOf(value) === Object.prototype);
}

function isProviderPayloadEvent(value: unknown): value is ProviderPayloadEvent {
  return typeof value === "object" && value !== null && "payload" in value;
}

function providerSignal(input: unknown): AbortSignal | undefined {
  if (typeof input !== "object" || input === null || !("signal" in input)) return undefined;
  const signal = input.signal;
  return signal instanceof AbortSignal ? signal : undefined;
}

async function consumeEvents(runtime: RouterPluginRuntime, context: HostContext, sessionId: string, duration: number, controller: AbortController): Promise<void> {
  while (!controller.signal.aborted) {
    try {
      for await (const event of runtime.client.events(controller.signal)) {
        if (event.type === "strategy") {
          if (event.scope === "session" && !eventBelongsToSession(event, sessionId)) continue;
          if (event.scope === "model" && event.model !== logicalRouterModel(context.model?.id)) continue;
          if (event.scope !== "global" && event.scope !== "model" && event.scope !== "session") continue;
          const effective = await runtime.client.statusSummary(controller.signal, logicalRouterModel(context.model?.id), sessionId);
          runtime.normalStatus = `Router: strategy=${effective.effective_strategy ?? effective.default_strategy ?? "adaptive"}`;
          context.ui?.setStatus?.(STATUS_KEY, runtime.normalStatus);
          continue;
        }
        if (!eventBelongsToSession(event, sessionId)) continue;
        const highlight = highlightForEvent(event);
        if (!highlight) continue;
        context.ui?.setStatus?.(STATUS_KEY, highlight.text);
        if (event.type === "retry") {
          const clear = () => context.ui?.setStatus?.(STATUS_KEY, runtime.normalStatus);
          if (context.setTimeout) context.setTimeout(clear, duration);
          else setTimeout(clear, duration);
        } else {
          runtime.normalStatus = highlight.text;
        }
      }
    } catch (error) {
      if (controller.signal.aborted) return;
      if (!(error instanceof RouterOfflineError)) context.ui?.notify?.(`LLM router events stopped: ${error instanceof Error ? error.message : String(error)}`, "warning");
    }
    if (!controller.signal.aborted) await delay(1000);
  }
}

function registerCommands(host: HostApi, runtime: RouterPluginRuntime, offline: boolean): void {
  type Action = "pin" | "unpin" | "disable" | "enable" | "recover" | "probe" | "fingerprint" | "calibrate";
  const notifyOffline = (context: HostCommandContext) => context.ui?.notify?.("Router: Offline", "warning");
  const status = async (_args: string, context: HostCommandContext) => {
    try {
      const current = await runtime.client.status();
      context.ui?.notify?.(statusText(current), "info");
    } catch {
      notifyOffline(context);
    }
  };
  const action = (kind: Action) => async (args: string, context: HostCommandContext) => {
    if (offline) return notifyOffline(context);
    const parsed = parseModelChannel(context, args);
    if (!parsed.model) return context.ui?.notify?.("Usage: /router action MODEL [CHANNEL]", "warning");
    try {
      const result = await runtime.client.action({ model: parsed.model, channel: kind === "unpin" ? undefined : parsed.channel, action: kind, session_id: sessionIdFromContext(context) });
      const fingerprint = result.fingerprint_status ? ` fingerprint=${result.fingerprint_status}` : "";
      context.ui?.notify?.(`Router ${kind}: ${parsed.model}${parsed.channel ? `/${parsed.channel}` : ""}${fingerprint}`, "info");
    } catch (error) {
      context.ui?.notify?.(`Router ${kind} failed: ${error instanceof Error ? error.message : String(error)}`, "error");
    }
  };
  const mode = async (args: string, context: HostCommandContext) => {
    if (offline) return notifyOffline(context);
    const strategy = args.trim().split(/\s+/)[0];
    const sessionId = sessionIdFromContext(context);
    if (!strategy || !sessionId) return context.ui?.notify?.("Usage: /router-mode STRATEGY (an active session is required)", "warning");
    try {
      await runtime.client.strategy("session", sessionId, strategy);
      context.ui?.notify?.(`Router session strategy: ${strategy}`, "info");
    } catch (error) {
      context.ui?.notify?.(`Router mode failed: ${error instanceof Error ? error.message : String(error)}`, "error");
    }
  };
  const router = async (args: string, context: HostCommandContext) => {
    const parts = args.trim().split(/\s+/).filter(Boolean);
    const command = (parts[0] ?? "status").toLowerCase();
    const model = logicalRouterModel(context.model?.id);
    if (command === "mode") return mode(parts.slice(1).join(" "), context);
    if (command === "status") return status("", context);
    if (!model) return context.ui?.notify?.("Router: no active model", "warning");
    if (command === "pin" || command === "unpin" || command === "ban" || command === "unban" || command === "calibrate" || command === "check") {
      const channel = parts[1];
      if (command === "check" && !channel) {
        try {
          const current = await runtime.client.status();
          for (const row of current[model] ?? []) await action("fingerprint")(`${model} ${row.channel}`, context);
        } catch {
          notifyOffline(context);
        }
        return;
      }
      const kind: Action = command === "ban" ? "disable" : command === "unban" ? "enable" : command === "check" ? "fingerprint" : command;
      return action(kind)(`${model}${channel ? ` ${channel}` : ""}`, context);
    }
    return context.ui?.notify?.("Usage: /router [status|pin CHANNEL|unpin|check [CHANNEL]|calibrate CHANNEL|ban CHANNEL|unban CHANNEL]", "warning");
  };

  host.registerCommand?.("router", { description: "Show or control router status", handler: router });
  host.registerCommand?.("router-status", { description: "Show router status", handler: status });
  host.registerCommand?.("router-mode", { description: "Set persistent session routing strategy", handler: mode });
  for (const kind of ["pin", "unpin", "disable", "enable", "recover", "probe", "fingerprint", "calibrate"] as const) {
    host.registerCommand?.(`router-${kind}`, { description: `${kind} a router channel`, handler: action(kind) });
  }
  host.registerCommand?.("router-check", { description: "Run router fingerprint checks", handler: action("fingerprint") });
  host.registerCommand?.("router-ban", { description: "Disable a router channel", handler: action("disable") });
  host.registerCommand?.("router-unban", { description: "Enable a router channel", handler: action("enable") });
}
