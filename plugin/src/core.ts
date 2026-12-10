/** Public wire types for the router management API. */
export type RouterEventType = "circuit" | "retry" | "route" | "fingerprint" | "update" | "strategy";

export interface StatusRow {
  model: string;
  channel: string;
  state: string;
  disabled: boolean;
  cooldown: number;
  ttft: number;
  tps: number;
  success: number;
  sticky: number;
  strategy?: string;
  model_strategy?: string;
  effective_cost_cny?: number | null;
  active_health_probe?: boolean | string;
  active_fingerprint_probe?: boolean | string;
  fingerprint_status?: string;
  last_fingerprint_at?: string;
  tokenizer_delta?: number;
  js_divergence?: number;
  fail_reason?: string;
  distribution?: unknown;
  baseline_distribution?: unknown;
}

export type StatusMap = Record<string, StatusRow[]>;

export interface StatusSummary {
  default_strategy?: string;
  today_cost_cny?: number;
  model_strategies?: Record<string, string>;
  effective_strategy?: string;
}

export interface RouterEvent {
  type: RouterEventType;
  model?: string;
  channel?: string;
  session_id?: string;
  from?: string;
  reason?: string;
  ttft?: number;
  tps?: number;
  strategy?: string;
  model_strategy?: string;
  effective_cost_cny?: number | null;
  today_cost_cny?: number;
  scope?: "global" | "model" | "session";
  target?: string;
  fingerprint_status?: string;

}
export interface ActionRequest {
  model: string;
  channel?: string;
  action: "pin" | "unpin" | "disable" | "enable" | "recover" | "probe" | "fingerprint" | "calibrate";
  session_id?: string;
}

export interface FingerprintResult {
  fingerprint_status?: string;
  last_fingerprint_at?: string;
  tokenizer_delta?: number;
  js_divergence?: number;
  fail_reason?: string;
  distribution?: unknown;
  baseline_distribution?: unknown;
  [key: string]: unknown;
}

export interface RouterClientOptions {
  baseUrl?: string;
  apiKey?: string;
  fetch?: typeof globalThis.fetch;
  timeoutMs?: number;
  samplingTimeoutMs?: number;
}

export function normalizeBaseUrl(value = "http://127.0.0.1:8080"): string {
  const trimmed = value.trim().replace(/\/+$/, "");
  return trimmed || "http://127.0.0.1:8080";
}

function abortError(): Error {
  const error = new Error("router request timed out");
  error.name = "AbortError";
  return error;
}

function withTimeout(signal: AbortSignal | undefined, timeoutMs: number): { signal: AbortSignal; cancel: () => void } {
  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const abort = () => controller.abort(signal?.reason);
  if (signal?.aborted) controller.abort(signal.reason);
  else signal?.addEventListener("abort", abort, { once: true });
  if (timeoutMs > 0) {
    timer = setTimeout(() => controller.abort(abortError()), timeoutMs);
  }
  return {
    signal: controller.signal,
    cancel: () => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", abort);
    },
  };
}

export class RouterOfflineError extends Error {
  readonly code = "ROUTER_OFFLINE";
  constructor(message = "LLM router is unavailable") {
    super(message);
    this.name = "RouterOfflineError";
  }
}

/** Small fetch client; all management calls are optional and safe to use offline. */
export class RouterClient {
  readonly baseUrl: string;
  readonly apiKey: string;
  readonly timeoutMs: number;
  readonly samplingTimeoutMs: number;
  private readonly requestFetch: typeof globalThis.fetch;

  constructor(options: RouterClientOptions = {}) {
    this.baseUrl = normalizeBaseUrl(options.baseUrl ?? env("LLM_ROUTER_URL") ?? env("LLM_ROUTER_BASE_URL"));
    this.apiKey = options.apiKey ?? env("LLM_ROUTER_API_KEY") ?? "";
    this.timeoutMs = options.timeoutMs ?? 5000;
    this.samplingTimeoutMs = options.samplingTimeoutMs ?? 120000;
    this.requestFetch = options.fetch ?? globalThis.fetch.bind(globalThis);
  }

  private headers(extra?: HeadersInit): Headers {
    const headers = new Headers(extra);
    if (this.apiKey) headers.set("Authorization", `Bearer ${this.apiKey}`);
    return headers;
  }

  async request<T>(path: string, init: RequestInit = {}, timeoutMs = this.timeoutMs): Promise<T> {
    const timeout = withTimeout(init.signal ?? undefined, timeoutMs);
    try {
      const response = await this.requestFetch(`${this.baseUrl}${path}`, {
        ...init,
        signal: timeout.signal,
        headers: this.headers(init.headers),
      });
      if (!response.ok) {
        const text = await response.text().catch(() => "");
        throw new RouterOfflineError(`router HTTP ${response.status}${text ? `: ${text.slice(0, 200)}` : ""}`);
      }
      return (await response.json()) as T;
    } catch (error) {
      if (error instanceof RouterOfflineError) throw error;
      throw new RouterOfflineError(error instanceof Error ? error.message : String(error));
    } finally {
      timeout.cancel();
    }
  }

  status(signal?: AbortSignal): Promise<StatusMap> {
    return this.request<StatusMap>("/api/status", { signal });
  }
  statusSummary(signal?: AbortSignal, model?: string, sessionId?: string): Promise<StatusSummary> {
    const query = new URLSearchParams({ summary: "1" });
    if (model) query.set("model", model);
    if (sessionId) query.set("session_id", sessionId);
    return this.request<StatusSummary>(`/api/status?${query}`, { signal });
  }

  strategy(scope: "global" | "model" | "session", target: string, strategy: string, signal?: AbortSignal): Promise<Record<string, unknown>> {
    if (!strategy) throw new Error("strategy is required");
    if (scope !== "global" && !target) throw new Error(`target is required for ${scope}`);
    return this.request<Record<string, unknown>>("/api/strategy", {
      method: "POST",
      signal,
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ scope, target, strategy }),
    });
  }

  action(request: ActionRequest, signal?: AbortSignal): Promise<Record<string, unknown>> {
    if (!request.model) throw new Error("model is required");
    if (!request.action) throw new Error("action is required");
    if (request.action === "unpin" && request.channel) throw new Error("unpin does not accept channel");
    if (request.action !== "unpin" && !request.channel) throw new Error(`channel is required for ${request.action}`);
    return this.request<Record<string, unknown>>("/api/channel/action", {
      method: "POST",
      signal,
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(request),
    }, request.action === "fingerprint" || request.action === "calibrate" ? this.samplingTimeoutMs : this.timeoutMs);
  }

  fingerprint(model: string, channel: string, session_id?: string, signal?: AbortSignal): Promise<FingerprintResult> {
    return this.action({ model, channel, session_id, action: "fingerprint" }, signal) as Promise<FingerprintResult>;
  }

  calibrate(model: string, channel: string, session_id?: string, signal?: AbortSignal): Promise<FingerprintResult> {
    return this.action({ model, channel, session_id, action: "calibrate" }, signal) as Promise<FingerprintResult>;
  }

  /** Read native SSE data frames. The router intentionally emits unnamed events. */
  async *events(signal?: AbortSignal): AsyncGenerator<RouterEvent> {
    const timeout = withTimeout(signal, 0);
    let response: Response;
    try {
      response = await this.requestFetch(`${this.baseUrl}/api/events`, {
        signal: timeout.signal,
        headers: this.headers({ Accept: "text/event-stream" }),
      });
    } catch (error) {
      timeout.cancel();
      throw new RouterOfflineError(error instanceof Error ? error.message : String(error));
    }
    if (!response.ok || !response.body) {
      timeout.cancel();
      throw new RouterOfflineError(`router events HTTP ${response.status}`);
    }

    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    try {
      while (true) {
        const part = await reader.read();
        if (part.done) break;
        buffer += decoder.decode(part.value, { stream: true });
        const frames = buffer.split(/\r?\n\r?\n/);
        buffer = frames.pop() ?? "";
        for (const frame of frames) {
          const data = frame.split(/\r?\n/).filter(line => line.startsWith("data:")).map(line => line.slice(5).trimStart()).join("\n");
          if (!data) continue;
          try {
            const event = JSON.parse(data) as RouterEvent;
            if (event && typeof event.type === "string") yield event;
          } catch {
            // Ignore malformed frames; a heartbeat or a partial proxy frame must not kill the UI.
          }
        }
      }
    } finally {
      timeout.cancel();
      await reader.cancel().catch(() => undefined);
    }
  }
}

export function env(name: string): string | undefined {
  const value = typeof process !== "undefined" ? process.env[name] : undefined;
  return value?.trim() || undefined;
}

export function sessionIdFromContext(ctx: unknown): string | undefined {
  const value = ctx as {
    sessionId?: unknown;
    session?: { id?: unknown };
    sessionManager?: { getSessionId?: () => unknown };
  } | undefined;
  const native = value?.sessionManager?.getSessionId?.();
  if (typeof native === "string" && native) return native;
  if (typeof value?.sessionId === "string" && value.sessionId) return value.sessionId;
  if (typeof value?.session?.id === "string" && value.session.id) return value.session.id;
  return undefined;
}

export function eventBelongsToSession(event: RouterEvent, sessionId: string | undefined): boolean {
  return Boolean(sessionId && event.session_id && event.session_id === sessionId);
}
