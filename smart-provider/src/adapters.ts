import type {
  Api,
  AssistantMessageEvent,
  Context,
  Model,
  ProviderResponseMetadata,
  SimpleStreamOptions,
} from "@oh-my-pi/pi-ai";
import { streamAnthropic } from "@oh-my-pi/pi-ai/providers/anthropic";
import { streamGoogle } from "@oh-my-pi/pi-ai/providers/google";
import { streamOpenAICompletions } from "@oh-my-pi/pi-ai/providers/openai-completions";
import { streamOpenAIResponses } from "@oh-my-pi/pi-ai/providers/openai-responses";
import { classifyFailure, type Failure } from "./failure.js";

export type ChannelProtocol = "openai" | "anthropic" | "google";

export interface ChannelConfig {
  tier?: "standard" | "expensive";
  lowBalanceUsd?: number;
  id: string;
  protocol: ChannelProtocol;
  baseUrl: string;
  apiKeyEnv: string;
  upstreamModel: string;
  isReasoning?: boolean;
  /** OpenAI-compatible API variant. Use "openai-responses" for Responses. */
  api?: string;
  /** Optional safe upstream headers, such as a required User-Agent. */
  headers?: Record<string, string>;
  /** Override the default response-header deadline for this channel. */
  headerTimeoutMs?: number;
}
export type HeadersReceived = (headers: Record<string, string | null>, status?: number) => void;

/** True only for transport rejection before headers, not caller cancellation or HTTP errors. */
export function isPreResponseTransportFailure(error: unknown): boolean {
  return typeof error === "object" && error !== null && "preResponseTransportFailure" in error && error.preResponseTransportFailure === true;
}

const connectCodes = new Set(["ENETUNREACH", "EHOSTUNREACH", "ENETDOWN", "ENOTFOUND", "EAI_AGAIN", "ECONNREFUSED", "ConnectionRefused", "UND_ERR_CONNECT_TIMEOUT"]);
const diagnosticCodes = new Set(["ECONNRESET", "ETIMEDOUT", "EPIPE", "ConnectionClosed", "SocketError", "UND_ERR_SOCKET"]);

export function transportCode(error: unknown): string | undefined {
  for (let depth = 0; depth < 6 && error && typeof error === "object"; depth++) {
    const { code, cause } = error as Record<string, unknown>;
    if (typeof code === "string" && (connectCodes.has(code) || diagnosticCodes.has(code))) return code;
    error = cause;
  }
}

export function failedToConnect(error: unknown): boolean {
  return isPreResponseTransportFailure(error) && connectCodes.has(transportCode(error) ?? "");
}

// Custom fetch implementations may reject with an SDK HTTP error instead of returning a Response.
function httpErrorStatus(error: unknown, depth = 0): number | undefined {
  if (!error || typeof error !== "object" || depth > 6) return;
  const { errorStatus, status, statusCode, response, cause } = error as Record<string, unknown>;
  for (const value of [errorStatus, status, statusCode]) {
    const code = typeof value === "string" && /^\d{3}$/.test(value) ? Number(value) : value;
    if (typeof code === "number" && Number.isInteger(code) && code >= 100 && code <= 599) return code;
  }
  return httpErrorStatus(response, depth + 1) ?? httpErrorStatus(cause, depth + 1);
}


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

export function withoutCredentials(headers: Record<string, string> | undefined): Record<string, string> | undefined {
  if (!headers) return undefined;
  const safe: Record<string, string> = {};
  for (const [name, value] of Object.entries(headers)) {
    if (AUTH_HEADER_NAMES[name.toLowerCase()] !== true) safe[name] = value;
  }
  return Object.keys(safe).length ? safe : undefined;
}

function protocolApi(channel: ChannelConfig): "openai-completions" | "openai-responses" | "anthropic-messages" | "google-generative-ai" {
  switch (channel.protocol) {
    case "openai":
      if (channel.api === undefined || channel.api === "openai-completions") return "openai-completions";
      if (channel.api === "openai-responses") return "openai-responses";
      throw new Error(`Unsupported OpenAI API '${channel.api}' for channel '${channel.id}'`);
    case "anthropic":
      if (channel.api !== undefined && channel.api !== "anthropic-messages") {
        throw new Error(`Unsupported Anthropic API '${channel.api}' for channel '${channel.id}'`);
      }
      return "anthropic-messages";
    case "google":
      if (channel.api !== undefined && channel.api !== "google-generative-ai") {
        throw new Error(`Unsupported Google API '${channel.api}' for channel '${channel.id}'`);
      }
      return "google-generative-ai";
    default:
      throw new Error(`Unsupported protocol for channel '${channel.id}'`);
  }
}

function channelModel(channel: ChannelConfig, model: Model): Model<Api> {
  const api = protocolApi(channel);
  const provider = channel.protocol;
  return {
    ...model,
    id: channel.upstreamModel,
    requestModelId: undefined,
    api,
    provider,
    providerType: provider,
    baseUrl: channel.baseUrl,
    reasoning: channel.isReasoning ?? model.reasoning,
    // The logical model's headers may contain credentials for another route.
    headers: undefined,
  } as Model<Api>;
}

// Inspect a bounded prefix of a rejection without consuming the SDK's copy. In
// particular, an OpenAI error.code can be absent from the SDK's final errorMessage.
async function errorBody(response: Response): Promise<string> {
  if (!response.body) return "";
  const reader = response.clone().body!.getReader();
  const decoder = new TextDecoder();
  let remaining = 64 * 1024;
  let text = "";
  try {
    while (remaining > 0) {
      const { done, value } = await reader.read();
      if (done) break;
      text += decoder.decode(value.subarray(0, remaining), { stream: true });
      remaining -= value.byteLength;
    }
    return text + decoder.decode();
  } finally {
    void reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}

/** Open one protocol-native attempt against the configured channel. */
export function openAttempt(
  channel: ChannelConfig,
  virtualModel: Model,
  context: Context,
  options: SimpleStreamOptions,
  onHeaders: HeadersReceived,
  onRequest?: () => void,
): AsyncIterable<AssistantMessageEvent> {
  const api = protocolApi(channel);
  const apiKey = process.env[channel.apiKeyEnv];
  if (!apiKey) throw new Error(`Missing API key environment variable '${channel.apiKeyEnv}' for channel '${channel.id}'`);

  const model = channelModel(channel, virtualModel);
  const transport = options.fetch ?? fetch;
  const stop = new AbortController();
  const signal = options.signal ? AbortSignal.any([options.signal, stop.signal]) : stop.signal;
  let sent = false;
  let headersSeen = false;
  let rejectedStatus: number | undefined;
  let rejection: (Error & { status?: number }) | undefined;
  function rejectAttempt(kind: Failure["kind"], status?: number) {
    if (rejection) return;
    const message = {
      balance: "Insufficient balance", quota: "Quota exceeded", rate: "Rate limited",
      other: status ? `Upstream request failed (HTTP ${status})` : "Upstream request failed; replay prevented",
    }[kind];
    rejection = Object.assign(new Error(message), { status });
    stop.abort(rejection);
  }
  const streamOptions = {
    ...options,
    apiKey,
    signal,
    // The router times useful output, not protocol frames or keepalives.
    streamFirstEventTimeoutMs: 0,
    streamIdleTimeoutMs: 0,
    // A WebSocket handshake bypasses fetch and doesn't expose HTTP rejection headers.
    preferWebsockets: false,
    // Let the router decide whether an empty completion warrants switching channels.
    acceptEmptyResponse: true,
    fetch: async (input: string | URL | Request, init?: RequestInit) => {
      // Some protocol compatibility fallbacks replay immediately without notifying
      // onProviderRetry. Never put a second copy of this attempt on the wire.
      if (sent && !rejection) rejectAttempt("other", rejectedStatus);
      if (rejection) throw rejection;
      signal.throwIfAborted();
      sent = true;
      onRequest?.();
      let response: Response;
      try {
        // Keep the attempt connected to the body even if the SDK detaches its
        // own request controller after headers. Preserve SDK cancellation too.
        const sdkSignal = init?.signal ?? (input instanceof Request ? input.signal : undefined);
        response = await transport(input, {
          ...init,
          signal: sdkSignal && sdkSignal !== signal ? AbortSignal.any([signal, sdkSignal]) : signal,
          keepalive: false, // Don't reuse an idle proxy socket for a generation POST in Bun.
        });
      } catch (error) {
        if (options.signal?.aborted) throw error;
        const status = httpErrorStatus(error);
        if (status !== undefined) {
          rejectAttempt(classifyFailure(error, undefined, status).kind, status);
        } else {
          // SDKs may wrap this error, drop its cause, or report only an abort event.
          // Keep only the boundary fact, never a fetch message containing a key or URL.
          rejection = Object.assign(new Error("Transport failed before HTTP response"), {
            preResponseTransportFailure: true, code: transportCode(error),
          });
          stop.abort(rejection);
        }
        throw rejection;
      }
      const status = response.status;
      headersSeen = true;
      const headers: Record<string, string> = Object.create(null);
      response.headers.forEach((value, name) => {
        if (AUTH_HEADER_NAMES[name.toLowerCase()] !== true) headers[name] = value;
      });
      onHeaders(headers, status);
      if (response.ok) return response;
      rejectedStatus = status;
      const body = status === 402 ? undefined : await errorBody(response).catch(() => undefined);
      const { kind } = classifyFailure(body, undefined, status);
      if (kind !== "other") {
        // Responses, Anthropic and Google have retry loops independent of maxHttpAttempts.
        // Stop their private signal before they schedule another billed request.
        rejectAttempt(kind, status);
        void response.body?.cancel().catch(() => undefined);
        throw rejection;
      }
      return response;
    },
    onProviderRetry: (retry: Parameters<NonNullable<SimpleStreamOptions["onProviderRetry"]>>[0]) => {
      // Some providers send their rejection in an SSE frame after HTTP 200.
      if (rejection) return;
      const { kind } = classifyFailure(retry.reason, undefined, retry.status);
      rejectAttempt(kind, retry.status ?? rejectedStatus);
    },
    // The router owns channel failover; don't add OpenAI Chat HTTP retries on top.
    maxHttpAttempts: 1,
    headers: channel.headers
      ? { ...withoutCredentials(options.headers), ...withoutCredentials(channel.headers) }
      : withoutCredentials(options.headers),
    onResponse: async (
      response: ProviderResponseMetadata,
      responseModel: Model<Api> | undefined,
      signal: AbortSignal | undefined,
    ) => {
      if (!headersSeen) {
        headersSeen = true;
        const headers = { ...response.headers };
        for (const name of Object.keys(headers)) if (AUTH_HEADER_NAMES[name.toLowerCase()] === true) delete headers[name];
        onHeaders(headers, response.status);
      }
      await options.onResponse?.(response, responseModel, signal);
    },
  };

  let events: AsyncIterable<AssistantMessageEvent>;
  switch (api) {
    case "openai-completions":
      events = streamOpenAICompletions(model as Parameters<typeof streamOpenAICompletions>[0], context, streamOptions);
      break;
    case "openai-responses":
      events = streamOpenAIResponses(model as Parameters<typeof streamOpenAIResponses>[0], context, streamOptions);
      break;
    case "anthropic-messages":
      events = streamAnthropic(model as Parameters<typeof streamAnthropic>[0], context, streamOptions);
      break;
    case "google-generative-ai":
      events = streamGoogle(model as Parameters<typeof streamGoogle>[0], context, streamOptions);
      break;
  }
  // The SDK treats our transport stop as a caller abort. Expose the actual
  // rejection instead, retaining any partial output but not the raw response body.
  return (async function* () {
    try {
      for await (const event of events) {
        if (rejection && event.type === "error") {
          yield { type: "error", reason: "error", error: {
            ...event.error, stopReason: "error", errorStatus: rejection.status, errorId: rejection.status,
            ...(isPreResponseTransportFailure(rejection) && { preResponseTransportFailure: true, code: transportCode(rejection) }),
            errorMessage: rejection.message, errorClassificationMessage: rejection.message,
          } } as const;
          return;
        }
        if (event.type === "error" && rejectedStatus !== undefined && event.error.errorStatus !== rejectedStatus) {
          yield { ...event, error: { ...event.error, errorStatus: rejectedStatus } };
          return;
        }
        yield event;
      }
    } catch (error) {
      throw rejection ?? error;
    }
  })();
}

