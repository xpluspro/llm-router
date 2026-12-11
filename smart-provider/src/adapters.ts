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

export type ChannelProtocol = "openai" | "anthropic" | "google";

export interface ChannelConfig {
  id: string;
  protocol: ChannelProtocol;
  baseUrl: string;
  apiKeyEnv: string;
  upstreamModel: string;
  isReasoning?: boolean;
  /** OpenAI-compatible API variant. Use "openai-responses" for Responses. */
  api?: string;
}
export type HeadersReceived = (headers: Record<string, string | null>) => void;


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

function withoutCredentials(headers: Record<string, string> | undefined): Record<string, string> | undefined {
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

/** Open one protocol-native attempt against the configured channel. */
export function openAttempt(
  channel: ChannelConfig,
  virtualModel: Model,
  context: Context,
  options: SimpleStreamOptions,
  onHeaders: HeadersReceived,
): AsyncIterable<AssistantMessageEvent> {
  const api = protocolApi(channel);
  const apiKey = process.env[channel.apiKeyEnv];
  if (!apiKey) throw new Error(`Missing API key environment variable '${channel.apiKeyEnv}' for channel '${channel.id}'`);

  const model = channelModel(channel, virtualModel);
  const streamOptions = {
    ...options,
    apiKey,
    // The router owns channel failover; don't add OpenAI Chat HTTP retries on top.
    maxHttpAttempts: 1,
    headers: withoutCredentials(options.headers),
    onResponse: async (
      response: ProviderResponseMetadata,
      responseModel: Model<Api> | undefined,
      signal: AbortSignal | undefined,
    ) => {
      onHeaders(response.headers);
      await options.onResponse?.(response, responseModel, signal);
    },
  };

  switch (api) {
    case "openai-completions":
      return streamOpenAICompletions(model as Parameters<typeof streamOpenAICompletions>[0], context, streamOptions);
    case "openai-responses":
      return streamOpenAIResponses(model as Parameters<typeof streamOpenAIResponses>[0], context, streamOptions);
    case "anthropic-messages":
      return streamAnthropic(model as Parameters<typeof streamAnthropic>[0], context, streamOptions);
    case "google-generative-ai":
      return streamGoogle(model as Parameters<typeof streamGoogle>[0], context, streamOptions);
  }
}

