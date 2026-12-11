import { Flag, is } from "@oh-my-pi/pi-ai/error";

export type Failure = { kind: "balance" | "rate" | "quota" | "other"; retryAfterMs?: number };

// A permanent credential pause needs billing evidence, not merely "quota" or a 429.
const balance = /\b(?:insufficient (?:account |credit )?(?:balance|funds|credits?)|(?:not enough|out of|ran out of|no remaining) (?:funds|credits?)|(?:balance|credits?|funds) (?:is |are |has been |have been )?(?:too low|insufficient|exhausted|depleted)|payment required)\b|(?:余额|餘額)(?:已)?(?:不足|用尽|用完|耗尽|不足額)|欠费|欠費/i;
const quota = /\b(?:quota (?:has been |is )?(?:exceeded|exhausted|insufficient|depleted|reached)|(?:insufficient|exceeded|exhausted) (?:your (?:current )?)?quota|(?:usage|billing hard|spend(?:ing)?) limit (?:reached|exceeded)|resource exhausted)\b|(?:配额|配額|额度|額度)(?:已)?(?:不足|用尽|用完|耗尽|超限)|超[出過过](?:了)?(?:配额|配額|额度|額度)/i;
const rate = /\b(?:rate limit(?:ed|ing)?|too many requests)\b|限流|请求过于频繁|請求過於頻繁/i;
const httpStatus = /(?:^\s*|\b(?:http(?: error)?|status(?: code)?|api error|error)\s*[:=(]?\s*)(402|429)\b/i;

function retryAfter(headers: unknown, now: number): number | undefined {
  if (!headers || typeof headers !== "object") return;
  let value: unknown;
  if (headers instanceof Headers) value = headers.get("retry-after");
  else {
    for (const name in headers) {
      if (name.toLowerCase() === "retry-after") {
        value = (headers as Record<string, unknown>)[name];
        break;
      }
    }
  }
  if (typeof value !== "string") return;
  const text = value.trim();
  if (/^\d+(?:\.\d+)?$/.test(text)) {
    const ms = Math.ceil(Number(text) * 1_000);
    if (Number.isSafeInteger(ms)) return ms;
  } else if (/^(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)/i.test(text)) {
    // Date.parse also accepts inputs like "-1"; only HTTP dates start with a weekday.
    const date = Date.parse(text);
    if (Number.isFinite(date)) return Math.max(0, date - now);
  }
}

/** Inspect only failure fields, never request headers/bodies or generated assistant content. */
export function classifyFailure(
  error: unknown,
  headers?: Record<string, string | null>,
  status?: number,
  now = Date.now(),
): Failure {
  let hasBalance = status === 402;
  let hasRate = status === 429;
  let hasQuota = false;
  let sdkUsageLimit = false;
  let retryAfterMs = retryAfter(headers, now);

  function inspect(value: unknown, depth: number): void {
    if (hasBalance || depth > 6) return;
    if (typeof value === "string") {
      const message = value.trimStart();
      if (message.startsWith("{") || message.startsWith("[")) {
        // A JSON error envelope can also contain echoed request data. Only visit known fields.
        try { inspect(JSON.parse(message), depth + 1); } catch { /* malformed body */ }
        return;
      }
      const text = message.replace(/[_-]/g, " ");
      const code = httpStatus.exec(text)?.[1];
      hasBalance ||= code === "402" || balance.test(text);
      hasQuota ||= quota.test(text);
      hasRate ||= code === "429" || rate.test(text);
      return;
    }
    if (!value || typeof value !== "object") return;
    if (Array.isArray(value)) {
      for (let i = 0; i < Math.min(value.length, 32); i++) inspect(value[i], depth + 1);
      return;
    }
    const obj = value as Record<string, unknown>;
    const code = obj.errorStatus ?? obj.status ?? obj.statusCode;
    hasBalance ||= code === 402 || code === "402" || obj.code === 402 || obj.errorId === 402;
    hasRate ||= code === 429 || code === "429" || obj.code === 429 || obj.errorId === 429;
    if (typeof obj.errorId === "number") sdkUsageLimit ||= is(obj.errorId, Flag.UsageLimit);
    retryAfterMs ??= retryAfter(obj.headers, now);
    // errorMessage can carry display-only diagnostics; prefer the SDK's stable classification text.
    inspect(obj.errorClassificationMessage ?? obj.errorMessage ?? obj.message, depth + 1);
    for (const key of ["code", "type", "reason", "error", "cause", "response", "captured", "body", "data", "details"]) {
      inspect(obj[key], depth + 1);
    }
    if (typeof code === "string") inspect(code, depth + 1);
    inspect(obj.bodyJson ?? obj.bodyText, depth + 1);
  }

  inspect(error, 0);
  const kind = hasBalance ? "balance" : hasQuota ? "quota" : hasRate ? "rate" : sdkUsageLimit ? "quota" : "other";
  return (kind === "rate" || kind === "quota") && retryAfterMs !== undefined ? { kind, retryAfterMs } : { kind };
}
