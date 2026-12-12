import type { ChannelConfig } from "./adapters.js";

type Source = Pick<ChannelConfig, "baseUrl" | "apiKeyEnv" | "headers">;
export type Balance = { kind: "unlimited" } | { kind: "usd"; usd: number };

function validQuota(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value) && value >= 0;
}

export function parseBalance(payload: unknown): Balance | undefined {
  const response = payload as { success?: boolean; data?: {
    unlimited_quota?: unknown;
    total_available?: unknown;
    user_quota?: { total_available?: unknown };
  } } | null;
  const data = response?.data;
  if (!data || response?.success === false) return;
  if (data.unlimited_quota === true) return { kind: "unlimited" };
  const total = data.total_available;
  if (!validQuota(total)) return;
  const user = data.user_quota?.total_available;
  return { kind: "usd", usd: (validQuota(user) ? Math.min(total, user) : total) / 500_000 };
}

interface Entry {
  origin: string;
  value?: Balance;
  expiresAt: number;
  pending?: Promise<Balance | undefined>;
  onUpdate?: () => void;
}

type RefreshSummary = { success: number; failed: number; cooldown: boolean };

interface BalanceOptions {
  now?: () => number;
  fetch?: typeof fetch;
  ttlMs?: number;
}

async function query(origin: string, source: Source, transport: typeof fetch): Promise<Balance | undefined> {
  const key = process.env[source.apiKeyEnv]?.trim();
  if (!key) return;
  const agent = Object.entries(source.headers ?? {}).find(([name]) => name.toLowerCase() === "user-agent")?.[1];
  const init: RequestInit = {
    method: "GET",
    redirect: "manual",
    signal: AbortSignal.timeout(5_000),
    headers: {
      Authorization: `Bearer ${key}`,
      Accept: "application/json",
      "User-Agent": agent?.trim() || "omp-smart-provider/0.1",
    },
  };
  const url = `${origin}/api/usage/token`;
  let response = await transport(url, init);
  // Only accept the canonical trailing slash, never forward credentials elsewhere.
  const location = response.headers.get("location");
  if (response.status >= 300 && response.status < 400 && location && new URL(location, url).href === `${url}/`) {
    await response.body?.cancel();
    response = await transport(`${url}/`, init);
  }
  if (!response.ok) {
    await response.body?.cancel();
    return;
  }
  return parseBalance(await response.json());
}

/** Advisory only: a rejected lookup (including HTTP 402) never changes routing. */
export class BalanceCache {
  private readonly entries = new Map<string, Entry>();
  private readonly now: () => number;
  private manualRefresh?: Promise<RefreshSummary>;
  private nextManualAt = -Infinity;

  constructor(private readonly options: BalanceOptions = {}) {
    this.now = options.now ?? Date.now;
  }

  private entryFor(source: Source, create: boolean): Entry | undefined {
    const url = URL.parse(source.baseUrl);
    if (!url || !["https:", "http:"].includes(url.protocol)) return;
    const key = `${url.origin}\0${source.apiKeyEnv}`;
    let entry = this.entries.get(key);
    if (!entry && create) {
      entry = { origin: url.origin, expiresAt: -Infinity };
      this.entries.set(key, entry);
    }
    return entry;
  }

  peek(source: Source) {
    const entry = this.entryFor(source, false);
    if (entry?.value) return { value: entry.value, stale: entry.expiresAt <= this.now() };
  }

  refresh(source: Source, onUpdate?: () => void): Promise<Balance | undefined> {
    const entry = this.entryFor(source, true);
    if (!entry) return Promise.resolve(undefined);
    if (!entry.pending && entry.expiresAt > this.now()) return Promise.resolve(entry.value);
    entry.onUpdate ??= onUpdate;
    return this.request(entry, source).then(value => value ?? entry.value);
  }

  refreshAll(channels: readonly ChannelConfig[]): Promise<RefreshSummary> {
    if (this.manualRefresh) return this.manualRefresh;
    const now = this.now();
    if (now < this.nextManualAt) return Promise.resolve({ success: 0, failed: 0, cooldown: true });

    // Each account shares one pending request, even across models and automatic refreshes.
    const requests = new Set<Promise<Balance | undefined>>();
    for (const channel of channels) {
      if (!process.env[channel.apiKeyEnv]?.trim()) continue;
      const entry = this.entryFor(channel, true);
      if (entry) requests.add(this.request(entry, channel));
    }
    if (!requests.size) return Promise.resolve({ success: 0, failed: 0, cooldown: false });
    this.nextManualAt = now + 5_000;
    this.manualRefresh = Promise.all(requests).then(results => {
      let success = 0;
      for (const value of results) if (value) success++;
      return { success, failed: results.length - success, cooldown: false };
    }).finally(() => { this.manualRefresh = undefined; });
    return this.manualRefresh;
  }

  // Return only the lookup result: a stale fallback must not count as a success.
  private request(entry: Entry, source: Source): Promise<Balance | undefined> {
    if (entry.pending) return entry.pending;
    entry.pending = query(entry.origin, source, this.options.fetch ?? fetch)
      .catch(() => undefined)
      .then(value => {
        entry.pending = undefined;
        if (value) entry.value = value;
        entry.expiresAt = value ? this.now() + (this.options.ttlMs ?? 60_000) : -Infinity;
        const onUpdate = entry.onUpdate;
        entry.onUpdate = undefined;
        onUpdate?.();
        return value;
      });
    return entry.pending;
  }
}
