import { withoutCredentials, type ChannelConfig } from "./adapters.js";
import { BalanceCache } from "./balance.js";
import type { Failure } from "./failure.js";

export const DEFAULT_COOLDOWN_MS = 60_000;
export const SLOW_COOLDOWN_MS = 120_000;
export const SLOW_TPS_THRESHOLD = 15;
export const MIN_TPS_TOKENS = 30;
export const MIN_TPS_DURATION_MS = 1_000;

interface Health {
  revision: number;
  cooldownUntil: number;
  reason?: Failure["kind"];
  lastTps?: number;
  slowUntil?: number;
  successCount: number;
}

export interface SessionUsage extends Pick<ChannelConfig, "apiKeyEnv" | "baseUrl" | "headers" | "lowBalanceUsd"> {
  channelId: string;
  modelId: string;
  tier: NonNullable<ChannelConfig["tier"]>;
  requests: number;
  missing: number;
  commits: number;
  tokens: number;
  lastTtftMs: number;
  lastTps?: number;
  lastUsedAt: number;
  inFlight: number;
}

export class RouterState {
  idleMs = 180_000;
  resumeLimit = 3;
  allowExpensive = true;
  lowUsd?: number;
  slowThreshold = SLOW_TPS_THRESHOLD;

  setSlowThreshold(value: number) {
    this.slowThreshold = value;
    for (const health of this.channels.values()) health.slowUntil = undefined;
  }

  private readonly channels = new Map<string, Health>();
  private readonly blocked = new Map<string, string>();
  private readonly usage = new Map<string, SessionUsage>();
  private readonly listeners = new Set<() => void>();

  constructor(readonly balances = new BalanceCache()) {}

  subscribe(listener: () => void) {
    this.listeners.add(listener);
    return () => { this.listeners.delete(listener); };
  }

  private readonly notify = () => {
    for (const listener of this.listeners) {
      try { listener(); } catch { /* A detached UI must not interrupt streaming. */ }
    }
  };

  sessionUsage(): readonly Readonly<SessionUsage>[] {
    return Array.from(this.usage.values()).reverse();
  }

  private rootId?: string;

  attachRoot(id: string) {
    if (this.rootId !== undefined && this.rootId !== id) this.clearSessionUsage();
    this.rootId = id;
  }

  clearSessionUsage(): void {
    this.usage.clear();
    this.notify();
  }

  recordRequest(modelId: string, channel: ChannelConfig, now = Date.now()): SessionUsage {
    const key = `${modelId}\0${channel.id}`;
    const previous = this.usage.get(key);
    const row: SessionUsage = previous ?? { modelId, channelId: channel.id, requests: 0, missing: 0, commits: 0, tokens: 0, inFlight: 0,
      apiKeyEnv: channel.apiKeyEnv, baseUrl: channel.baseUrl, tier: channel.tier ?? "standard",
      lowBalanceUsd: channel.lowBalanceUsd, headers: withoutCredentials(channel.headers),
      lastTtftMs: 0, lastUsedAt: now };
    row.requests++;
    this.usage.set(key, row);
    this.notify();
    return row;
  }

  recordCommit(modelId: string, channel: ChannelConfig, ttftMs: number, now = Date.now(), row = this.recordRequest(modelId, channel, now)): SessionUsage {
    const key = `${modelId}\0${channel.id}`;
    if (this.usage.get(key) !== row) { row.inFlight++; return row; }
    row.commits++;
    row.inFlight++;
    row.lastTtftMs = ttftMs;
    row.lastUsedAt = now;
    // Move to the tail even if concurrent commits share a millisecond.
    this.usage.delete(key);
    this.usage.set(key, row);
    void this.balances.refresh(row, this.notify);
    this.notify();
    return row;
  }

  settle(row: SessionUsage, tokens: number | undefined, streamed: boolean) {
    if (tokens === undefined) row.missing++;
    else row.tokens += tokens;
    if (streamed) this.finishCommit(row);
    else this.notify();
  }

  finishCommit(row: SessionUsage): void {
    // Keep the original handle: a completion after /clear belongs to the old board.
    row.inFlight--;
    const key = `${row.modelId}\0${row.channelId}`;
    if (this.usage.get(key) === row) {
      this.usage.delete(key);
      this.usage.set(key, row);
    }
    this.notify();
  }

  refreshBalances(): void {
    for (const row of this.usage.values()) void this.balances.refresh(row, this.notify);
  }

  blockedChannels(): Iterable<string> {
    return this.blocked.values();
  }

  private health(model: string, channelId: string): Health {
    const key = `${model}\u0000${channelId}`;
    let health = this.channels.get(key);
    if (!health) {
      health = { revision: 0, cooldownUntil: 0, successCount: 0 };
      this.channels.set(key, health);
    }
    return health;
  }

  revision(model: string, channelId: string): number {
    return this.health(model, channelId).revision;
  }

  isCooling(model: string, channelId: string, now = Date.now()): boolean {
    return this.health(model, channelId).cooldownUntil > now;
  }

  cooldownRemaining(model: string, channelId: string, now = Date.now()): number {
    return Math.max(0, this.health(model, channelId).cooldownUntil - now);
  }

  /** Soft demotion: slow routes move to the back of the chain, never unavailable. */
  isSlow(model: string, channelId: string, now = Date.now()): boolean {
    const until = this.health(model, channelId).slowUntil;
    return until !== undefined && until > now;
  }

  isBalanceBlocked(apiKeyEnv: string): boolean {
    return this.blocked.has(apiKeyEnv);
  }

  clearBalanceBlock(apiKeyEnv: string): boolean {
    const cleared = this.blocked.delete(apiKeyEnv);
    if (cleared) this.notify();
    return cleared;
  }

  recordSuccess(
    model: string,
    channelId: string,
    durationMs: number,
    outputTokens: number,
    revision: number,
    now = Date.now(),
    session?: SessionUsage,
  ): void {
    const tps = durationMs >= MIN_TPS_DURATION_MS && outputTokens >= MIN_TPS_TOKENS
      ? (outputTokens * 1_000) / durationMs : undefined;
    if (session && tps !== undefined) session.lastTps = tps;
    const health = this.health(model, channelId);
    health.successCount++;
    // A response started before a newer failure must not erase that failure's state.
    if (health.revision !== revision) return;
    health.cooldownUntil = 0;
    health.reason = undefined;
    if (tps === undefined) return;
    health.lastTps = tps;
    health.slowUntil = this.slowThreshold > 0 && health.lastTps <= this.slowThreshold ? now + SLOW_COOLDOWN_MS : undefined;
  }

  recordFailure(
    model: string,
    channelId: string,
    now = Date.now(),
    failure?: Failure,
    apiKeyEnv?: string,
  ): void {
    const health = this.health(model, channelId);
    health.revision++;
    if (failure?.kind === "balance" && apiKeyEnv !== undefined) {
      this.blocked.set(apiKeyEnv, channelId);
      health.cooldownUntil = 0;
      health.reason = undefined;
      this.notify();
      return;
    }
    const kind = failure?.kind ?? "other";
    const cooldownMs =
      (kind === "rate" || kind === "quota") && failure?.retryAfterMs !== undefined
        ? failure.retryAfterMs
        : DEFAULT_COOLDOWN_MS;
    health.reason = kind;
    health.cooldownUntil = Math.max(health.cooldownUntil, now + cooldownMs);
  }

  snapshot(model: string, channels: readonly { id: string; apiKeyEnv?: string }[], now = Date.now()) {
    return channels.map(({ id, apiKeyEnv }) => {
      const health = this.health(model, id);
      const blocked = apiKeyEnv !== undefined && this.isBalanceBlocked(apiKeyEnv);
      const cooldown = blocked ? 0 : Math.max(0, health.cooldownUntil - now);
      const slow = !blocked && cooldown === 0 && this.isSlow(model, id, now);
      const reason: Failure["kind"] | undefined = blocked ? "balance" : cooldown > 0 ? health.reason : undefined;
      return {
        model,
        channel: id,
        state: blocked ? "balance" : cooldown > 0 ? "cooldown" : slow ? "slow" : "ready",
        reason,
        cooldown,
        tps: health.lastTps,
        success: health.successCount,
      };
    });
  }
}

// The host can load separate extension module instances for subagents.
const shared = Symbol.for("omp-smart-provider.state");
export function getState(): RouterState {
  const host = globalThis as typeof globalThis & { [shared]?: RouterState };
  return (host[shared] ??= new RouterState());
}
