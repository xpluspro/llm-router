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

export class RouterState {
  private readonly channels = new Map<string, Health>();
  private readonly balances = new Set<string>();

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
    return this.balances.has(apiKeyEnv);
  }

  clearBalanceBlock(apiKeyEnv: string): boolean {
    return this.balances.delete(apiKeyEnv);
  }

  recordSuccess(
    model: string,
    channelId: string,
    durationMs: number,
    outputTokens: number,
    revision: number,
    now = Date.now(),
  ): void {
    const health = this.health(model, channelId);
    health.successCount++;
    // A response started before a newer failure must not erase that failure's state.
    if (health.revision !== revision) return;
    health.cooldownUntil = 0;
    health.reason = undefined;
    if (durationMs < MIN_TPS_DURATION_MS || outputTokens < MIN_TPS_TOKENS) return;
    health.lastTps = (outputTokens * 1_000) / durationMs;
    health.slowUntil = health.lastTps <= SLOW_TPS_THRESHOLD ? now + SLOW_COOLDOWN_MS : undefined;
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
      this.balances.add(apiKeyEnv);
      health.cooldownUntil = 0;
      health.reason = undefined;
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

let singleton: RouterState | undefined;

/** All extension instances share this process's channel health state. */
export function getState(): RouterState {
  return (singleton ??= new RouterState());
}
