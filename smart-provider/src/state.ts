import type { Failure } from "./failure.js";

export const STICKY_TTL_MS = 20 * 60_000;
export const INITIAL_FAULT_COOLDOWN_MS = 60_000;
export const MAX_PROBE_BACKOFF_MS = 600_000;
const SLOW_PREFERENCE_MS = 120_000;
const TRANSIENT_EVIDENCE_WINDOW_MS = 60_000;

interface Health {
  revision: number;
  open: boolean;
  cooldownUntil: number;
  cooldownMs: number;
  probeInFlight: boolean;
  reason?: Failure["kind"];
  lastTps?: number;
  slowUntil?: number;
  lastTransientAt?: number;
  successCount: number;
}

function closeCircuit(health: Health): void {
  health.open = false;
  health.cooldownUntil = 0;
  health.cooldownMs = 0;
  health.reason = undefined;
  health.lastTransientAt = undefined;
}

interface StickyRoute {
  channelId: string;
  expiresAt: number;
}

/** Health mutations are synchronous; only one request can acquire a half-open trial. */
export class RouterState {
  private readonly channels = new Map<string, Health>();
  private readonly balances = new Map<string, "blocked" | "checking" | "superseded">();
  private readonly sessions = new Map<string, Map<string, StickyRoute>>();

  private health(model: string, channelId: string): Health {
    const key = `${model}\u0000${channelId}`;
    let health = this.channels.get(key);
    if (!health) {
      health = { revision: 0, open: false, cooldownUntil: 0, cooldownMs: 0, probeInFlight: false, successCount: 0 };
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

  /** Preference only: a slow route is still eligible, even when it is the only route. */
  isSlow(model: string, channelId: string, now = Date.now()): boolean {
    const until = this.health(model, channelId).slowUntil;
    return until !== undefined && until > now;
  }

  needsProbe(model: string, channelId: string): boolean {
    return this.health(model, channelId).open;
  }

  isBalanceBlocked(apiKeyEnv: string): boolean {
    return this.balances.has(apiKeyEnv);
  }

  beginBalanceCheck(apiKeyEnv: string): boolean {
    if (this.balances.get(apiKeyEnv) !== "blocked") return false;
    this.balances.set(apiKeyEnv, "checking");
    return true;
  }

  endBalanceCheck(apiKeyEnv: string, success: boolean): void {
    const state = this.balances.get(apiKeyEnv);
    if (state !== "checking" && state !== "superseded") return;
    if (success && state === "checking") this.balances.delete(apiKeyEnv);
    else this.balances.set(apiKeyEnv, "blocked");
  }

  private blockBalance(apiKeyEnv: string): void {
    const state = this.balances.get(apiKeyEnv);
    // Keep the manual lease until its owner finishes, but ignore a stale success.
    this.balances.set(apiKeyEnv, state === "checking" || state === "superseded" ? "superseded" : "blocked");
  }

  sticky(model: string, sessionId: string | undefined, now = Date.now()): string | undefined {
    if (!sessionId) return undefined;
    const session = this.sessions.get(sessionId);
    const sticky = session?.get(model);
    if (!sticky) return undefined;
    if (sticky.expiresAt <= now) {
      session!.delete(model);
      if (session!.size === 0) this.sessions.delete(sessionId);
      return undefined;
    }
    return sticky.channelId;
  }

  rememberBackup(model: string, sessionId: string | undefined, channelId: string, now = Date.now()): void {
    if (!sessionId) return;
    let session = this.sessions.get(sessionId);
    if (!session) {
      session = new Map();
      this.sessions.set(sessionId, session);
    }
    session.set(model, { channelId, expiresAt: now + STICKY_TTL_MS });
  }

  touchSticky(model: string, sessionId: string | undefined, channelId: string, now = Date.now()): void {
    if (this.sticky(model, sessionId, now) === channelId) {
      this.sessions.get(sessionId!)!.get(model)!.expiresAt = now + STICKY_TTL_MS;
    }
  }

  private invalidateSticky(model: string, channelId: string): void {
    for (const [sessionId, session] of this.sessions) {
      if (session.get(model)?.channelId === channelId) session.delete(model);
      if (session.size === 0) this.sessions.delete(sessionId);
    }
  }

  clearSession(sessionId: string): void {
    this.sessions.delete(sessionId);
  }

  recordSuccess(model: string, channelId: string, durationMs: number, outputTokens: number, revision: number, now = Date.now()): void {
    const health = this.health(model, channelId);
    health.successCount++;
    // A response from before the latest failure cannot clear its evidence.
    if (health.revision !== revision) return;
    health.lastTransientAt = undefined;
    if (durationMs < 1_000 || outputTokens < 30) return;
    health.lastTps = outputTokens * 1_000 / durationMs;
    health.slowUntil = health.lastTps <= 15 ? now + SLOW_PREFERENCE_MS : undefined;
  }

  recordFailure(model: string, channelId: string, now = Date.now(), failure?: Failure, apiKeyEnv?: string): void {
    this.fail(model, channelId, now, failure, apiKeyEnv, false);
  }

  private fail(model: string, channelId: string, now: number, failure: Failure | undefined, apiKeyEnv: string | undefined, probe: boolean): void {
    this.invalidateSticky(model, channelId);
    const health = this.health(model, channelId);
    health.revision++;
    if (failure?.kind === "balance" && apiKeyEnv !== undefined) {
      this.blockBalance(apiKeyEnv);
      // The credential gate replaces any half-open circuit on the failing route.
      closeCircuit(health);
      return;
    }
    // One attributable fault can fail over the current turn. Only a second recent
    // fault on this route, without an intervening success, cools future turns.
    if (!health.open && (!failure || failure.kind === "other")) {
      const previous = health.lastTransientAt;
      if (previous === undefined || now - previous >= TRANSIENT_EVIDENCE_WINDOW_MS) {
        health.lastTransientAt = now;
        return;
      }
    }
    health.lastTransientAt = undefined;
    const limited = failure?.kind === "rate" || failure?.kind === "quota";
    const fallback = probe || limited
      ? Math.min(MAX_PROBE_BACKOFF_MS, Math.max(INITIAL_FAULT_COOLDOWN_MS, health.cooldownMs * 2))
      : INITIAL_FAULT_COOLDOWN_MS;
    health.open = true;
    health.reason = limited ? failure.kind : "other";
    health.cooldownMs = (limited ? failure.retryAfterMs : undefined) ?? fallback;
    // A concurrent response must not shorten an outstanding Retry-After deadline.
    health.cooldownUntil = Math.max(health.cooldownUntil, now + health.cooldownMs);
  }

  beginProbe(model: string, channelId: string, now = Date.now()): number | undefined {
    const health = this.health(model, channelId);
    if (!health.open || health.probeInFlight || health.cooldownUntil > now) return undefined;
    health.probeInFlight = true;
    return health.revision;
  }

  endProbe(model: string, channelId: string, revision: number, success: boolean | undefined, now = Date.now(), failure?: Failure, apiKeyEnv?: string): void {
    const health = this.health(model, channelId);
    health.probeInFlight = false;
    if (success === undefined) return;
    if (health.revision !== revision) {
      // The route lease is stale, but a provider's explicit balance fault still applies to its credential.
      if (!success && failure?.kind === "balance" && apiKeyEnv !== undefined) this.blockBalance(apiKeyEnv);
      return;
    }
    if (success) {
      health.revision++;
      closeCircuit(health);
    } else {
      this.fail(model, channelId, now, failure, apiKeyEnv, true);
    }
  }

  snapshot(model: string, channels: readonly { id: string; apiKeyEnv?: string }[], now = Date.now()) {
    return channels.map(({ id, apiKeyEnv }) => {
      const health = this.health(model, id);
      const blocked = apiKeyEnv !== undefined && this.isBalanceBlocked(apiKeyEnv);
      const cooldown = blocked ? 0 : Math.max(0, health.cooldownUntil - now);
      const reason: Failure["kind"] | undefined = blocked ? "balance" : health.reason;
      return {
        model,
        channel: id,
        state: blocked ? "balance" : !health.open ? "ready" : health.probeInFlight ? "probing" : cooldown > 0 ? "cooldown" : "awaiting probe",
        reason,
        cooldown,
        tps: health.lastTps,
        success: health.successCount,
      };
    });
  }
}

let singleton: RouterState | undefined;

/** All extension instances share this process's health and session routes. */
export function getState(): RouterState {
  return (singleton ??= new RouterState());
}
