export const STICKY_TTL_MS = 20 * 60_000;
export const INITIAL_FAULT_COOLDOWN_MS = 60_000;
export const MAX_PROBE_BACKOFF_MS = 600_000;
export const SLOW_CHANNEL_COOLDOWN_MS = 120_000;

interface Health {
  revision: number;
  open: boolean;
  cooldownUntil: number;
  cooldownMs: number;
  probeInFlight: boolean;
  lastTps?: number;
  successCount: number;
}

interface StickyRoute {
  channelId: string;
  expiresAt: number;
}

/** Health mutations are synchronous; only one request can acquire a half-open trial. */
export class RouterState {
  private readonly channels = new Map<string, Health>();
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

  needsProbe(model: string, channelId: string): boolean {
    return this.health(model, channelId).open;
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
    // An older concurrent success must not undo a newer circuit opening.
    if (health.revision !== revision) return;
    if (durationMs < 1_000 || outputTokens < 30) return;
    health.lastTps = outputTokens * 1_000 / durationMs;
    if (health.lastTps <= 15) {
      this.invalidateSticky(model, channelId);
      health.revision++;
      health.open = true;
      health.cooldownMs = SLOW_CHANNEL_COOLDOWN_MS;
      health.cooldownUntil = now + health.cooldownMs;
    }
  }

  recordFailure(model: string, channelId: string, now = Date.now()): void {
    this.invalidateSticky(model, channelId);
    const health = this.health(model, channelId);
    health.revision++;
    health.open = true;
    health.cooldownMs = INITIAL_FAULT_COOLDOWN_MS;
    health.cooldownUntil = now + health.cooldownMs;
  }

  beginProbe(model: string, channelId: string, now = Date.now()): number | undefined {
    const health = this.health(model, channelId);
    if (!health.open || health.probeInFlight || health.cooldownUntil > now) return undefined;
    health.probeInFlight = true;
    return health.revision;
  }

  endProbe(model: string, channelId: string, revision: number, success: boolean | undefined, now = Date.now()): void {
    const health = this.health(model, channelId);
    health.probeInFlight = false;
    if (health.revision !== revision || success === undefined) return;
    health.revision++;
    if (success) {
      health.open = false;
      health.cooldownUntil = 0;
      health.cooldownMs = 0;
    } else {
      health.cooldownMs = Math.min(MAX_PROBE_BACKOFF_MS, health.cooldownMs * 2);
      health.cooldownUntil = now + health.cooldownMs;
    }
  }

  snapshot(model: string, channels: readonly { id: string }[], now = Date.now()) {
    return channels.map(({ id }) => {
      const health = this.health(model, id);
      const cooldown = this.cooldownRemaining(model, id, now);
      return {
        model,
        channel: id,
        state: health.probeInFlight ? "probing" : !health.open ? "ready" : cooldown > 0 ? "cooldown" : "awaiting probe",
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
