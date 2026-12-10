import type { StatusMap } from "../core";

export interface RouterCommand {
  command: "status" | "pin" | "unpin" | "check" | "calibrate" | "ban" | "unban";
  channel?: string;
}

export function parseRouterCommand(args: string): RouterCommand {
  const parts = args.trim().split(/\s+/).filter(Boolean);
  const command = (parts[0] ?? "status").toLowerCase();
  switch (command) {
    case "pin":
    case "check":
    case "calibrate":
    case "ban":
    case "unban":
      return { command, channel: parts[1] };
    case "unpin":
      return { command };
    default:
      return { command: "status" };
  }
}

export function renderStatus(status: StatusMap): string {
  const rows = Object.values(status).flat();
  if (!rows.length) return "Router: Offline or no models";
  return rows.map(row => `${row.model}/${row.channel} ${row.state} ttft=${row.ttft.toFixed(2)}s tps=${row.tps.toFixed(1)} fingerprint=${row.fingerprint_status ?? "Unknown"}`).join(" | ");
}
