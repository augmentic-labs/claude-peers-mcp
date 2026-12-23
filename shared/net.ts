/**
 * claude-peers network — cross-machine messaging over the tailnet.
 *
 * The local broker API stays on 127.0.0.1. When a network config exists, the broker
 * opens a SECOND listener bound to this machine's tailnet IP that serves only two
 * calls (/net/peers, /net/deliver). A caller must pass both checks:
 *   1. its tailnet identity (`tailscale whois <ip>`) is one of the configured hosts;
 *   2. it presents the shared key (x-peers-key).
 * Only sessions that joined the network (/network → `network` tool) are listed to,
 * or reachable from, other machines; and only a joined session can send off-machine.
 *
 * Config: $CLAUDE_PEERS_NET_CONFIG or ~/.claude-peers-net.json (mode 600):
 *   {
 *     "key":   "<hex, identical on every host>",
 *     "port":  7898,
 *     "hosts": { "mohit-ws": "http://mohit-ws:7898" },   // the OTHER brokers = the caller allowlist
 *     "self":  "mohitsmac",          // optional; default: this node's tailnet name
 *     "bind":  "100.x.y.z",          // optional; default: `tailscale ip -4`
 *     "static_ips": { "127.0.0.1": "b" }  // optional ip→host map that skips whois (tests only)
 *   }
 */

import { existsSync, readFileSync } from "node:fs";
import { timingSafeEqual } from "node:crypto";

export interface NetConfig {
  key: string;
  port: number;
  hosts: Record<string, string>;
  self: string;
  bind: string;
  static_ips: Record<string, string>;
  /** Every session on this machine joins the network when it registers (user, 2026-12-23). */
  auto_join: boolean;
}

const firstLabel = (dns: string) => dns.replace(/\.$/, "").split(".")[0].toLowerCase();

function tailscale(args: string[]): string | null {
  try {
    const p = Bun.spawnSync(["tailscale", ...args], { stdout: "pipe", stderr: "ignore" });
    if (p.exitCode !== 0) return null;
    return new TextDecoder().decode(p.stdout).trim();
  } catch {
    return null;
  }
}

export function loadNetConfig(): NetConfig | null {
  const path = process.env.CLAUDE_PEERS_NET_CONFIG ?? `${process.env.HOME}/.claude-peers-net.json`;
  if (!existsSync(path)) return null;
  const raw = JSON.parse(readFileSync(path, "utf8"));
  if (!raw.key || typeof raw.key !== "string" || raw.key.length < 32) {
    throw new Error(`${path}: "key" missing or shorter than 32 chars`);
  }
  if (!raw.hosts || typeof raw.hosts !== "object") throw new Error(`${path}: "hosts" missing`);
  let self = raw.self as string | undefined;
  let bind = raw.bind as string | undefined;
  if (!self || !bind) {
    const st = tailscale(["status", "--json"]);
    const me = st ? JSON.parse(st).Self : null;
    if (!self && me?.DNSName) self = firstLabel(me.DNSName);
    if (!bind) bind = me?.TailscaleIPs?.find((ip: string) => ip.includes(".")) ?? undefined;
  }
  if (!self || !bind) throw new Error("network: cannot determine this node's tailnet name/IP (is tailscale up?)");
  const hosts: Record<string, string> = {};
  for (const [h, url] of Object.entries(raw.hosts)) hosts[h.toLowerCase()] = String(url).replace(/\/$/, "");
  return {
    key: raw.key,
    port: Number(raw.port ?? 7898),
    hosts,
    self: self.toLowerCase(),
    bind,
    static_ips: raw.static_ips ?? {},
    auto_join: raw.auto_join === true,
  };
}

export function keyOk(cfg: NetConfig, presented: string | null): boolean {
  if (!presented) return false;
  const a = Buffer.from(presented);
  const b = Buffer.from(cfg.key);
  return a.length === b.length && timingSafeEqual(a, b);
}

const whoisCache = new Map<string, { host: string | null; at: number }>();

/** The tailnet host name behind an IP, or null. Cached 60 s. */
export function whoisHost(cfg: NetConfig, ip: string): string | null {
  if (ip in cfg.static_ips) return cfg.static_ips[ip].toLowerCase();
  const hit = whoisCache.get(ip);
  if (hit && Date.now() - hit.at < 60_000) return hit.host;
  let host: string | null = null;
  const out = tailscale(["whois", "--json", ip]);
  if (out) {
    try {
      const name = JSON.parse(out)?.Node?.Name;
      if (name) host = firstLabel(name);
    } catch {}
  }
  whoisCache.set(ip, { host, at: Date.now() });
  return host;
}

/** A caller is admitted iff it is a configured host AND presents the key. */
export function admit(cfg: NetConfig, ip: string | undefined, presentedKey: string | null): string | null {
  if (!ip || !keyOk(cfg, presentedKey)) return null;
  const host = whoisHost(cfg, ip.replace(/^::ffff:/, ""));
  return host && host in cfg.hosts ? host : null;
}

export async function netPost<T>(cfg: NetConfig, host: string, path: string, body: unknown): Promise<T> {
  const base = cfg.hosts[host];
  if (!base) throw new Error(`unknown network host "${host}" (known: ${Object.keys(cfg.hosts).join(", ") || "none"})`);
  const res = await fetch(`${base}${path}`, {
    method: "POST",
    headers: { "content-type": "application/json", "x-peers-key": cfg.key },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(4000),
  });
  if (!res.ok) throw new Error(`${host}${path}: HTTP ${res.status} ${await res.text()}`);
  return res.json() as Promise<T>;
}
