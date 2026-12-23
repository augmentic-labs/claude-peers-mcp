#!/usr/bin/env bun
/**
 * claude-peers broker daemon
 *
 * A singleton HTTP server on localhost:7899 backed by SQLite.
 * Tracks all registered Claude Code peers and routes messages between them.
 *
 * Auto-launched by the MCP server if not already running.
 * Run directly: bun broker.ts
 */

import { Database } from "bun:sqlite";
import type {
  RegisterRequest,
  RegisterResponse,
  HeartbeatRequest,
  SetSummaryRequest,
  ListPeersRequest,
  SendMessageRequest,
  PollMessagesRequest,
  PollMessagesResponse,
  Peer,
  Message,
} from "./shared/types.ts";
import { loadNetConfig, admit, netPost, type NetConfig } from "./shared/net.ts";

const PORT = parseInt(process.env.CLAUDE_PEERS_PORT ?? "7899", 10);
const DB_PATH = process.env.CLAUDE_PEERS_DB ?? `${process.env.HOME}/.claude-peers.db`;

// --- Database setup ---

const db = new Database(DB_PATH);
db.run("PRAGMA journal_mode = WAL");
db.run("PRAGMA busy_timeout = 3000");

db.run(`
  CREATE TABLE IF NOT EXISTS peers (
    id TEXT PRIMARY KEY,
    pid INTEGER NOT NULL,
    cwd TEXT NOT NULL,
    git_root TEXT,
    tty TEXT,
    summary TEXT NOT NULL DEFAULT '',
    registered_at TEXT NOT NULL,
    last_seen TEXT NOT NULL
  )
`);

db.run(`
  CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    from_id TEXT NOT NULL,
    to_id TEXT NOT NULL,
    text TEXT NOT NULL,
    sent_at TEXT NOT NULL,
    delivered INTEGER NOT NULL DEFAULT 0,
    FOREIGN KEY (from_id) REFERENCES peers(id),
    FOREIGN KEY (to_id) REFERENCES peers(id)
  )
`);

// Additive migration: `seat` = the org seat a session was launched as (AUG_SEAT),
// so a router can address "the live cto session" without guessing from cwd.
if (!(db.query("PRAGMA table_info(peers)").all() as { name: string }[]).some((c) => c.name === "seat")) {
  db.run("ALTER TABLE peers ADD COLUMN seat TEXT");
}

// Network membership: 1 = this session joined the cross-machine network (/network).
if (!(db.query("PRAGMA table_info(peers)").all() as { name: string }[]).some((c) => c.name === "networked")) {
  db.run("ALTER TABLE peers ADD COLUMN networked INTEGER NOT NULL DEFAULT 0");
}
// Sender context for messages that arrive from another machine (the sender is not in `peers`).
if (!(db.query("PRAGMA table_info(messages)").all() as { name: string }[]).some((c) => c.name === "from_meta")) {
  db.run("ALTER TABLE messages ADD COLUMN from_meta TEXT");
}

// `session` = the Claude Code session id (CLAUDE_CODE_SESSION_ID). A session whose MCP server
// restarts (/mcp reconnect, a handoff to a background process) re-registers under the SAME
// peer id, keeping its network membership and unread messages.
if (!(db.query("PRAGMA table_info(peers)").all() as { name: string }[]).some((c) => c.name === "session")) {
  db.run("ALTER TABLE peers ADD COLUMN session TEXT");
}

// How long a session-keyed peer whose process died is kept (hidden) for its session to return.
const REJOIN_GRACE_MS = 10 * 60_000;

const pidAlive = (pid: number) => {
  try {
    process.kill(pid, 0); // signal 0 checks, never kills
    return true;
  } catch {
    return false;
  }
};

// true = live. A dead peer is hidden while its session may still come back, else removed
// with its unread messages.
const HEARTBEAT_LIVE_MS = 45_000;   // 3 missed heartbeats (servers beat every 15s)
function reap(p: { id: string; pid: number; session?: string | null; last_seen: string }): boolean {
  // pid 0 = a sandboxed session (own PID namespace, its pid is meaningless here): alive while it beats
  if (p.pid === 0) { if (Date.now() - Date.parse(p.last_seen) < HEARTBEAT_LIVE_MS) return true; }
  else if (pidAlive(p.pid)) return true;
  if (p.session && Date.now() - Date.parse(p.last_seen) < REJOIN_GRACE_MS) return false;
  db.run("DELETE FROM peers WHERE id = ?", [p.id]);
  db.run("DELETE FROM messages WHERE to_id = ? AND delivered = 0", [p.id]);
  return false;
}

// Clean up stale peers (PIDs that no longer exist) on startup
function cleanStalePeers() {
  for (const peer of db.query("SELECT id, pid, session, last_seen FROM peers").all() as Peer[]) reap(peer);
}

cleanStalePeers();

// Periodically clean stale peers (every 30s)
setInterval(cleanStalePeers, 30_000);

// --- Prepared statements ---

const insertPeer = db.prepare(`
  INSERT INTO peers (id, pid, cwd, git_root, tty, summary, seat, registered_at, last_seen)
  VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
`);

const updateLastSeen = db.prepare(`
  UPDATE peers SET last_seen = ? WHERE id = ?
`);

const updateSummary = db.prepare(`
  UPDATE peers SET summary = ? WHERE id = ?
`);

const deletePeer = db.prepare(`
  DELETE FROM peers WHERE id = ?
`);

const selectAllPeers = db.prepare(`
  SELECT * FROM peers
`);

const selectPeersByDirectory = db.prepare(`
  SELECT * FROM peers WHERE cwd = ?
`);

const selectPeersByGitRoot = db.prepare(`
  SELECT * FROM peers WHERE git_root = ?
`);

const insertMessage = db.prepare(`
  INSERT INTO messages (from_id, to_id, text, sent_at, delivered)
  VALUES (?, ?, ?, ?, 0)
`);

const insertRemoteMessage = db.prepare(`
  INSERT INTO messages (from_id, to_id, text, sent_at, delivered, from_meta)
  VALUES (?, ?, ?, ?, 0, ?)
`);

const setNetworked = db.prepare(`
  UPDATE peers SET networked = ? WHERE id = ?
`);

const selectNetworked = db.prepare(`
  SELECT * FROM peers WHERE networked = 1
`);

const selectUndelivered = db.prepare(`
  SELECT * FROM messages WHERE to_id = ? AND delivered = 0 ORDER BY sent_at ASC
`);

const markDelivered = db.prepare(`
  UPDATE messages SET delivered = 1 WHERE id = ?
`);

// H1 (ack-on-read): /peek-messages reads undelivered WITHOUT consuming, so the
// server's auto-poll loop can surface a wake-notification without marking the
// message delivered. The message is only consumed when the agent explicitly
// reads it (check_messages -> /ack-messages). This stops idle/busy seats from
// silently losing messages: an unread message stays delivered=0 and re-surfaces
// on the seat's next activity / session restart.
const markDeliveredForPeer = db.prepare(`
  UPDATE messages SET delivered = 1 WHERE id = ? AND to_id = ?
`);

// --- Generate peer ID ---

function generateId(): string {
  const chars = "abcdefghijklmnopqrstuvwxyz0123456789";
  let id = "";
  for (let i = 0; i < 8; i++) {
    id += chars[Math.floor(Math.random() * chars.length)];
  }
  return id;
}

// --- Request handlers ---

function handleRegister(body: RegisterRequest): RegisterResponse {
  const now = new Date().toISOString();

  // Same Claude session coming back (new MCP server process): keep its id, membership, inbox.
  if (body.session) {
    const prev = db.query("SELECT id FROM peers WHERE session = ?").get(body.session) as { id: string } | null;
    if (prev) {
      if (body.pid) db.run("DELETE FROM peers WHERE pid = ? AND id != ?", [body.pid, prev.id]);   // pid 0 = sandboxed, shared by many
      db.run(
        `UPDATE peers SET pid = ?, cwd = ?, git_root = ?, tty = ?, seat = ?, last_seen = ?,
           summary = CASE WHEN ? != '' THEN ? ELSE summary END WHERE id = ?`,
        [body.pid, body.cwd, body.git_root, body.tty, body.seat ?? null, now, body.summary, body.summary, prev.id],
      );
      if (NET?.auto_join) setNetworked.run(1, prev.id);
      return { id: prev.id };
    }
  }

  const id = generateId();

  // Remove any existing registration for this PID (re-registration)
  const existing = body.pid ? (db.query("SELECT id FROM peers WHERE pid = ?").get(body.pid) as { id: string } | null) : null;
  if (existing) {
    deletePeer.run(existing.id);
  }

  insertPeer.run(id, body.pid, body.cwd, body.git_root, body.tty, body.summary, body.seat ?? null, now, now);
  if (body.session) db.run("UPDATE peers SET session = ? WHERE id = ?", [body.session, id]);
  // "auto_join": true in ~/.claude-peers-net.json = every session joins at start, no /network needed
  if (NET?.auto_join) setNetworked.run(1, id);
  return { id };
}

function handleHeartbeat(body: HeartbeatRequest): void {
  updateLastSeen.run(new Date().toISOString(), body.id);
}

function handleSetSummary(body: SetSummaryRequest): void {
  updateSummary.run(body.summary, body.id);
}

const alive = (p: Peer) => reap(p);

const isNetworked = (id: string | undefined | null) =>
  !!id && !!(db.query("SELECT 1 FROM peers WHERE id = ? AND networked = 1").get(id));

// The networked sessions of THIS machine, as another machine sees them.
function localNetworkPeers(): Peer[] {
  return (selectNetworked.all() as Peer[]).filter(alive).map((p) => ({
    id: p.id, pid: 0, cwd: p.cwd, git_root: p.git_root, tty: null, summary: p.summary,
    seat: p.seat ?? null, registered_at: p.registered_at, last_seen: p.last_seen,
    networked: true, host: NET!.self,
  }));
}

// scope "network": every networked session on every host, ids of remote ones as `id@host`.
// Only a networked requester may look.
async function handleListNetwork(body: ListPeersRequest): Promise<Peer[] | { error: string }> {
  if (!NET) return { error: "network is not configured on this machine (~/.claude-peers-net.json)" };
  if (!isNetworked(body.exclude_id)) return { error: "this session is not on the network — run /network join first" };
  const out: Peer[] = localNetworkPeers().filter((p) => p.id !== body.exclude_id);
  await Promise.all(
    Object.keys(NET.hosts).map(async (host) => {
      try {
        const r = await netPost<{ peers: Peer[] }>(NET!, host, "/net/peers", {});
        for (const p of r.peers) out.push({ ...p, id: `${p.id}@${host}`, host });
      } catch (e) {
        out.push({
          id: `(unreachable)@${host}`, pid: 0, cwd: "", git_root: null, tty: null,
          summary: `host unreachable: ${e instanceof Error ? e.message : String(e)}`,
          registered_at: "", last_seen: "", host,
        });
      }
    }),
  );
  return out;
}

function handleListPeers(body: ListPeersRequest): Peer[] {
  let peers: Peer[];

  switch (body.scope) {
    case "machine":
      peers = selectAllPeers.all() as Peer[];
      break;
    case "directory":
      peers = selectPeersByDirectory.all(body.cwd) as Peer[];
      break;
    case "repo":
      if (body.git_root) {
        peers = selectPeersByGitRoot.all(body.git_root) as Peer[];
      } else {
        // No git root, fall back to directory
        peers = selectPeersByDirectory.all(body.cwd) as Peer[];
      }
      break;
    default:
      peers = selectAllPeers.all() as Peer[];
  }

  // Exclude the requesting peer
  if (body.exclude_id) {
    peers = peers.filter((p) => p.id !== body.exclude_id);
  }

  // Verify each peer's process is still alive
  return peers.filter(alive);
}

async function handleSendMessage(body: SendMessageRequest): Promise<{ ok: boolean; error?: string }> {
  // `id@host` = a session on another machine: both ends must be on the network.
  const at = body.to_id.lastIndexOf("@");
  if (at > 0) {
    if (!NET) return { ok: false, error: "network is not configured on this machine" };
    if (!isNetworked(body.from_id)) return { ok: false, error: "this session is not on the network — run /network join first" };
    const to = body.to_id.slice(0, at);
    const host = body.to_id.slice(at + 1).toLowerCase();
    const me = db.query("SELECT * FROM peers WHERE id = ?").get(body.from_id) as Peer;
    try {
      return await netPost<{ ok: boolean; error?: string }>(NET, host, "/net/deliver", {
        from_id: body.from_id,
        to_id: to,
        text: body.text,
        from_meta: { summary: me.summary, cwd: me.cwd, seat: me.seat ?? null },
      });
    } catch (e) {
      return { ok: false, error: e instanceof Error ? e.message : String(e) };
    }
  }

  // Verify target exists
  const target = db.query("SELECT id FROM peers WHERE id = ?").get(body.to_id) as { id: string } | null;
  if (!target) {
    return { ok: false, error: `Peer ${body.to_id} not found` };
  }

  insertMessage.run(body.from_id, body.to_id, body.text, new Date().toISOString());
  return { ok: true };
}

function handlePollMessages(body: PollMessagesRequest): PollMessagesResponse {
  const messages = selectUndelivered.all(body.id) as Message[];

  // Mark them as delivered
  for (const msg of messages) {
    markDelivered.run(msg.id);
  }

  return { messages };
}

// H1: non-consuming read. Returns undelivered messages but does NOT mark them
// delivered — used by the auto-poll loop to push wake-notifications.
function handlePeekMessages(body: PollMessagesRequest): PollMessagesResponse {
  const messages = selectUndelivered.all(body.id) as Message[];
  return { messages };
}

// H1: explicit ack. The agent has actually read these message ids — consume
// them. Scoped to the requesting peer so a peer can only ack its own mail.
function handleAckMessages(body: { id: string; message_ids: number[] }): { ok: boolean } {
  for (const mid of body.message_ids ?? []) {
    markDeliveredForPeer.run(mid, body.id);
  }
  return { ok: true };
}

function handleUnregister(body: { id: string }): void {
  // A session-keyed peer stays (hidden once its process is gone) so the same session can
  // re-register into it; reap() removes it after REJOIN_GRACE_MS.
  db.run("DELETE FROM peers WHERE id = ? AND session IS NULL", [body.id]);
}

function handleSetNetwork(body: { id: string; on: boolean }): { ok: boolean; networked?: boolean; host?: string; error?: string } {
  if (!NET) return { ok: false, error: "network is not configured on this machine (~/.claude-peers-net.json)" };
  const peer = db.query("SELECT id FROM peers WHERE id = ?").get(body.id);
  if (!peer) return { ok: false, error: `peer ${body.id} not registered` };
  setNetworked.run(body.on ? 1 : 0, body.id);
  return { ok: true, networked: !!body.on, host: NET.self };
}

// --- Network listener (tailnet IP only; see shared/net.ts) ---

let NET: NetConfig | null = null;
try {
  NET = loadNetConfig();
  if (NET?.auto_join) db.run("UPDATE peers SET networked = 1");   // sessions already registered join too
} catch (e) {
  console.error(`[claude-peers broker] network disabled: ${e instanceof Error ? e.message : String(e)}`);
}

if (NET) {
  const net = NET;
  let server: ReturnType<typeof Bun.serve> | null = null;
  try {
  server = Bun.serve({
    port: net.port,
    hostname: net.bind,
    async fetch(req, srv) {
      const caller = admit(net, srv.requestIP(req)?.address, req.headers.get("x-peers-key"));
      if (!caller) return Response.json({ error: "forbidden" }, { status: 403 });
      if (req.method !== "POST") return Response.json({ error: "not found" }, { status: 404 });
      const path = new URL(req.url).pathname;
      try {
        if (path === "/net/peers") return Response.json({ peers: localNetworkPeers() });
        if (path === "/net/deliver") {
          const b = (await req.json()) as { from_id: string; to_id: string; text: string; from_meta?: object };
          if (typeof b.text !== "string" || !b.text || typeof b.to_id !== "string" || typeof b.from_id !== "string") {
            return Response.json({ ok: false, error: "bad request" }, { status: 400 });
          }
          if (b.text.length > 64_000) return Response.json({ ok: false, error: "message too large" }, { status: 413 });
          let to = b.to_id;
          if (!isNetworked(to)) {
            // Not a joined session id: try it as a seat name (gamedev-pm@mohit-ws).
            const bySeat = (db.query("SELECT * FROM peers WHERE networked = 1 AND seat = ?").all(to) as Peer[]).filter(alive);
            if (bySeat.length > 1) return Response.json({ ok: false, error: `${bySeat.length} joined sessions at ${net.self} have seat ${to}; use an id: ${bySeat.map((p) => p.id).join(", ")}` });
            if (bySeat.length === 0) return Response.json({ ok: false, error: `${to} is not on the network at ${net.self} (no joined session with that id or seat)` });
            to = bySeat[0].id;
          }
          const meta = { ...(b.from_meta ?? {}), host: caller };
          insertRemoteMessage.run(`${b.from_id}@${caller}`, to, b.text, new Date().toISOString(), JSON.stringify(meta));
          return Response.json({ ok: true });
        }
        return Response.json({ error: "not found" }, { status: 404 });
      } catch (e) {
        return Response.json({ error: e instanceof Error ? e.message : String(e) }, { status: 500 });
      }
    },
  });
  console.error(`[claude-peers broker] network listener on ${net.bind}:${server.port} as ${net.self} (hosts: ${Object.keys(net.hosts).join(", ")})`);
  } catch (e) {
    // e.g. the port is held by another broker: stay a local-only broker rather than die.
    NET = null;
    console.error(`[claude-peers broker] network disabled: cannot listen on ${net.bind}:${net.port}: ${e instanceof Error ? e.message : String(e)}`);
  }
}

// --- HTTP Server ---

Bun.serve({
  port: PORT,
  hostname: "127.0.0.1",
  async fetch(req) {
    const url = new URL(req.url);
    const path = url.pathname;

    if (req.method !== "POST") {
      if (path === "/health") {
        return Response.json({ status: "ok", peers: (selectAllPeers.all() as Peer[]).length });
      }
      return new Response("claude-peers broker", { status: 200 });
    }

    try {
      const body = await req.json();

      switch (path) {
        case "/register":
          return Response.json(handleRegister(body as RegisterRequest));
        case "/heartbeat":
          handleHeartbeat(body as HeartbeatRequest);
          return Response.json({ ok: true });
        case "/set-summary":
          handleSetSummary(body as SetSummaryRequest);
          return Response.json({ ok: true });
        case "/list-peers": {
          const b = body as ListPeersRequest;
          if (b.scope === "network") {
            const r = await handleListNetwork(b);
            return Array.isArray(r) ? Response.json(r) : Response.json(r, { status: 400 });
          }
          return Response.json(handleListPeers(b));
        }
        case "/send-message":
          return Response.json(await handleSendMessage(body as SendMessageRequest));
        case "/set-network":
          return Response.json(handleSetNetwork(body as { id: string; on: boolean }));
        case "/poll-messages":
          return Response.json(handlePollMessages(body as PollMessagesRequest));
        case "/peek-messages":
          return Response.json(handlePeekMessages(body as PollMessagesRequest));
        case "/ack-messages":
          return Response.json(handleAckMessages(body as { id: string; message_ids: number[] }));
        case "/unregister":
          handleUnregister(body as { id: string });
          return Response.json({ ok: true });
        default:
          return Response.json({ error: "not found" }, { status: 404 });
      }
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e);
      return Response.json({ error: msg }, { status: 500 });
    }
  },
});

console.error(`[claude-peers broker] listening on 127.0.0.1:${PORT} (db: ${DB_PATH})`);
