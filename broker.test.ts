import { test, expect, afterAll } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

// Runs a throwaway broker (own port + db) — never the live one on 7899.
const dir = mkdtempSync(join(tmpdir(), "peers-test-"));
const DB = join(dir, "peers.db");
const PORT = 17000 + Math.floor(Math.random() * 2000);

// Pre-create an OLD-schema db (no seat column) to prove the migration is additive.
const old = new Database(DB);
old.run(`CREATE TABLE peers (id TEXT PRIMARY KEY, pid INTEGER NOT NULL, cwd TEXT NOT NULL,
  git_root TEXT, tty TEXT, summary TEXT NOT NULL DEFAULT '', registered_at TEXT NOT NULL, last_seen TEXT NOT NULL)`);
old.close();

const broker = Bun.spawn(["bun", join(import.meta.dir, "broker.ts")], {
  env: { ...process.env, CLAUDE_PEERS_PORT: String(PORT), CLAUDE_PEERS_DB: DB, CLAUDE_PEERS_NET_CONFIG: join(dir, "no-network.json") },
  stdio: ["ignore", "ignore", "ignore"],
});
afterAll(() => { broker.kill(); rmSync(dir, { recursive: true, force: true }); });

const post = async (path: string, body: unknown) =>
  (await fetch(`http://127.0.0.1:${PORT}${path}`, { method: "POST", body: JSON.stringify(body) })).json();

async function up() {
  for (let i = 0; i < 50; i++) {
    try { if ((await fetch(`http://127.0.0.1:${PORT}/health`)).ok) return; } catch {}
    await Bun.sleep(100);
  }
  throw new Error("broker did not start");
}

test("seat tag round-trips through register → list-peers (old db migrated)", async () => {
  await up();
  const tagged = await post("/register", { pid: process.pid, cwd: "/x", git_root: null, tty: "ttys001", summary: "", seat: "cto" });
  const peers = await post("/list-peers", { scope: "machine", cwd: "/", git_root: null });
  const me = peers.find((p: any) => p.id === tagged.id);
  expect(me.seat).toBe("cto");
});

test("untagged register (older server) stores seat = null", async () => {
  const r = await post("/register", { pid: broker.pid, cwd: "/y", git_root: null, tty: null, summary: "" });
  const peers = await post("/list-peers", { scope: "machine", cwd: "/", git_root: null });
  expect(peers.find((p: any) => p.id === r.id).seat).toBeNull();
});
