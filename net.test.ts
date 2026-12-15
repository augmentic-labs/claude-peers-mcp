import { test, expect, afterAll, beforeAll } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { admit, type NetConfig } from "./shared/net.ts";

// Two throwaway brokers ("a" and "b") on loopback, each with its own db, local port and
// network port — never the live broker on 7899. static_ips stands in for tailscale whois.
const dir = mkdtempSync(join(tmpdir(), "peers-net-test-"));
const base = 19000 + Math.floor(Math.random() * 1000);
const KEY = "k".repeat(64);
const node = (self: string, other: string, port: number, netPort: number, otherNet: number) => {
  const cfg = join(dir, `${self}.json`);
  writeFileSync(cfg, JSON.stringify({
    key: KEY, port: netPort, self, bind: "127.0.0.1",
    hosts: { [other]: `http://127.0.0.1:${otherNet}` },
    static_ips: { "127.0.0.1": other },
  }));
  const proc = Bun.spawn(["bun", join(import.meta.dir, "broker.ts")], {
    env: { ...process.env, CLAUDE_PEERS_PORT: String(port), CLAUDE_PEERS_DB: join(dir, `${self}.db`), CLAUDE_PEERS_NET_CONFIG: cfg },
    stdio: ["ignore", "ignore", "ignore"],
  });
  return { port, netPort, proc };
};
const A = node("a", "b", base, base + 1, base + 3);
const B = node("b", "a", base + 2, base + 3, base + 1);
afterAll(() => { A.proc.kill(); B.proc.kill(); rmSync(dir, { recursive: true, force: true }); });

const post = async (port: number, path: string, body: unknown) =>
  (await fetch(`http://127.0.0.1:${port}${path}`, { method: "POST", body: JSON.stringify(body) })).json();

let a1 = "", a2 = "", b1 = "";
beforeAll(async () => {
  for (const port of [A.port, B.port, A.netPort, B.netPort]) {
    for (let i = 0; ; i++) {
      try { await fetch(`http://127.0.0.1:${port}/health`); break; } catch {}
      if (i > 60) throw new Error(`port ${port} never came up`);
      await Bun.sleep(100);
    }
  }
  // peers need a live pid: the test runner and the brokers themselves
  a1 = (await post(A.port, "/register", { pid: process.pid, cwd: "/a1", git_root: null, tty: null, summary: "a1 work", seat: "cto" })).id;
  a2 = (await post(A.port, "/register", { pid: A.proc.pid, cwd: "/a2", git_root: null, tty: null, summary: "" })).id;
  b1 = (await post(B.port, "/register", { pid: B.proc.pid, cwd: "/b1", git_root: null, tty: null, summary: "b1 work" })).id;
});

test("a session that has not joined can neither list nor send off-machine", async () => {
  const l = await fetch(`http://127.0.0.1:${A.port}/list-peers`, { method: "POST", body: JSON.stringify({ scope: "network", cwd: "/", git_root: null, exclude_id: a1 }) });
  expect(l.status).toBe(400);
  expect((await l.json()).error).toContain("not on the network");
  const s = await post(A.port, "/send-message", { from_id: a1, to_id: `${b1}@b`, text: "hi" });
  expect(s.ok).toBe(false);
  expect(s.error).toContain("not on the network");
});

test("a joined sender cannot reach a session that has not joined", async () => {
  expect((await post(A.port, "/set-network", { id: a1, on: true })).networked).toBe(true);
  const s = await post(A.port, "/send-message", { from_id: a1, to_id: `${b1}@b`, text: "hi" });
  expect(s.ok).toBe(false);
  expect(s.error).toContain("not on the network at b");
});

test("joined sessions see each other across machines; non-joined stay hidden", async () => {
  await post(B.port, "/set-network", { id: b1, on: true });
  const peers = await post(A.port, "/list-peers", { scope: "network", cwd: "/", git_root: null, exclude_id: a1 });
  const ids = peers.map((p: any) => p.id);
  expect(ids).toContain(`${b1}@b`);
  expect(ids).not.toContain(a2);
  expect(ids).not.toContain(a1);
  const remote = peers.find((p: any) => p.id === `${b1}@b`);
  expect(remote.host).toBe("b");
  expect(remote.pid).toBe(0); // pids never leave the machine
});

test("a message crosses, carries the sender's host, and the reply comes back", async () => {
  expect((await post(A.port, "/send-message", { from_id: a1, to_id: `${b1}@b`, text: "ping from a" })).ok).toBe(true);
  const got = await post(B.port, "/peek-messages", { id: b1 });
  const m = got.messages.find((x: any) => x.text === "ping from a");
  expect(m.from_id).toBe(`${a1}@a`);
  expect(JSON.parse(m.from_meta)).toMatchObject({ host: "a", cwd: "/a1", seat: "cto" });
  expect((await post(B.port, "/send-message", { from_id: b1, to_id: m.from_id, text: "pong from b" })).ok).toBe(true);
  const back = await post(A.port, "/peek-messages", { id: a1 });
  expect(back.messages.some((x: any) => x.text === "pong from b" && x.from_id === `${b1}@b`)).toBe(true);
});

test("the network listener refuses a wrong key", async () => {
  const r = await fetch(`http://127.0.0.1:${B.netPort}/net/peers`, { method: "POST", headers: { "x-peers-key": "x".repeat(64) }, body: "{}" });
  expect(r.status).toBe(403);
  const none = await fetch(`http://127.0.0.1:${B.netPort}/net/deliver`, { method: "POST", body: JSON.stringify({ from_id: "z", to_id: b1, text: "sneak" }) });
  expect(none.status).toBe(403);
});

test("the network listener serves nothing of the local API", async () => {
  const r = await fetch(`http://127.0.0.1:${B.netPort}/register`, { method: "POST", headers: { "x-peers-key": KEY }, body: "{}" });
  expect(r.status).toBe(404);
});

test("after leave, the session is unreachable from other machines", async () => {
  await post(A.port, "/set-network", { id: a1, on: false });
  const s = await post(B.port, "/send-message", { from_id: b1, to_id: `${a1}@a`, text: "still there?" });
  expect(s.ok).toBe(false);
  expect(s.error).toContain("not on the network at a");
});

test("local messaging is unchanged for sessions off the network", async () => {
  expect((await post(A.port, "/send-message", { from_id: a2, to_id: a1, text: "local" })).ok).toBe(true);
});

test("admit: key AND an allowlisted host are both required", () => {
  const cfg: NetConfig = { key: KEY, port: 1, self: "a", bind: "x", hosts: { b: "http://b" }, static_ips: { "10.0.0.2": "b", "10.0.0.9": "phone" } };
  expect(admit(cfg, "10.0.0.2", KEY)).toBe("b");
  expect(admit(cfg, "::ffff:10.0.0.2", KEY)).toBe("b");
  expect(admit(cfg, "10.0.0.2", "wrong")).toBeNull();
  expect(admit(cfg, "10.0.0.9", KEY)).toBeNull(); // on the tailnet, not a configured host
  expect(admit(cfg, undefined, KEY)).toBeNull();
});

test("a joined session on another machine can be addressed by seat name", async () => {
  await post(A.port, "/set-network", { id: a1, on: true }); // a1 has seat "cto"
  expect((await post(B.port, "/send-message", { from_id: b1, to_id: "cto@a", text: "by seat" })).ok).toBe(true);
  const got = await post(A.port, "/peek-messages", { id: a1 });
  expect(got.messages.some((m: any) => m.text === "by seat")).toBe(true);
  const miss = await post(B.port, "/send-message", { from_id: b1, to_id: "nobody@a", text: "x" });
  expect(miss.error).toContain("nobody is not on the network at a");
});

test("a session that re-registers (MCP restart) keeps its id, membership and unread mail", async () => {
  const gone = Bun.spawn(["true"]); await gone.exited; // a pid that is now dead
  const first = await post(A.port, "/register", { pid: gone.pid, cwd: "/s", git_root: null, tty: null, summary: "s", session: "sess-1" });
  await post(A.port, "/set-network", { id: first.id, on: true });
  await post(A.port, "/send-message", { from_id: a2, to_id: first.id, text: "while you were away" });
  // its old process is dead: hidden from listings, but not deleted
  const listed = await post(A.port, "/list-peers", { scope: "machine", cwd: "/", git_root: null });
  expect(listed.some((p: any) => p.id === first.id)).toBe(false);
  await post(A.port, "/unregister", { id: first.id }); // the old server's shutdown
  const again = await post(A.port, "/register", { pid: A.proc.pid, cwd: "/s", git_root: null, tty: null, summary: "", session: "sess-1" });
  expect(again.id).toBe(first.id);
  const inbox = await post(A.port, "/peek-messages", { id: again.id });
  expect(inbox.messages.some((m: any) => m.text === "while you were away")).toBe(true);
  const fromB = await post(B.port, "/send-message", { from_id: b1, to_id: `${again.id}@a`, text: "still networked" });
  expect(fromB.ok).toBe(true);
});
