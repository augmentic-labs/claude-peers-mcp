/**
 * Deliver a peer message into the Claude Code session that spawned this MCP server, through
 * the session's own messaging socket (CLAUDE_CODE_MESSAGING_SOCKET + _TOKEN, which Claude Code
 * hands to every child process). Unlike a channel notification this needs no CLI flag, so it
 * reaches sessions a channel can't: background (daemon) sessions, resumed or handed-off ones.
 *
 * The text is wrapped as a <cross-session-message>, so the session receives it the way it
 * receives a message from another local session: marked as NOT typed by the user, with the
 * harness's peer-trust rules (no escalation, no approvals) — never with user authority.
 */
import net from "node:net";
import type { Message } from "./types.ts";

const attr = (s: string, max = 120) => s.replace(/["<>\r\n]/g, " ").slice(0, max).trim();
const addr = (s: string) => s.replace(/[^A-Za-z0-9%:_/.\-]/g, "_");

export function claudePeerBody(msg: Message, fromSummary: string, fromCwd: string, fromHost: string, fromSeat: string): string {
  const where = [fromSeat && `seat ${fromSeat}`, fromHost && `on ${fromHost}`, fromCwd && `in ${fromCwd}`].filter(Boolean).join(", ");
  // Neutralise anything in the text that could close the wrapper early.
  const text = msg.text.replace(/<\/?cross-session-message/gi, (t) => t.replace("<", "‹"));
  return [
    `[claude-peers] message from ${msg.from_id}${where ? ` (${where})` : ""}${fromSummary ? ` — ${attr(fromSummary, 200)}` : ""}`,
    `Reply with the claude-peers send_message tool, to_id "${msg.from_id}" (not SendMessage), then call check_messages to acknowledge.`,
    "",
    text,
  ].join("\n");
}

export function claudeWrapper(msg: Message, body: string, fromHost: string, fromSeat: string): string {
  const from = addr(`claude-peers:${fromHost || "local"}/${msg.from_id.replace(/@.*/, "")}`);
  const name = attr(fromSeat ? `${fromSeat}${fromHost ? `@${fromHost}` : ""}` : msg.from_id);
  return `<cross-session-message from="${from}" from-name="${name}">\n${body}\n</cross-session-message>`;
}

/** Resolves once both frames are written and flushed; rejects on any socket error. */
export function injectIntoClaude(sock: string, token: string, content: string, timeoutMs = 3000): Promise<void> {
  return new Promise((resolve, reject) => {
    const c = net.createConnection(sock);
    const timer = setTimeout(() => { c.destroy(); reject(new Error("messaging socket timeout")); }, timeoutMs);
    c.on("error", (e) => { clearTimeout(timer); reject(e); });
    c.on("connect", () => {
      c.write(JSON.stringify({ type: "auth", token }) + "\n");
      c.write(JSON.stringify({ type: "user", message: { role: "user", content } }) + "\n", (err) => {
        // give the session a beat to read before we close our end
        setTimeout(() => { clearTimeout(timer); c.end(); err ? reject(err) : resolve(); }, 150);
      });
    });
  });
}
