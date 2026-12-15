// Unique ID for each Claude Code instance (generated on registration)
export type PeerId = string;

export interface Peer {
  id: PeerId;
  pid: number;
  cwd: string;
  git_root: string | null;
  tty: string | null;
  summary: string;
  // Org seat name (AUG_SEAT, set by the seat launcher) — null for untagged sessions.
  seat?: string | null;
  registered_at: string; // ISO timestamp
  last_seen: string; // ISO timestamp
  session?: string | null;
  // Joined the cross-machine network (/network join).
  networked?: boolean | number;
  // Set on peers listed with scope "network": the tailnet host the session runs on.
  host?: string;
}

export interface Message {
  id: number;
  from_id: PeerId;
  to_id: PeerId;
  text: string;
  sent_at: string; // ISO timestamp
  delivered: boolean;
  // JSON {summary, cwd, seat, host} — set when the sender is on another machine.
  from_meta?: string | null;
}

// --- Broker API types ---

export interface RegisterRequest {
  pid: number;
  cwd: string;
  git_root: string | null;
  tty: string | null;
  summary: string;
  seat?: string | null;
  // Claude Code session id: a re-registration from the same session keeps its peer id.
  session?: string | null;
}

export interface RegisterResponse {
  id: PeerId;
}

export interface HeartbeatRequest {
  id: PeerId;
}

export interface SetSummaryRequest {
  id: PeerId;
  summary: string;
}

export interface ListPeersRequest {
  scope: "machine" | "directory" | "repo" | "network";
  // The requesting peer's context (used for filtering)
  cwd: string;
  git_root: string | null;
  exclude_id?: PeerId;
}

export interface SendMessageRequest {
  from_id: PeerId;
  to_id: PeerId;
  text: string;
}

export interface PollMessagesRequest {
  id: PeerId;
}

export interface PollMessagesResponse {
  messages: Message[];
}
