import path from 'node:path';
import { run } from './slurm.ts';

/* The threads: Claude Code and Codex sessions cmux knows about, by workspace. `cmux sessions list` reads
   cmux's session files and needs no socket, which matters because cmux only lets processes it
   started use the socket, and the poller runs under launchd. The panel itself looks up live
   titles and hides closed workspaces. */

export interface Thread {
  workspaceId: string;
  title: string;
  surfaceId: string | null;
  transcripts: string[];
  /** Transcript → the terminal its session last ran in: a workspace can hold several agents. */
  surfaces: Record<string, string | null>;
}

interface Session {
  agent?: string;
  workspace_id?: string;
  surface_id?: string;
  transcript_path?: string | null;
  cwd?: string;
  updated_at_unix?: number;
}

// The agents whose transcripts transcripts.ts can read.
const AGENTS = new Set(['claude', 'codex']);

export function threadsFromSessions(sessions: Session[]): Thread[] {
  const threads = new Map<string, Thread & { at: number }>();
  const seen = new Map<string, number>();
  for (const s of sessions) {
    if (!s.workspace_id || !s.transcript_path || (s.agent && !AGENTS.has(s.agent))) continue;
    const id = s.workspace_id.toUpperCase();
    const t = threads.get(id) ?? { workspaceId: id, title: '', surfaceId: null, transcripts: [], surfaces: {}, at: -1 };
    if (!t.transcripts.includes(s.transcript_path)) t.transcripts.push(s.transcript_path);
    const key = `${id}|${s.transcript_path}`;
    if ((s.updated_at_unix ?? 0) >= (seen.get(key) ?? -1)) {
      seen.set(key, s.updated_at_unix ?? 0);
      t.surfaces[s.transcript_path] = s.surface_id?.toUpperCase() ?? null;
    }
    // The most recently active session names the thread and is the one to focus.
    if ((s.updated_at_unix ?? 0) >= t.at) {
      t.at = s.updated_at_unix ?? 0;
      t.surfaceId = s.surface_id?.toUpperCase() ?? null;
      t.title = s.cwd ? path.basename(s.cwd) : 'thread';
    }
    threads.set(id, t);
  }
  return [...threads.values()].map(({ at: _at, ...t }) => t);
}

export async function openThreads(bin: string): Promise<Thread[]> {
  const r = await run([bin, 'sessions', 'list', '--json'], 15_000);
  if (!r.ok) throw new Error(`cmux sessions list: ${r.err.trim().split('\n').pop()}`);
  return threadsFromSessions((JSON.parse(r.out) as { sessions?: Session[] }).sessions ?? []);
}
