import fs from 'node:fs';
import path from 'node:path';
import { CONFIG_DIR } from './config.ts';
import type { SaidEta } from './eta.ts';

/* The jobs ledger: one JSON line per cbatch, ccancel or ccontrol call that submitted, described,
   re-timed or cancelled jobs (src/cli.ts). It is the only record of which thread a job belongs to and what it is for; the
   poller folds it into one entry per job. */

export const LEDGER_FILE = path.join(CONFIG_DIR, 'jobs.jsonl');

export interface LedgerEvent {
  /** Epoch seconds. */
  t: number;
  op: 'submit' | 'set' | 'cancel';
  cluster: string;
  ids: string[];
  /** cmux workspace and terminal that ran the command; null outside cmux. */
  ws: string | null;
  surface: string | null;
  cwd: string;
  name?: string;
  desc?: string;
  eta?: Omit<SaidEta, 'at'>;
}

/* One job as the ledger knows it. */
export interface Submission {
  jobId: string;
  cluster: string;
  /** When it was first recorded, epoch seconds. */
  at: number;
  /** Workspace of the thread that recorded it first. */
  ws: string | null;
  surfaceId: string | null;
  cwd: string;
  name: string;
  description: string;
  eta: SaidEta | null;
  cancelledAt: number | null;
  /** Not recorded: a job waiting on a recorded one, or one only the cluster's list has. */
  how?: 'dependency' | 'none';
}

export function appendLedger(e: LedgerEvent, file = LEDGER_FILE): void {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  // One short write per line: O_APPEND keeps concurrent writers' lines whole.
  fs.appendFileSync(file, JSON.stringify(e) + '\n');
}

export function readLedger(file = LEDGER_FILE): LedgerEvent[] {
  let text: string;
  try {
    text = fs.readFileSync(file, 'utf8');
  } catch {
    return [];
  }
  const out: LedgerEvent[] = [];
  for (const line of text.split('\n')) {
    if (!line.trim()) continue;
    try {
      const e = JSON.parse(line) as LedgerEvent;
      if (e && typeof e.t === 'number' && Array.isArray(e.ids) && e.cluster) out.push(e);
    } catch {
      // a torn line
    }
  }
  return out;
}

export const jobKey = (cluster: string, id: string) => `${cluster}#${id}`;

/* One entry per job, by `cluster#id`. The thread that recorded a job first owns it; a later `set`
   from any thread changes what it is for and its ETA. */
export function foldLedger(events: LedgerEvent[], since = 0): Map<string, Submission> {
  const jobs = new Map<string, Submission>();
  for (const e of [...events].sort((a, b) => a.t - b.t)) {
    for (const id of e.ids) {
      const key = jobKey(e.cluster, id);
      let s = jobs.get(key);
      if (!s) {
        if (e.op === 'cancel') continue;
        s = { jobId: id, cluster: e.cluster, at: e.t, ws: e.ws, surfaceId: e.surface, cwd: e.cwd, name: '', description: '', eta: null, cancelledAt: null };
        jobs.set(key, s);
      }
      if (e.name) s.name = e.name;
      if (e.desc) s.description = e.desc;
      if (e.eta && (e.eta.run !== undefined || e.eta.done !== undefined)) s.eta = { at: e.t, ...e.eta };
      if (e.op === 'cancel') s.cancelledAt = e.t;
    }
  }
  for (const [k, s] of jobs) if (s.at < since) jobs.delete(k);
  return jobs;
}
