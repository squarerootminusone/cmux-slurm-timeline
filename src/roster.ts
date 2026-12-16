import { run, stateOf, withPooling } from './slurm.ts';
import type { JobState } from './types.ts';

/* Every job of yours on a cluster, from its own accounting. Those no thread recorded through
   cbatch (submitted around it, or before it existed) show under "Other jobs". */

export interface RosterJob {
  id: string;
  name: string;
  /** Epoch seconds. */
  submit: number;
  state: JobState;
  end: number | null;
  /** Where it was submitted from, and the sbatch command line. */
  wd: string;
  line: string;
}

export interface ClusterRoster {
  at: number;
  okAt: number | null;
  error: string | null;
  jobs: Record<string, RosterJob>;
}

export const ROSTER_SPLIT = '@@cmux-jobs-roster@@';

/** Jobs active at any time in the last `seconds` (submitted earlier and still queued or running, too). */
export function rosterQuery(seconds: number): string {
  return [
    'export SLURM_TIME_FORMAT=%s',
    `echo ${ROSTER_SPLIT}`,
    `sacct -X -n -P -u "$USER" -S now-${Math.max(60, Math.ceil(seconds))} -E now --format=JobID,JobName,Submit,State,End,WorkDir%400,SubmitLine%1500 2>/dev/null`,
  ].join('; ');
}

/** One per base id (array tasks folded in); the sbatch line last, as it may hold the delimiter. */
export function parseRoster(out: string): Map<string, RosterJob> {
  const jobs = new Map<string, RosterJob>();
  for (const line of (out.split(ROSTER_SPLIT)[1] ?? '').split('\n')) {
    const f = line.split('|');
    if (f.length < 7) continue;
    const [jid, name, submit, raw, end, wd] = f as [string, string, string, string, string, string];
    const id = jid.split(/[_.+]/)[0]!;
    if (!/^\d+$/.test(id) || !/^\d{9,}$/.test(submit)) continue;
    const state = stateOf(raw);
    const prev = jobs.get(id);
    // An array: live while any task is.
    if (prev && (prev.state === 'running' || prev.state === 'queued')) continue;
    jobs.set(id, { id, name, submit: +submit, state, end: /^\d{9,}$/.test(end) ? +end : null, wd, line: f.slice(6).join('|').slice(0, 600) });
  }
  return jobs;
}

export async function pollRoster(exec: string[], seconds: number): Promise<Map<string, RosterJob> | { error: string }> {
  const r = await run([...withPooling(exec), rosterQuery(seconds)], 20_000);
  if (!r.out.includes(ROSTER_SPLIT)) return { error: (r.err.trim().split('\n').pop() ?? 'no answer').slice(0, 160) };
  return parseRoster(r.out);
}
