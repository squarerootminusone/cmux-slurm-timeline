import { classify, type ClusterRule } from './config.ts';
import { run, stateOf, withPooling } from './slurm.ts';
import type { Cmd } from './transcripts.ts';
import type { JobState } from './types.ts';

/* Every job of yours on a cluster, from its own accounting, and which open thread each is from.
   Reading transcripts finds the ids a thread printed; jobs a thread submitted any other way (a wait
   loop, a chain on the cluster, a script of its own) would be missing. The cluster's record has the
   submit time, folder and sbatch line of each, which ties most of them to a thread
   (measured over a week, 1,181 jobs: docs in the commit that added this). */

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

// ---------------------------------------------------------------------------
// Attribution

export interface ThreadCmds {
  /** Each with the terminal of the agent that ran it, when known. */
  cmds: (Cmd & { surfaceId?: string | null })[];
  surfaceId: string | null;
}

export interface Attribution {
  /** Index into the threads passed in. */
  thread: number;
  how: 'time' | 'dependency' | 'script';
  /** What the thread said the command did (time), or the job it follows (dependency, script). */
  description?: string;
  surfaceId: string | null;
  /** The job it was tied to (dependency, script). */
  from?: string;
}

const SLACK = 2;
/* Same folder and script as the thread's last job there: that thread's, unless the last one is this
   old (another thread may have taken the script over). */
const LINEAGE_SECONDS = 2 * 86400;

const base = (p: string) => p.replace(/\/+$/, '').split('/').pop() ?? '';
export const scriptOf = (line: string): string | null => {
  const m = [...line.matchAll(/([^\s"';|&()]+\.(?:sbatch|slurm|sh|job))(?=[\s"';|&)]|$)/g)];
  return m.length ? base(m.at(-1)![1]!) : null;
};

/* Words of the job a command that submitted it would likely contain: its script, its name (and
   the name without a trailing seed or index: `capff_s0` is `capff $s`). */
function signs(j: RosterJob): string[] {
  const out = new Set<string>();
  const s = scriptOf(j.line);
  if (s) out.add(s);
  if (j.name.length >= 4) out.add(j.name);
  const stem = j.name.replace(/[_-]?(?:s|seed|r|n)?\d+$/i, '');
  if (stem.length >= 4) out.add(stem);
  return [...out];
}

// A script name anywhere (`$R/vs.sbatch`); a job name as a whole word (`capff`, not `capff2`).
const has = (text: string, word: string) =>
  word.includes('.') ? text.includes(word) : new RegExp(`(?<![\\w-])${word.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}(?![\\w-])`).test(text);

/* Could this command have sent a job to this cluster: it names this cluster, or names none and
   goes through ssh or a script (which may). A command that names only other clusters did not. */
function reaches(text: string, cluster: string, rules: ClusterRule[]): boolean {
  const named = rules.filter((r) => classify(text, [r]) === r.name).map((r) => r.name);
  return named.length ? named.includes(cluster) : /\bssh\b|\.sh\b/.test(text);
}

/* The scripts a command hands to sbatch by name; empty when it hands over a variable or stdin. */
const sbatched = (text: string) =>
  [...text.matchAll(/\bsbatch\b([^;&|\n]*)/g)].map((m) => scriptOf(m[1]!)).filter((s): s is string => !!s);

/**
 * Tie jobs no thread printed to the thread most likely to have submitted them, in submit order so
 * a chain follows its first link:
 *   1. it waits on a job a thread owns (`--dependency=afterok:N`): that thread's;
 *   2. a command of exactly one thread was running when it was submitted, and the command names
 *      the job (its script or name) or runs sbatch;
 *   3. same cluster, folder and script as a thread's job there in the two days before: probably
 *      that thread's.
 * `owned` maps `${cluster}#${id}` to a thread, for jobs a transcript printed.
 */
export function attribute(
  rosters: Record<string, Record<string, RosterJob>>,
  owned: Map<string, number>,
  threads: ThreadCmds[],
  rules: ClusterRule[],
): Map<string, Attribution> {
  const out = new Map<string, Attribution>();
  const ownerOf = (key: string): number | undefined => owned.get(key) ?? out.get(key)?.thread;
  const all = Object.entries(rosters).flatMap(([cluster, jobs]) => Object.values(jobs).map((j) => ({ cluster, j })));
  all.sort((a, b) => a.j.submit - b.j.submit);
  const last = new Map<string, { thread: number; id: string; at: number }>();
  for (const { cluster, j } of all) {
    const key = `${cluster}#${j.id}`;
    const script = scriptOf(j.line);
    const lineage = script ? `${cluster}#${j.wd}#${script}` : null;
    let who = ownerOf(key);
    if (who === undefined) {
      const a = tie(cluster, j);
      if (a) {
        out.set(key, a);
        who = a.thread;
      }
    }
    if (who !== undefined && lineage) last.set(lineage, { thread: who, id: j.id, at: j.submit });
  }
  return out;

  function tie(cluster: string, j: RosterJob): Attribution | null {
    for (const m of j.line.matchAll(/after\w*((?::\d+(?:\+\d+)?)+)/g))
      for (const dep of m[1]!.match(/\d+(?=\+|:|$)/g) ?? []) {
        const t = ownerOf(`${cluster}#${dep}`);
        if (t !== undefined) return { thread: t, how: 'dependency', from: dep, surfaceId: threads[t]?.surfaceId ?? null };
      }
    const words = signs(j);
    const named = new Map<number, ThreadCmds['cmds'][number]>();
    const submits = new Map<number, ThreadCmds['cmds'][number]>();
    threads.forEach((t, i) => {
      for (const c of t.cmds) {
        if (c.start - SLACK > j.submit || c.end + SLACK < j.submit || !reaches(c.text, cluster, rules)) continue;
        if (words.some((w) => has(c.text, w))) named.set(i, c);
        // Runs sbatch, but on what? Not on other scripts it names.
        else if (/\bsbatch\b/.test(c.text) && !sbatched(c.text).length) submits.set(i, c);
      }
    });
    const pick = named.size === 1 ? named : named.size === 0 && submits.size === 1 ? submits : null;
    if (pick) {
      const [[t, c]] = [...pick];
      return { thread: t, how: 'time', description: c.description, surfaceId: c.surfaceId ?? threads[t]?.surfaceId ?? null };
    }
    const script = scriptOf(j.line);
    const prev = script ? last.get(`${cluster}#${j.wd}#${script}`) : undefined;
    if (prev && j.submit - prev.at <= LINEAGE_SECONDS)
      return { thread: prev.thread, how: 'script', from: prev.id, surfaceId: threads[prev.thread]?.surfaceId ?? null };
    return null;
  }
}
