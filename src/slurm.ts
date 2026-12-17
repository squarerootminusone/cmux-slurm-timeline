import { execFile } from 'node:child_process';
import path from 'node:path';
import type { JobState } from './types.ts';
import { parseNodeSizes, parseUsage, SIZES_SPLIT, USAGE_DAYS, type UsageSpan } from './usage.ts';

/* Read-only Slurm queries: sacct for the ids we track, squeue for expected start times.
   Times come back as epoch seconds through SLURM_TIME_FORMAT=%s. */

export interface SlurmJob {
  id: string;
  name: string;
  state: JobState;
  raw: string;
  submit: number | null;
  start: number | null;
  end: number | null;
  limit: number | null;
  reason: string;
  /** Array tasks: how many there are, and how many are done. */
  tasks: number;
  tasksDone: number;
  /** GPUs held (or asked for, while pending); 0 for a CPU job. */
  gpus: number;
}

/* `billing=…,cpu=288,gres/gpu=4,mem=…,node=1` → 4. Typed entries (gres/gpu:gh200=4) repeat the
   total, so take the largest. */
export function gpusIn(tres: string): number {
  let n = 0;
  for (const m of tres.matchAll(/gres\/gpu(?::[\w-]+)?=(\d+)/g)) n = Math.max(n, +m[1]!);
  return n;
}

/* Slurm time limits: M, M:S, H:M:S, D-H, D-H:M, D-H:M:S. */
export function limitSeconds(s: string): number | null {
  const m = /^(?:(\d+)-)?([\d:]+)$/.exec(s.trim());
  if (!m) return null;
  const parts = m[2]!.split(':').map(Number);
  if (parts.some((p) => !Number.isFinite(p)) || parts.length > 3) return null;
  const days = m[1] !== undefined ? +m[1] * 86400 : 0;
  if (m[1] !== undefined) {
    const [h = 0, mi = 0, sec = 0] = parts;
    return days + h * 3600 + mi * 60 + sec;
  }
  if (parts.length === 3) return parts[0]! * 3600 + parts[1]! * 60 + parts[2]!;
  if (parts.length === 2) return parts[0]! * 60 + parts[1]!;
  return parts[0]! * 60;
}

const epoch = (s: string | undefined): number | null => {
  const n = Number(s);
  return s && /^\d{9,}$/.test(s.trim()) && n > 0 ? n : null;
};

export function stateOf(raw: string): JobState {
  const s = raw.split(' ')[0]!.toUpperCase();
  if (['RUNNING', 'COMPLETING', 'CONFIGURING', 'STAGE_OUT', 'SIGNALING', 'RESIZING'].includes(s)) return 'running';
  if (['PENDING', 'REQUEUED', 'REQUEUE_HOLD', 'REQUEUE_FED', 'SUSPENDED', 'RESV_DEL_HOLD'].includes(s)) return 'queued';
  if (s === 'COMPLETED') return 'done';
  return 'failed';
}

const RANK: Record<JobState, number> = { running: 3, queued: 2, failed: 1, done: 0 };

export const QUERY_SPLIT = '@@cmux-jobs-squeue@@';
export const USAGE_SPLIT = '@@cmux-jobs-usage@@';

export function remoteQuery(ids: string[]): string {
  const list = ids.join(',');
  return [
    'export SLURM_TIME_FORMAT=%s',
    `sacct -X -n -P -j ${list} --format=JobID,JobName,State,Submit,Start,End,Timelimit,Reason,AllocTRES,ReqTRES,NNodes,Partition 2>/dev/null`,
    `echo ${QUERY_SPLIT}`,
    `squeue -h -u "$USER" -o '%i|%j|%T|%V|%S|%e|%l|%r|%E' 2>/dev/null`,
    `echo ${USAGE_SPLIT}`,
    USAGE_QUERY,
  ].join('; ');
}

/* Every allocation of yours in the last USAGE_DAYS, for node-hours, then node sizes. Run by the job
   poll and by the queue probe, so node-hours stay current on a cluster with nothing live to poll. */
export const USAGE_QUERY = [
  `sacct -X -n -P -u "$USER" -S now-${USAGE_DAYS}days -E now --format=JobID,Start,End,NNodes,Partition,AllocTRES 2>/dev/null`,
  `echo ${SIZES_SPLIT}`,
  `sinfo -h -o '%P|%c|%G|%h' 2>/dev/null`,
].join('; ');

/* Parse both halves and fold array tasks into one job per base id. */
export function parseQuery(out: string, wanted: Set<string>): Map<string, SlurmJob> {
  const [acct = '', rest = ''] = out.split(QUERY_SPLIT);
  const queue = rest.split(USAGE_SPLIT)[0]!;
  const sizes = parseNodeSizes(out.split(SIZES_SPLIT)[1] ?? '');
  /* A job with no GPUs in its TRES (queued, or cancelled before it started, on a cluster where jobs
     don't ask for GPUs) on a whole-node GPU partition still gets every GPU of its nodes. */
  const wholeNodeGpus = (nodes: string, part: string): number => {
    const size = sizes.get(part.split(',')[0] ?? '');
    const n = Number(nodes);
    return size?.exclusive && size.gpus && Number.isFinite(n) && n > 0 ? n * size.gpus : 0;
  };
  const rows: { base: string; name: string; raw: string; submit: number | null; start: number | null; end: number | null; limit: number | null; reason: string; pendingArray: number; gpus: number }[] = [];
  for (const line of acct.split('\n')) {
    const f = line.trim().split('|');
    if (f.length < 8) continue;
    const [jid, name, raw, submit, start, end, limit, reason, alloc = '', req = '', nodes = '', part = ''] = f as string[] as [string, string, string, string, string, string, string, string, string?, string?, string?, string?];
    const base = jid.split(/[_.+]/)[0]!;
    if (!wanted.has(base)) continue;
    const arr = /_\[(\d+)-(\d+)(?:%\d+)?\]/.exec(jid);
    rows.push({
      base, name, raw, submit: epoch(submit), start: epoch(start), end: epoch(end), limit: limitSeconds(limit), reason,
      pendingArray: arr ? +arr[2]! - +arr[1]! + 1 : 0, gpus: gpusIn(alloc) || gpusIn(req) || wholeNodeGpus(nodes, part),
    });
  }
  // squeue knows expected start times for pending jobs; sacct does not.
  const expected = new Map<string, number>();
  for (const line of queue.split('\n')) {
    const f = line.trim().split('|');
    if (f.length < 8) continue;
    const base = f[0]!.split(/[_.+]/)[0]!;
    const st = epoch(f[4]);
    if (wanted.has(base) && st && stateOf(f[2]!) === 'queued') expected.set(base, Math.min(expected.get(base) ?? Infinity, st));
  }
  const jobs = new Map<string, SlurmJob>();
  for (const r of rows) {
    const state = stateOf(r.raw);
    const n = r.pendingArray || 1;
    const j = jobs.get(r.base);
    if (!j) {
      jobs.set(r.base, {
        id: r.base, name: r.name, state, raw: r.raw, submit: r.submit, start: r.start, end: r.end, limit: r.limit,
        reason: r.reason === 'None' ? '' : r.reason, tasks: n, tasksDone: state === 'done' ? n : 0, gpus: r.gpus,
      });
      continue;
    }
    j.gpus = Math.max(j.gpus, r.gpus);
    j.tasks += n;
    if (state === 'done') j.tasksDone += n;
    if (RANK[state] > RANK[j.state]) {
      j.state = state;
      j.raw = r.raw;
      if (r.reason && r.reason !== 'None') j.reason = r.reason;
    }
    j.start = r.start !== null && (j.start === null || r.start < j.start) ? r.start : j.start;
    j.end = r.end !== null && (j.end === null || r.end > j.end) ? r.end : j.end;
    j.limit = Math.max(j.limit ?? 0, r.limit ?? 0) || null;
  }
  for (const j of jobs.values()) {
    const e = expected.get(j.id);
    if (j.state === 'queued' && e) j.start = e;
  }
  return jobs;
}

/* ssh options that make a poll cheap and non-interactive: one pooled connection per host,
   never a password prompt, a short connect timeout. */
export function withPooling(exec: string[]): string[] {
  if (path.basename(exec[0] ?? '') !== 'ssh') return exec;
  return [
    exec[0]!,
    '-o', 'BatchMode=yes',
    '-o', 'ConnectTimeout=8',
    '-o', 'ControlMaster=auto',
    // macOS's tmpdir is too long for a unix socket path (104 bytes), so use /tmp.
    '-o', 'ControlPath=/tmp/cmuxj-%C',
    '-o', 'ControlPersist=15m',
    // A master whose connection died (VPN drop, network change) is dropped in ~20 s instead of
    // hanging every later poll until TCP gives up.
    '-o', 'ServerAliveInterval=10',
    '-o', 'ServerAliveCountMax=2',
    ...exec.slice(1),
  ];
}

export function run(argv: string[], timeoutMs = 30_000): Promise<{ ok: boolean; out: string; err: string }> {
  return new Promise((resolve) => {
    execFile(argv[0]!, argv.slice(1), { timeout: timeoutMs, maxBuffer: 8 << 20 }, (error, stdout, stderr) => {
      resolve({ ok: !error, out: String(stdout), err: String(stderr || (error ? error.message : '')) });
    });
  });
}

/* Queued jobs that wait on one we track (`afterok:N`, `afterany:N_*`, …): child → parent. These
   are often submitted on the cluster by a script, so no transcript ever prints their ids. */
export function followersIn(out: string, owned: Set<string>): Map<string, string> {
  const queue = (out.split(QUERY_SPLIT)[1] ?? '').split(USAGE_SPLIT)[0]!;
  const found = new Map<string, string>();
  for (const line of queue.split('\n')) {
    const f = line.trim().split('|');
    if (f.length < 9) continue;
    const child = f[0]!.split(/[_.+]/)[0]!;
    if (owned.has(child)) continue;
    for (const m of f[8]!.matchAll(/(?:after\w*:|:)(\d+)/g))
      if (owned.has(m[1]!)) {
        found.set(child, m[1]!);
        break;
      }
  }
  return found;
}

/* Base ids squeue lists for you (pending or running now), and whether sacct printed anything at
   all: with accounting down, sacct prints nothing and every id would look unknown. */
export function liveness(out: string): { queued: Set<string>; acctAnswered: boolean } {
  const [acct = '', rest = ''] = out.split(QUERY_SPLIT);
  const [queue = '', usage = ''] = rest.split(USAGE_SPLIT);
  const queued = new Set<string>();
  for (const line of queue.split('\n')) {
    const id = line.trim().split('|')[0];
    if (id) queued.add(id.split(/[_.+]/)[0]!);
  }
  const rows = (t: string) => t.split(SIZES_SPLIT)[0]!.split('\n').some((l) => l.includes('|'));
  return { queued, acctAnswered: rows(acct) || rows(usage) };
}

export async function pollSlurm(
  exec: string[],
  ids: string[],
  owned: Set<string>
): Promise<
  { jobs: Map<string, SlurmJob>; followers: Map<string, string>; usage: UsageSpan[] | null; queued: Set<string>; acctAnswered: boolean } | { error: string }
> {
  const r = await run([...withPooling(exec), remoteQuery(ids)]);
  if (!r.out.includes(QUERY_SPLIT)) {
    const err = r.err.trim().split('\n').filter(Boolean).pop() ?? 'no answer';
    return { error: err.slice(0, 160) };
  }
  // Usage only when the answer is whole: a poll cut off by the timeout has part of the rows and no
  // node sizes, which would count partial-node jobs as whole nodes.
  const usage = r.ok && r.out.includes(SIZES_SPLIT) ? parseUsage(r.out.split(USAGE_SPLIT)[1]!) : null;
  return { jobs: parseQuery(r.out, new Set(ids)), followers: followersIn(r.out, owned), usage, ...liveness(r.out) };
}
