import { classify, type ClusterRule } from './config.ts';
import type { Board, CockpitRun } from './cockpit.ts';
import { resolveRef } from './cockpit.ts';
import { pastRun, saidEnd, type SaidEta } from './eta.ts';
import type { SlurmJob } from './slurm.ts';
import type { CockpitRef, Submission } from './transcripts.ts';
import type { ClusterQueues } from './queues.ts';
import type { UsageSpan } from './usage.ts';
import type { JobState, PanelBar, PanelData, PanelGroup, PanelJob, PanelNotice, PanelThread } from './types.ts';
import { HISTORY_HOURS } from './zoom.ts';

/* Merge threads, their transcript findings, cockpit runs and scheduler polls into the panel.
   Pure: every input is passed in, so it is testable without cmux, ssh or the network. */

export interface ClusterPoll {
  /** Last attempt and last success, epoch seconds. */
  at: number;
  okAt: number | null;
  error: string | null;
  jobs: Record<string, SlurmJob>;
  /** Ids a successful poll did not know: a number misread as a job id, or another cluster's. */
  missing?: Record<string, number>;
  /** All your allocations there in the last 30 days, for node-hours. */
  usage?: UsageSpan[];
}

export interface ThreadInput {
  workspaceId: string;
  title: string;
  surfaceId: string | null;
  /** Each with the terminal of the agent it came from, when known. */
  subs: (Submission & { surfaceId?: string | null })[];
  refs: (CockpitRef & { surfaceId?: string | null })[];
  /** Job id → the ETA this thread last gave it. */
  etas?: Record<string, SaidEta>;
}

export interface AssembleInput {
  now: number;
  span: number;
  before: number;
  after: number;
  track: number;
  /** "fit" covers jobs that ended this many hours back. */
  recent: number;
  rules: ClusterRule[];
  threads: ThreadInput[];
  board: Board | null;
  polls: Record<string, ClusterPoll>;
  /** `cluster:<name>` → colour family, group key → shade; kept across runs so colours do not shuffle. */
  colors: Record<string, number>;
  notices: PanelNotice[];
  queues?: Record<string, ClusterQueues>;
}

/* One colour family per cluster, one shade per compute group within it: the hue says which
   cluster, the shade which allocation. Every shade reads on light and dark sidebars. */
export const FAMILIES = [
  ['#4C8DFF', '#85B1FF', '#2A62CC', '#B3CEFF'],
  ['#F2555A', '#FF9094', '#C2343B', '#FFB8BA'],
  ['#2BB3A3', '#6FD9CB', '#1A8578', '#A6EDE3'],
  ['#E8A33D', '#F5C77F', '#B87A1F', '#FFDDA8'],
  ['#A77BF3', '#C9AEFF', '#7D50CC', '#E0D1FF'],
  ['#F06EB0', '#FFA3D0', '#C2478A', '#FFC9E3'],
  ['#3ECF8E', '#8AE6BB', '#259E69', '#B9F2D7'],
  ['#C9B03A', '#E3CF73', '#9A8526', '#F0E3A8'],
];

/* Progress beats count in 30-minute steps: every change rewrites the sidebar file, and a rewrite
   reloads the panel (and resets its zoom). */
const STEP = 1800;
const stepped = (t: number) => Math.floor(t / STEP) * STEP;
const STALE_SECONDS = 86400;

/* Which cluster a submission went to: the command that ran sbatch first, then the ssh host it
   used, then the wrapper script it went through (where its own ssh lines go, else named after its
   file, as a host would be), and only then the rest of the command, which may name another
   cluster it merely copies to. A record from before `via` was kept reads the command first. */
export function clusterOfSub(s: Submission, rules: ClusterRule[]): string {
  if (s.cluster) return s.cluster;
  const target = s.target ? classify(s.target, rules) : null;
  if (target) return target;
  const host = s.ssh?.at(-1) ?? null;
  if (host) return classify(host, rules) ?? host.replace(/^.*@/, '');
  if (s.wrapper) {
    const named = s.wrapper.split('/').pop()!.replace(/\.sh$/, '');
    if (s.via === undefined) return classify(s.cmd, rules) ?? named;
    return (s.via ? classify(s.via, rules) : null) ?? named;
  }
  return classify(s.cmd, rules) ?? 'unknown';
}

export function clusterOfRun(r: CockpitRun, rules: ClusterRule[]): string | null {
  return classify(r.where, rules) ?? (r.podName ? classify(r.podName, rules) : null);
}

function runState(r: CockpitRun): JobState | null {
  if (r.status === 'running') return 'running';
  if (r.status === 'setting-up' || (r.status === 'planned' && r.queuedAt)) return 'queued';
  return null;
}

export function assemble(inp: AssembleInput): PanelData & { colors: Record<string, number> } {
  const { now, rules } = inp;
  const jobOf = (cluster: string, id: string): SlurmJob | null => inp.polls[cluster]?.jobs[id] ?? null;

  // A cockpit run belongs to the thread that touched it last.
  const owner = new Map<string, { thread: string; surfaceId: string | null; at: number }>();
  const runs = new Map<string, CockpitRun>();
  if (inp.board) {
    for (const t of inp.threads) {
      for (const ref of t.refs) {
        const r = resolveRef(inp.board, ref.target, ref.experiment);
        if (!r || inp.board.parents.has(r.id) || !runState(r)) continue;
        runs.set(r.id, r);
        const o = owner.get(r.id);
        if (!o || ref.at > o.at) owner.set(r.id, { thread: t.workspaceId, surfaceId: ref.surfaceId ?? null, at: ref.at });
      }
    }
  }

  // A Slurm job is described by, and links to, the cockpit run whose notes name it (the newest, if several do).
  const runByJob = new Map<string, CockpitRun>();
  for (const r of inp.board?.all ?? [])
    if (r.jobId && (runByJob.get(r.jobId)?.runningSince ?? -1) < (r.runningSince ?? 0)) runByJob.set(r.jobId, r);

  // A job may be checked on, and given a new ETA, from another thread than its own. An ETA line names
  // no cluster: it is the job of that id the thread submitted, else the only tracked job of that id.
  const clustersOf = new Map<string, Set<string>>();
  const track = (id: string, c: string | null) => {
    if (c && c !== 'unknown') clustersOf.set(id, (clustersOf.get(id) ?? new Set()).add(c));
  };
  for (const t of inp.threads) for (const s of t.subs) track(s.jobId, clusterOfSub(s, rules));
  for (const r of runs.values()) if (r.jobId) track(r.jobId, clusterOfRun(r, rules));
  const etas = new Map<string, SaidEta>();
  for (const t of inp.threads) {
    const mine = new Map(t.subs.map((s) => [s.jobId, clusterOfSub(s, rules)]));
    for (const [id, e] of Object.entries(t.etas ?? {})) {
      const own = mine.get(id);
      const cs = own && own !== 'unknown' ? [own] : [...(clustersOf.get(id) ?? [])];
      if (cs.length !== 1) continue;
      const key = `${cs[0]}#${id}`;
      if (e.at > (etas.get(key)?.at ?? -1)) etas.set(key, e);
    }
  }
  const runsIn = new Map<string, number>();
  for (const r of runs.values()) if (r.jobId) runsIn.set(`${clusterOfRun(r, rules)}#${r.jobId}`, (runsIn.get(`${clusterOfRun(r, rules)}#${r.jobId}`) ?? 0) + 1);
  // Runs the board says are running that nobody has heard from: listed once, not drawn.
  const stale: PanelNotice[] = [];

  const threads: PanelThread[] = [];
  for (const t of inp.threads) {
    // A job with no run of its own links to the idea this thread touched last.
    let ideaUrl: string | null = null;
    let ideaAt = -1;
    if (inp.board)
      for (const ref of t.refs) {
        if (ref.at <= ideaAt) continue;
        const r = resolveRef(inp.board, ref.target, ref.experiment);
        if (r) [ideaUrl, ideaAt] = [r.url.split('?')[0]!, ref.at];
      }
    const subByJob = new Map<string, { sub: ThreadInput['subs'][number]; cluster: string }>();
    for (const s of t.subs) {
      const cluster = clusterOfSub(s, rules);
      if (cluster !== 'unknown') subByJob.set(s.jobId, { sub: s, cluster });
    }

    // Allocations: every Slurm job this thread submitted, plus those its cockpit runs live in.
    const allocs = new Map<string, { job: PanelJob; gpus: number }>();
    const allocBar = (cluster: string, jobId: string, sub: ThreadInput['subs'][number] | null): void => {
      const key = groupKey(cluster, jobId, null);
      if (allocs.has(key) || inp.polls[cluster]?.missing?.[jobId]) return;
      const j = jobOf(cluster, jobId);
      if (!j && !sub) return;
      const run = runByJob.get(jobId);
      const job = slurmJob(cluster, jobId, j, sub, inp.polls[cluster], now, {
        description: run?.description || sub?.description || '',
        surfaceId: sub?.surfaceId ?? null,
        url: run?.url ?? ideaUrl,
      });
      if (!job) return;
      const said = etas.get(`${cluster}#${jobId}`);
      if (said) applySaid(job, said, j?.limit ?? null, j?.start != null && j.limit ? j.start + j.limit : null);
      allocs.set(key, { job, gpus: j?.gpus ?? 0 });
    };
    for (const [jobId, { sub, cluster }] of subByJob) allocBar(cluster, jobId, sub);

    const runJobs: { job: PanelJob; lane: number | null; measured: number }[] = [];
    for (const r of runs.values()) {
      if (owner.get(r.id)?.thread !== t.workspaceId) continue;
      const viaSub = r.jobId ? subByJob.get(r.jobId) : undefined;
      const cluster = clusterOfRun(r, rules) ?? viaSub?.cluster ?? 'unknown';
      const alloc = r.jobId ? jobOf(cluster, r.jobId) : null;
      if (r.jobId) allocBar(cluster, r.jobId, null);
      let state = runState(r)!;
      const duration = (r.estimateMin ?? 60) * 60;
      // A run cannot start before its allocation (runningSince can be left from an earlier attempt).
      const since = r.runningSince ? r.runningSince / 1000 : null;
      const known = since !== null && alloc?.start ? Math.max(since, alloc.start) : since ?? alloc?.start ?? null;
      const start = state === 'queued' ? (alloc?.state === 'queued' ? alloc.start : null) : known ?? now;
      const from = start ?? now;
      const beat = Math.max(from, stepped((r.updatedAt ?? 0) / 1000));
      // A run inside an allocation the scheduler still reports running was alive at that poll:
      // up to now while the cluster answers, else up to its last answer.
      const poll = inp.polls[cluster];
      const last = alloc?.state === 'running' ? (poll && !poll.error ? null : Math.max(beat, poll?.okAt ?? 0)) : beat;
      let end: number;
      const measured = state === 'running' && !!r.pct && r.pct > 0.01 && beat > from;
      if (measured) end = from + (beat - from) / r.pct!;
      else end = from + duration;
      let note = '';
      // The scheduler outranks the board: an allocation that ended took its runs with it.
      if (alloc && (alloc.state === 'done' || alloc.state === 'failed') && state === 'running') {
        state = alloc.state;
        end = alloc.end ?? end;
        note = `allocation ${alloc.raw.toLowerCase()}`;
      }
      const job: PanelJob = {
        key: `cockpit:${r.id}`, name: r.title, cluster, group: groupKey(cluster, r.jobId, r.podName),
        state, start, last, end: start === null ? 0 : end, duration, jobId: r.jobId, note,
        basis: r.estimateMin || measured ? 'estimate' : null, saidAt: null,
        description: r.description || viaSub?.sub.description || '',
        surfaceId: owner.get(r.id)!.surfaceId, url: r.url,
      };
      // The job's ETA is its run's too when it holds just this one; progress measured since outranks it.
      const measuredAt = measured ? (r.updatedAt ?? 0) / 1000 : 0;
      const said = r.jobId && runsIn.get(`${clusterOfRun(r, rules)}#${r.jobId}`) === 1 ? etas.get(`${cluster}#${r.jobId}`) : undefined;
      // Slurm ends the run with its allocation, which may have started well before it.
      if (said && said.at >= measuredAt) applySaid(job, said, alloc?.limit ?? null, alloc?.start != null && alloc.limit ? alloc.start + alloc.limit : null);
      // No allocation to ask, past its end, and no word for a day: the board was not updated.
      const heard = Math.max(since ?? 0, (r.updatedAt ?? 0) / 1000);
      if (state === 'running' && !r.jobId && job.end < now && heard < now - STALE_SECONDS) {
        const day = new Date(heard * 1000).toLocaleDateString('en-GB', { day: 'numeric', month: 'short' });
        stale.push({ cluster: 'cockpit', level: 'info', text: `"${r.title}" is marked running, no news since ${day}` });
        continue;
      }
      runJobs.push({ lane: r.lane, job, measured: measuredAt });
    }

    // Units: an allocation with the runs inside it, or a run with no allocation of its own.
    const units: Unit[] = [];
    const byAlloc = new Map<string, Unit>();
    for (const [key, a] of allocs) {
      const u: Unit = { cluster: a.job.cluster, alloc: a.job, gpus: a.gpus, runs: [] };
      byAlloc.set(key, u);
      units.push(u);
    }
    for (const rj of runJobs) {
      const u = rj.job.jobId ? byAlloc.get(rj.job.group) : undefined;
      if (u) u.runs.push(rj);
      else units.push({ cluster: rj.job.cluster, alloc: null, gpus: 0, runs: [rj] });
    }
    // A running allocation is expected to end with its runs, not at its time limit, unless the
    // thread has said since when it ends.
    for (const u of units) {
      const last = u.runs.filter((r) => r.job.start !== null).sort((a, b) => b.job.end - a.job.end)[0];
      const said = u.alloc?.saidAt ?? null;
      if (u.alloc?.state !== 'running' || !last) continue;
      const limit = jobOf(u.cluster, u.alloc.jobId!)?.limit ?? null;
      const kill = limit === null ? Infinity : u.alloc.start! + limit;
      const better = said !== null ? (last.measured ?? 0) > said : u.alloc.basis === 'past' ? last.job.basis !== null : last.job.end < u.alloc.end;
      if (!better) continue;
      Object.assign(u.alloc, last.job.end < kill ? { end: last.job.end, basis: last.job.basis, saidAt: last.job.saidAt } : { end: kill, basis: 'limit', saidAt: null });
    }
    // Ended jobs stay as far back as the widest zoom shows; the panel draws those in its range.
    const live = (j: PanelJob) => j.state === 'running' || j.state === 'queued' || j.end >= now - HISTORY_HOURS * 3600;
    const shown = units.filter((u) => [u.alloc, ...u.runs.map((r) => r.job)].some((j) => j && live(j)));
    if (!shown.length) continue;

    // Counts and legend: each run, and each allocation no run of this thread stands in for.
    const jobs = shown.flatMap((u) => (u.runs.length ? u.runs.map((r) => r.job) : u.alloc ? [u.alloc] : []));
    const sections = [...new Set(shown.map((u) => u.cluster))].sort().map((cluster) => ({
      cluster,
      ...pack(shown.filter((u) => u.cluster === cluster), now, `${cluster}|${t.workspaceId}|`),
    }));
    threads.push({ id: t.workspaceId, title: t.title, surfaceId: t.surfaceId, jobs, sections });
  }

  const barsOf = (t: PanelThread) => t.sections.flatMap((s) => s.bars);
  const allBars = threads.flatMap(barsOf);

  // Colour groups are blocks of lanes (pack names them): every job that reuses a block keeps its
  // colour. Blocks holding the same allocation, in two threads, are one group, named after the
  // smallest key so the name (and the colour stored under it) is stable.
  const root = new Map<string, string>();
  const find = (k: string): string => {
    while (root.get(k) !== k) k = root.get(k)!;
    return k;
  };
  const byAllocation = new Map<string, string>();
  for (const b of allBars) {
    if (!root.has(b.group)) root.set(b.group, b.group);
    if (!b.jobId) continue;
    const other = byAllocation.get(`${b.cluster}#${b.jobId}`);
    if (!other) byAllocation.set(`${b.cluster}#${b.jobId}`, b.group);
    else {
      const [x, y] = [find(other), find(b.group)].sort() as [string, string];
      root.set(y, x);
    }
  }
  for (const b of allBars) b.group = find(b.group);

  const groups = new Map<string, PanelGroup>();
  for (const b of allBars) {
    const lanes = Number(b.group.split('+').pop()) || 1;
    if (!groups.has(b.group))
      groups.set(b.group, { key: b.group, color: '', family: '', cluster: b.cluster, label: `${lanes} lane${lanes > 1 ? 's' : ''}`, jobs: 0, threads: 0 });
  }
  for (const g of groups.values()) {
    g.jobs = new Set(allBars.filter((b) => b.group === g.key).map((b) => b.key)).size;
    g.threads = threads.filter((t) => barsOf(t).some((b) => b.group === g.key)).length;
  }

  // Colours: a cluster keeps its family and a group its shade while visible; new ones take
  // the lowest free index.
  const colors: Record<string, number> = {};
  const keep = (key: string, siblings: string[]) => {
    if (inp.colors[key] !== undefined && !siblings.some((s) => colors[s] === inp.colors[key])) colors[key] = inp.colors[key]!;
  };
  const take = (key: string, siblings: string[]) => {
    if (colors[key] !== undefined) return;
    const used = new Set(siblings.map((s) => colors[s]));
    let i = 0;
    while (used.has(i)) i++;
    colors[key] = i;
  };
  const clusters = [...new Set([...groups.values()].map((g) => `cluster:${g.cluster}`))];
  for (const c of clusters) keep(c, clusters);
  for (const c of clusters) take(c, clusters);
  for (const c of clusters) {
    const mine = [...groups.values()].filter((g) => `cluster:${g.cluster}` === c).map((g) => g.key);
    for (const k of mine) keep(k, mine);
    for (const k of mine) take(k, mine);
  }
  for (const g of groups.values()) {
    const fam = FAMILIES[colors[`cluster:${g.cluster}`]! % FAMILIES.length]!;
    g.family = fam[0]!;
    g.color = fam[colors[g.key]! % fam.length]!;
  }

  return {
    span: inp.span,
    before: inp.before,
    after: inp.after,
    recent: inp.recent,
    track: inp.track,
    threads,
    groups: [...groups.values()].sort((a, b) => a.cluster.localeCompare(b.cluster) || a.key.localeCompare(b.key)),
    // Node-hours from whichever answered last: the job poll, or the queue probe (which runs even
    // when a cluster has nothing live to poll, so ended jobs stop counting up).
    usage: Object.fromEntries([...new Set([...allBars.map((b) => b.cluster), ...Object.keys(inp.queues ?? {})])].sort().map((c) => {
      const p = inp.polls[c];
      const q = inp.queues?.[c];
      const fromQueue = q?.usage && (!p?.usage || (q.okAt ?? 0) > (p.okAt ?? 0));
      return [c, (fromQueue ? q!.usage : p?.usage) ?? []];
    })),
    // Clusters that answered once, and those a thread uses (to say they cannot be reached).
    queues: Object.fromEntries(Object.entries(inp.queues ?? {}).sort(([a], [b]) => a.localeCompare(b))
      .flatMap(([c, q]) => ((q.okAt && q.lanes.length) || (q.error && allBars.some((b) => b.cluster === c))
        ? [[c, { okAt: q.okAt, error: q.error, lanes: q.lanes }]] : []))),
    notices: [...inp.notices, ...stale],
    colors,
  };
}

interface Unit {
  cluster: string;
  alloc: PanelJob | null;
  gpus: number;
  /** `measured`: when the progress behind a run's end was reported, 0 if none was. */
  runs: { job: PanelJob; lane: number | null; measured?: number }[];
}

const MAX_LANES_PER_JOB = 8;

/* Where a job sits in time, with the open ends the view will draw: a floating queued job from now,
   a running one at least to now. */
function span(j: PanelJob, now: number): [number, number] {
  const start = j.start ?? now;
  const end = j.start === null ? now + j.duration : j.state === 'running' ? Math.max(j.end, now) : j.end;
  return [start, Math.max(end, start)];
}

/* A unit's own lanes: one per GPU it holds (at least one per run inside it). Runs that name their
   lane go there; the allocation fills the rest, one bar per unbroken stretch of lanes, named
   only on the first. Lanes are relative to the unit; `k` is how many it takes. */
function unitLanes(u: Unit): { bars: PanelBar[]; k: number } {
  // Notes may count lanes from 1: none on 0, and the highest one is the last GPU ("lane 1".."lane 4"
  // of a 4-GPU job). Decided before sizing, so such a job is 4 lanes, not 5.
  const named = u.runs.flatMap((r) => (r.lane === null ? [] : [r.lane]));
  const oneBased = named.length > 0 && named.every((l) => l >= 1) && Math.max(...named) >= Math.max(u.gpus, u.runs.length);
  const laneOf = (l: number) => (oneBased ? l - 1 : l);
  const k = Math.min(MAX_LANES_PER_JOB, Math.max(1, u.gpus, u.runs.length, ...named.map((l) => laneOf(l) + 1)));
  const slots: (PanelJob | null)[] = new Array(k).fill(null);
  const unplaced: PanelJob[] = [];
  for (const r of u.runs) {
    const i = r.lane === null ? -1 : laneOf(r.lane) % k;
    if (i >= 0 && !slots[i]) slots[i] = r.job;
    else unplaced.push(r.job);
  }
  for (const job of unplaced) {
    const i = slots.indexOf(null);
    if (i >= 0) slots[i] = job;
    else slots.push(job);
  }
  const bars: PanelBar[] = [];
  let labelled = false;
  for (let i = 0; i < slots.length; i++) {
    const job = slots[i];
    if (job) {
      bars.push({ ...job, bar: `${job.key}#${i}`, lane: i, rows: 1, label: job.name });
      continue;
    }
    let rows = 1;
    while (i + rows < slots.length && !slots[i + rows]) rows++;
    // The allocation fills the lanes no run holds; with no allocation known (not polled yet, or its
    // cluster unreachable) they stay empty.
    const a = u.alloc;
    if (a) {
      bars.push({ ...a, bar: `${a.key}#${i}`, lane: i, rows, label: labelled ? '' : a.name });
      labelled = true;
    }
    i += rows - 1;
  }
  return { bars, k: slots.length };
}

/* Pack a thread's units on one cluster into lanes, in start order, each into the lowest block of
   lanes free when it starts. So a node's 4 GPUs are 4 lanes, and the next job, on any node, that
   starts after they are free goes into the same 4. Each block names its colour group. */
export function pack(units: Unit[], now: number, prefix: string): { lanes: number; bars: PanelBar[] } {
  const items = units
    .map((u) => {
      const { bars, k } = unitLanes(u);
      const spans = bars.map((b) => span(b, now));
      return { bars, k, start: Math.min(...spans.map((s) => s[0])), end: Math.max(...spans.map((s) => s[1])) };
    })
    .sort((a, b) => a.start - b.start || b.k - a.k);
  const freeAt: number[] = [];
  const out: PanelBar[] = [];
  for (const it of items) {
    let at = 0;
    while (!Array.from({ length: it.k }, (_, d) => (freeAt[at + d] ?? -Infinity) <= it.start).every(Boolean)) at++;
    for (let d = 0; d < it.k; d++) freeAt[at + d] = it.end;
    for (const b of it.bars) {
      b.group = `${prefix}${at}+${it.k}`;
      b.lane += at;
      out.push(b);
    }
  }
  out.sort((a, b) => a.lane - b.lane || span(a, now)[0] - span(b, now)[0]);
  return { lanes: freeAt.length, bars: out };
}

/* Put the end its thread gave on a live job, never past `killAt`, when its time limit ends it. */
function applySaid(job: PanelJob, said: SaidEta, limit: number | null, killAt: number | null): void {
  if (job.state === 'queued' && said.run !== undefined) {
    const duration = limit === null ? said.run : Math.min(said.run, limit);
    Object.assign(job, { duration, end: job.start === null ? 0 : job.start + duration, basis: 'estimate', saidAt: said.at });
  } else if (job.state === 'running' && job.start !== null) {
    const end = saidEnd(said, job.start);
    if (end === null) return;
    const kill = killAt ?? Infinity;
    Object.assign(job, end < kill ? { end, basis: 'estimate', saidAt: said.at } : { end: kill, basis: 'limit', saidAt: null });
  }
}

/* One Slurm job as the panel draws it, from the last poll (or, never answered, from the
   submission alone). */
function slurmJob(cluster: string, jobId: string, j: SlurmJob | null, sub: Submission | null, poll: ClusterPoll | undefined, now: number, about: Pick<PanelJob, 'description' | 'surfaceId' | 'url'>): PanelJob | null {
  let state: JobState;
  let start: number | null, last: number | null, end: number;
  let duration = 3600;
  let note = '';
  let basis: PanelJob['basis'] = j?.limit ? 'limit' : null;
  if (j) {
    state = j.state;
    duration = j.limit ?? 3600;
    // Most jobs end long before their limit: how long ones like it ran is the better guess, until
    // this one has outlasted them.
    const past = state === 'queued' || state === 'running' ? pastRun(j, Object.values(poll?.jobs ?? {})) : null;
    if (past !== null && (state === 'queued' || (j.start !== null && j.start + past > now))) [duration, basis] = [past, 'past'];
    start = j.start ?? (state === 'queued' ? null : sub?.at ?? j.submit ?? now);
    if (state === 'done' || state === 'failed') {
      end = j.end ?? start ?? now;
      // Cancelled while pending (say, a dependency that failed): it never held a GPU, so it is a
      // mark where it ended, not a bar from its submission.
      if (j.start === null) start = end;
      last = end;
      if (state === 'failed') note = j.start === null ? `${j.raw.toLowerCase()} before it started` : j.raw.toLowerCase();
    } else {
      end = start === null ? 0 : start + duration;
      // Alive at the latest poll: shaded up to now while the cluster answers.
      last = state === 'running' && start !== null ? (poll && !poll.error ? null : Math.max(start, poll?.okAt ?? start)) : start ?? sub?.at ?? now;
      if (state === 'queued') note = j.reason;
    }
  } else {
    // Never answered: draw from submission, shaded only up to it.
    if (!sub || now - sub.at > 2 * 86400) return null;
    state = 'running';
    start = sub.at;
    last = sub.at;
    end = sub.at + duration;
    note = poll?.error ? 'not polled: cluster unreachable' : 'not polled yet';
  }
  const name = (j?.name && j.name !== 'batch' ? j.name : sub?.name ?? `job ${jobId}`) + (j && j.tasks > 1 ? ` ×${j.tasks}` : '');
  return { key: `slurm:${cluster}:${jobId}`, name, cluster, group: groupKey(cluster, jobId, null), state, start, last, end, duration, basis, saidAt: null, jobId, note, ...about };
}

export function groupKey(cluster: string, jobId: string | null, pod: string | null): string {
  return jobId ? `${cluster}#${jobId}` : pod ? `${cluster}@${pod}` : cluster;
}

