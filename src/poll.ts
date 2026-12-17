import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { assemble, type ClusterPoll, type ThreadInput } from './assemble.ts';
import { fetchBoard, type Board } from './cockpit.ts';
import { CONFIG_DIR, STATE_FILE, expandHome, loadConfig, type Config } from './config.ts';
import { appendHistory } from './history.ts';
import { foldLedger, jobKey, readLedger, type Submission } from './ledger.ts';
import { pollQueues, queueDue, type ClusterQueues } from './queues.ts';
import { pollSlurm, run } from './slurm.ts';
import { pollRoster, type ClusterRoster } from './roster.ts';
import type { PanelData, PanelNotice } from './types.ts';

/* One pass: read the jobs ledger (what cbatch, ccancel and ccontrol recorded), poll schedulers that are due, write the panel.
   launchd runs it every 30 s and when an ssh certificate changes; `--watch` loops in the foreground for debugging. */

interface State {
  /** Bumped when what a poll keeps changes, so the next pass asks the clusters afresh. */
  version: number;
  polls: Record<string, ClusterPoll>;
  /** Per cluster, jobs found waiting on one a thread owns: child id → parent id. */
  adopted: Record<string, Record<string, string>>;
  colors: Record<string, number>;
  /** Hash of the last panel written, so an unchanged panel is not rewritten (each write reloads it). */
  written: string;
  /** When it was written, the view's hash, and the jobs' states in it: see `shouldWrite`. */
  writtenAt: number;
  writtenView: string;
  writtenJobs: Record<string, string>;
  writtenNotices: string;
  writtenEnds: Record<string, number>;
  /** Per cluster: queue lanes (wait estimate, running vs cap). */
  queues: Record<string, ClusterQueues>;
  /** Per cluster: every job of yours there in the lookback, from its accounting (src/roster.ts). */
  rosters: Record<string, ClusterRoster>;
  /** When the panel became due for a write that is waiting for a pause in input. */
  dueSince: number | null;
}

const HERE = path.dirname(fileURLToPath(import.meta.url));
const VIEW = path.join(HERE, '..', 'dist', 'view.js');

const STATE_VERSION = 19;

function loadState(): State {
  const fresh: State = {
    version: STATE_VERSION, polls: {}, adopted: {}, colors: {}, queues: {}, rosters: {},
    written: '', writtenAt: 0, writtenView: '', writtenJobs: {}, writtenNotices: '', writtenEnds: {}, dueSince: null,
  };
  try {
    const s = { ...fresh, ...JSON.parse(fs.readFileSync(STATE_FILE, 'utf8')) } as State & Record<string, unknown>;
    // Re-ask clusters (for fields older polls did not fetch); colours stay. Adopted follow-ups stay:
    // once they start, squeue no longer shows what they waited on.
    if (s.version !== STATE_VERSION) Object.assign(s, { version: STATE_VERSION, polls: {} });
    delete s.transcripts, delete s.ties, delete s.carried;
    return s;
  } catch {
    return fresh;
  }
}

function saveState(s: State): void {
  fs.mkdirSync(CONFIG_DIR, { recursive: true });
  const tmp = `${STATE_FILE}.tmp`;
  fs.writeFileSync(tmp, JSON.stringify(s));
  fs.renameSync(tmp, STATE_FILE);
}

/* How to run a query on a cluster: its configured command (cbatch submits through it too). */
function execFor(cfg: Config, cluster: string): string[] | null {
  const rule = cfg.clusters.find((c) => c.name === cluster);
  return rule?.exec?.length ? rule.exec.map(expandHome) : null;
}

/* Jobs adopted because they wait on one of these submissions join the same thread. Chains are
   followed to the end. */
export function withFollowers(subs: Submission[], adopted: Record<string, Record<string, string>>): Submission[] {
  const out = [...subs];
  const have = new Set(subs.map((s) => jobKey(s.cluster, s.jobId)));
  for (let i = 0; i < out.length; i++) {
    const parent = out[i]!;
    for (const [child, p] of Object.entries(adopted[parent.cluster] ?? {}))
      if (p === parent.jobId && !have.has(jobKey(parent.cluster, child))) {
        have.add(jobKey(parent.cluster, child));
        out.push({ ...parent, jobId: child, name: 'follow-up', description: `Runs after job ${parent.jobId}`, eta: null, cancelledAt: null, how: 'dependency' });
      }
  }
  return out;
}

export const OTHER_THREAD = 'other';
const ROSTER_RETRY_SECONDS = 900;

/* The ledger's jobs, by the workspace that recorded them; those recorded outside cmux go under
   "Other jobs". A thread's title and terminal are those of its newest record (the panel shows the
   workspace's live title when it can). */
export function threadsOf(jobs: Iterable<Submission>, adopted: Record<string, Record<string, string>>): ThreadInput[] {
  const by = new Map<string, Submission[]>();
  for (const s of jobs) {
    const ws = s.ws ?? OTHER_THREAD;
    by.set(ws, [...(by.get(ws) ?? []), s]);
  }
  return [...by].map(([ws, subs]) => {
    const last = subs.reduce((a, b) => (b.at >= a.at ? b : a));
    return {
      workspaceId: ws,
      title: ws === OTHER_THREAD ? 'Other jobs' : path.basename(last.cwd) || 'thread',
      surfaceId: ws === OTHER_THREAD ? null : last.surfaceId,
      subs: withFollowers(subs, adopted),
    };
  });
}

/* Ask each reachable cluster for your jobs, every pollSeconds and at once after a new record:
   alongside the pass's other queries (a cluster that does not answer must not hold the panel up),
   so the answer is used from the next pass on. */
function pollRosters(cfg: Config, state: State, threads: ThreadInput[], now: number): Promise<unknown> {
  const lookback = now - cfg.lookbackDays * 86400;
  const rosters = (state.rosters ??= {});
  const clusters = new Set(cfg.clusters.filter((c) => c.exec?.length).map((c) => c.name));
  for (const c of Object.keys(rosters)) if (!clusters.has(c)) delete rosters[c];
  const recorded = (cluster: string, since: number) => threads.some((t) => t.subs.some((s) => s.cluster === cluster && s.at > since));
  return Promise.all([...clusters].map(async (cluster) => {
    const r = (rosters[cluster] ??= { at: 0, okAt: null, error: null, jobs: {} });
    const rule = cfg.clusters.find((c) => c.name === cluster);
    // A cluster that did not answer is asked again after a quarter of an hour, or a renewed certificate.
    const due = r.error ? now - r.at >= ROSTER_RETRY_SECONDS || changedAt(rule?.certFile) >= r.at : now - r.at >= cfg.pollSeconds || (r.okAt !== null && recorded(cluster, r.at));
    if (!due) return;
    r.at = now;
    const res = await pollRoster(execFor(cfg, cluster)!, r.okAt === null ? now - lookback : now - r.okAt + 600);
    if ('error' in res) {
      r.error = res.error;
      return;
    }
    // Merged in: a job that ended long ago is no longer reported, and keeps its last word.
    for (const [id, j] of res) r.jobs[id] = j;
    for (const [id, j] of Object.entries(r.jobs)) if (j.submit < lookback && !res.has(id)) delete r.jobs[id];
    Object.assign(r, { okAt: now, error: null });
  }));
}

/* Jobs on the clusters' own lists that no thread recorded, queued or running: under "Other jobs". */
function addRosterJobs(cfg: Config, state: State, threads: ThreadInput[], now: number): void {
  const lookback = now - cfg.lookbackDays * 86400;
  const known = new Set(threads.flatMap((t) => t.subs.map((s) => jobKey(s.cluster, s.jobId))));
  const others: Submission[] = [];
  for (const [cluster, r] of Object.entries(state.rosters ?? {})) {
    if (r.okAt === null) continue;
    for (const j of Object.values(r.jobs)) {
      if (known.has(jobKey(cluster, j.id)) || j.submit < lookback) continue;
      if (j.state !== 'queued' && j.state !== 'running') continue;
      others.push({
        jobId: j.id, cluster, at: j.submit, ws: null, surfaceId: null, cwd: j.wd, name: j.name, eta: null, cancelledAt: null, how: 'none',
        description: `Not submitted through cbatch, from ${j.wd.replace(/\/+$/, '').split('/').slice(-2).join('/')}: ${j.line}`.slice(0, 300),
      });
    }
  }
  if (!others.length) return;
  const other = threads.find((t) => t.workspaceId === OTHER_THREAD);
  if (other) other.subs.push(...others);
  else threads.push({ workspaceId: OTHER_THREAD, title: 'Other jobs', surfaceId: null, subs: others });
}

const CERT_TEXT = 'ssh certificate expires';

/** When a certificate file last changed (epoch seconds), 0 if it is not there. */
function changedAt(file: string | undefined): number {
  if (!file) return 0;
  try {
    return fs.statSync(expandHome(file)).mtimeMs / 1000;
  } catch {
    return 0;
  }
}

async function certNotice(cluster: string, file: string, now: number): Promise<PanelNotice | null> {
  const r = await run(['ssh-keygen', '-L', '-f', expandHome(file)], 5_000);
  const m = /Valid: from \S+ to (\S+)/.exec(r.out);
  if (!m) return null;
  const until = Math.floor(Date.parse(m[1]!) / 1000);
  if (until - now > 6 * 3600) return null;
  return { cluster, level: 'warn', text: CERT_TEXT, until };
}

export async function pass(cfg: Config, state: State, now = Math.floor(Date.now() / 1000), ledger = readLedger()): Promise<PanelData> {
  const notices: PanelNotice[] = [];
  const lookback = now - cfg.lookbackDays * 86400;
  const threads = threadsOf(foldLedger(ledger, lookback).values(), state.adopted);
  const rosterPolls = pollRosters(cfg, state, threads, now);
  addRosterJobs(cfg, state, threads, now);

  let board: Board | null = null;
  if (cfg.cockpit) {
    const b = await fetchBoard(cfg.cockpit).catch((e: Error) => ({ error: `cockpit: ${e.message}` }));
    if ('board' in b) board = b.board;
    else notices.push({ cluster: 'cockpit', level: 'warn', text: b.error });
  }

  // Which job ids to ask each cluster about: those not known to be over.
  const wanted = new Map<string, { ids: Set<string>; all: Set<string>; fresh: boolean }>();
  const want = (cluster: string, id: string) => {
    const w = wanted.get(cluster) ?? { ids: new Set<string>(), all: new Set<string>(), fresh: false };
    w.all.add(id);
    const known = state.polls[cluster]?.jobs[id];
    const missing = state.polls[cluster]?.missing?.[id];
    if (!missing && (!known || known.state === 'running' || known.state === 'queued')) w.ids.add(id);
    // An id the cluster has never been asked about is polled on this pass, not after pollSeconds.
    if (!missing && !known) w.fresh = true;
    wanted.set(cluster, w);
  };
  for (const t of threads) for (const s of t.subs) want(s.cluster, s.jobId);

  // Queues: every cluster with a way in, polled jobs or not, every queueSeconds.
  const probes = new Map<string, string[]>();
  for (const rule of cfg.clusters) if (rule.exec?.length && rule.queues !== false) probes.set(rule.name, rule.exec.map(expandHome));
  for (const c of Object.keys(state.queues)) if (!probes.has(c)) delete state.queues[c];
  const queueProbes = [...probes].map(async ([cluster, exec]) => {
    const q = (state.queues[cluster] ??= { at: 0, okAt: null, error: null, lanes: [] });
    const rule = cfg.clusters.find((c) => c.name === cluster);
    // A renewed certificate may be what a failing probe was waiting for: ask again at once.
    const live = (wanted.get(cluster)?.ids.size ?? 0) > 0;
    if (!queueDue(q, now, cfg, live) && !(q.error && changedAt(rule?.certFile) >= q.at)) return;
    q.at = now;
    const res = await pollQueues(exec, rule?.lanes);
    if ('error' in res) q.error = res.error;
    else {
      Object.assign(q, { okAt: now, error: null, lanes: res.lanes, mine: res.mine.size });
      if (res.usage) q.usage = res.usage;
      // A job cached as over that is queued or running again (requeued under the same id) is
      // asked about afresh on the next pass, even when nothing else there is live.
      const p = state.polls[cluster];
      if (p)
        for (const id of res.mine)
          if (p.jobs[id] && p.jobs[id]!.state !== 'running' && p.jobs[id]!.state !== 'queued') {
            delete p.jobs[id];
            delete p.missing?.[id];
          }
    }
    try {
      appendHistory('error' in res ? { t: now, cluster, error: res.error } : { t: now, cluster, lanes: res.lanes, load: res.load });
    } catch (e) {
      console.error(new Date().toISOString(), 'history:', e);
    }
  });

  await Promise.all([
    rosterPolls,
    ...queueProbes,
    ...[...wanted].map(async ([cluster, w]) => {
      const prev = state.polls[cluster] ?? { at: 0, okAt: null, error: null, jobs: {} };
      state.polls[cluster] = prev;
      const rule = cfg.clusters.find((c) => c.name === cluster);
      if (rule?.certFile) {
        const n = await certNotice(cluster, rule.certFile, now);
        if (n) notices.push(n);
      }
      // Nothing live to ask about: an old failure would otherwise stay up with nothing to retry it.
      if (!w.ids.size) {
        prev.error = null;
        return;
      }
      const due = now - prev.at >= cfg.pollSeconds || (w.fresh && !prev.error) || (!!prev.error && changedAt(rule?.certFile) >= prev.at);
      if (!due) return;
      const exec = execFor(cfg, cluster);
      prev.at = now;
      if (!exec) {
        prev.error = 'no way to reach it: add an exec command for it in config.json';
        return;
      }
      const owned = new Set([...w.all, ...Object.keys(prev.jobs)]);
      const res = await pollSlurm(exec, [...w.ids], owned);
      if ('error' in res) {
        prev.error = res.error;
        return;
      }
      prev.okAt = now;
      prev.error = null;
      if (res.usage) prev.usage = res.usage;
      for (const [id, j] of res.jobs) prev.jobs[id] = j;
      prev.missing ??= {};
      // Unknown only if accounting answered and the queue does not list it either: a silent sacct
      // (slurmdbd down) must not hide every job for a week.
      if (res.acctAnswered) for (const id of w.ids) if (!res.jobs.has(id) && !res.queued.has(id)) prev.missing[id] = now;
      // A job cached as over that is queued or running again (requeued under the same id) is asked
      // about afresh on the next pass.
      for (const id of w.all)
        if (res.queued.has(id) && prev.jobs[id] && prev.jobs[id]!.state !== 'running' && prev.jobs[id]!.state !== 'queued') {
          delete prev.jobs[id];
          delete prev.missing[id];
        }
      const adopted = (state.adopted[cluster] ??= {});
      for (const [child, parent] of res.followers) adopted[child] = parent;
    }),
  ]);
  for (const [cluster, p] of Object.entries(state.polls)) {
    if (!wanted.has(cluster)) {
      delete state.polls[cluster];
      delete state.adopted[cluster];
      continue;
    }
    if (p.error) notices.push({ cluster, level: 'warn', text: p.error, since: p.okAt });
    // Finished jobs older than the lookback are dropped from the cache, unless something still
    // names them (else they would look new and be asked about on every pass).
    const named = wanted.get(cluster)!.all;
    for (const [id, j] of Object.entries(p.jobs)) if ((j.end ?? now) < lookback && !named.has(id)) delete p.jobs[id];
    // Unknown ids are asked again after an hour, in case the answer that hid them was wrong.
    for (const [id, at] of Object.entries(p.missing ?? {})) if (at < now - 3600) delete p.missing![id];
    for (const child of Object.keys(state.adopted[cluster] ?? {}))
      if (p.missing?.[child] || (p.jobs[child]?.end ?? now) < lookback) delete state.adopted[cluster]![child];
  }

  const panel = assemble({
    now, span: cfg.span, before: cfg.before, after: cfg.after, recent: cfg.recent, track: cfg.track, rules: cfg.clusters,
    threads, board, polls: state.polls, colors: state.colors, notices, queues: state.queues,
  });
  state.colors = panel.colors;
  const { colors: _colors, ...data } = panel;
  return data;
}

/* Every write reloads the panel: cmux freezes for a moment and the zoom resets. So a write goes
   out at once only for what you would want to see now: a job that is new or changed state, a
   live job gone, an ETA its thread moved, a cluster going dark or coming back, a new view. Everything else (node-hours,
   ended jobs ageing out, progress beats, lanes reshuffled as time passes) waits for the next
   such write, or half an hour. */
const FLUSH_SECONDS = 1800;
const MIN_WRITE_GAP_SECONDS = 120;
/* A rewrite reloads the panel, on cmux's main thread: all of cmux stalls for a moment. So a due
   write waits for a pause in typing and mousing, though not for ever. */
const IDLE_SECONDS = 10;
const IDLE_WAIT_MS = 25_000;
const MAX_DEFER_SECONDS = 300;

export function jobStates(data: PanelData): Record<string, string> {
  const out: Record<string, string> = {};
  for (const t of data.threads) for (const j of t.jobs) out[j.key] = j.state;
  return out;
}

/** Where the ETAs threads gave put each live job: its end, or while queued its run time. */
export function saidEnds(data: PanelData): Record<string, number> {
  const out: Record<string, number> = {};
  for (const t of data.threads) for (const j of t.jobs) if (j.saidAt !== null) out[j.key] = j.state === 'queued' ? j.duration : j.end;
  return out;
}

const ETA_MOVED_SECONDS = 300;

export function shouldWrite(
  prev: Pick<State, 'writtenAt' | 'writtenView' | 'writtenJobs' | 'writtenNotices'> & { writtenEnds?: Record<string, number> },
  jobs: Record<string, string>,
  notices: string,
  viewHash: string,
  now: number,
  ends: Record<string, number> = {}
): boolean {
  if (viewHash !== prev.writtenView) return true;
  // An array finishing task by task must not stall cmux every 30 s.
  if (now - prev.writtenAt < MIN_WRITE_GAP_SECONDS) return false;
  if (notices !== prev.writtenNotices) return true;
  for (const [key, st] of Object.entries(jobs)) if (prev.writtenJobs[key] !== st) return true;
  for (const [key, st] of Object.entries(prev.writtenJobs))
    if (!(key in jobs) && (st === 'running' || st === 'queued')) return true;
  for (const [key, end] of Object.entries(ends))
    if (Math.abs(end - (prev.writtenEnds?.[key] ?? -Infinity)) >= ETA_MOVED_SECONDS) return true;
  return now - prev.writtenAt >= FLUSH_SECONDS;
}

/** A certificate warning in the last panel is gone: you just renewed it and are looking for that, so
    this write waits for nothing. Both are `writtenNotices` strings. */
export function certCleared(prev: string, next: string): boolean {
  const warned = (s: string) => {
    const list = (s ? (JSON.parse(s) as unknown[]) : [])[0] as [string, string, string][] | undefined;
    return new Set((list ?? []).filter((n) => n[1] === CERT_TEXT).map((n) => n[0]));
  };
  const still = warned(next);
  return [...warned(prev)].some((c) => !still.has(c));
}

/** Seconds since the last key or mouse event; Infinity when macOS will not say, so writes still happen. */
export function idleFromIoreg(out: string): number {
  const ns = /"HIDIdleTime" = (\d+)/.exec(out)?.[1];
  return ns ? Number(ns) / 1e9 : Infinity;
}

/* Gives up early when `stale` says the panel waiting to be written is out of date. */
async function inputPaused(waitMs: number, stale: () => boolean): Promise<boolean> {
  const deadline = Date.now() + waitMs;
  for (;;) {
    const idle = idleFromIoreg(spawnSync('ioreg', ['-c', 'IOHIDSystem', '-d', '1', '-r'], { encoding: 'utf8' }).stdout ?? '');
    const short = (IDLE_SECONDS - idle) * 1000;
    if (short <= 0) return true;
    if (Date.now() + short > deadline) return false;
    for (const end = Date.now() + short; Date.now() < end; ) {
      if (stale()) return false;
      await new Promise((r) => setTimeout(r, Math.min(500, Math.max(0, end - Date.now()))));
    }
  }
}

export function renderSidebar(data: PanelData, view: string): string {
  return `// Written by cmux-jobs (${path.join(HERE, '..')}). Edits are overwritten on the next poll.\n` +
    `var JOBS = ${JSON.stringify(data)};\n${view}`;
}

/* One pass at a time: launchd every 30 s and a manual --now could otherwise both probe and both
   append to the history. The lock holds the pid; it is stale only when that process is gone, and
   a pass removes it only while it is still its own. */
const LOCK = path.join(CONFIG_DIR, 'poll.lock');
const alive = (pid: number) => {
  try {
    process.kill(pid, 0);
    return true;
  } catch (e) {
    return (e as NodeJS.ErrnoException).code === 'EPERM';
  }
};
function lock(): boolean {
  fs.mkdirSync(CONFIG_DIR, { recursive: true });
  try {
    const pid = Number(fs.readFileSync(LOCK, 'utf8'));
    if (!pid || !alive(pid)) fs.rmSync(LOCK, { force: true });
  } catch {
    // no lock
  }
  try {
    fs.writeFileSync(LOCK, String(process.pid), { flag: 'wx' });
    return true;
  } catch {
    return false;
  }
}
function unlock(): void {
  try {
    if (Number(fs.readFileSync(LOCK, 'utf8')) === process.pid) fs.rmSync(LOCK, { force: true });
  } catch {
    // already gone
  }
}

async function waitForLock(maxMs: number): Promise<boolean> {
  for (const end = Date.now() + maxMs; !lock(); ) {
    if (Date.now() > end) return false;
    await new Promise((r) => setTimeout(r, 1000));
  }
  return true;
}

async function main(): Promise<void> {
  const cfg = loadConfig();
  const view = fs.readFileSync(VIEW, 'utf8');
  const certs = () => Math.max(0, ...cfg.clusters.map((c) => changedAt(c.certFile)));
  const once = async () => {
    const certsBefore = certs();
    const renewed = () => certs() !== certsBefore;
    const state = loadState();
    const data = await pass(cfg, state);
    const text = renderSidebar(data, view);
    const hash = String(text.length) + ':' + simpleHash(text);
    const now = Math.floor(Date.now() / 1000);
    const jobs = jobStates(data);
    const ends = saidEnds(data);
    const notices = JSON.stringify([
      data.notices.map((n) => [n.cluster, n.text, n.level]),
      Object.entries(data.queues).map(([c, q]) => [c, !!q.error, q.lanes.map((l) => [l.label, l.held, l.cap])]),
    ]);
    const viewHash = simpleHash(view);
    // --now: write at once, no waiting for a pause in input (after a change to the panel).
    const force = process.argv.includes('--now');
    const missing = !fs.existsSync(cfg.sidebarFile);
    const cleared = certCleared(state.writtenNotices, notices);
    const due = missing || force || cleared || (hash !== state.written && shouldWrite(state, jobs, notices, viewHash, now, ends));
    state.dueSince = due ? state.dueSince ?? now : null;
    if (due && (missing || force || cleared || now - state.dueSince! >= MAX_DEFER_SECONDS || await inputPaused(IDLE_WAIT_MS, renewed))) {
      fs.mkdirSync(path.dirname(cfg.sidebarFile), { recursive: true });
      // In place, not write-and-rename: cmux's hot reload watches the file itself.
      fs.writeFileSync(cfg.sidebarFile, text);
      Object.assign(state, { written: hash, writtenAt: now, writtenView: viewHash, writtenJobs: jobs, writtenNotices: notices, writtenEnds: ends, dueSince: null });
    }
    saveState(state);
    if (process.argv.includes('--print')) console.log(JSON.stringify(data, null, 1));
    return renewed();
  };
  // A manual --now waits for a running pass; launchd's next tick just skips.
  // A certificate renewed during a pass was missed by it: go again (once), not at the next tick.
  const locked = async () => {
    if (!(await waitForLock(process.argv.includes('--now') ? 90_000 : 0))) return;
    try {
      if (await once()) await once();
    } finally {
      unlock();
    }
  };
  if (!process.argv.includes('--watch')) return locked();
  for (;;) {
    await locked().catch((e) => console.error(new Date().toISOString(), e));
    await new Promise((r) => setTimeout(r, 30_000));
  }
}

function simpleHash(s: string): string {
  let h = 2166136261;
  for (let i = 0; i < s.length; i++) h = Math.imul(h ^ s.charCodeAt(i), 16777619);
  return (h >>> 0).toString(16);
}

if (process.argv[1] && fileURLToPath(import.meta.url) === fs.realpathSync(process.argv[1]))
  main().catch((e) => {
    console.error(new Date().toISOString(), e instanceof Error ? e.stack : e);
    process.exit(1);
  });
