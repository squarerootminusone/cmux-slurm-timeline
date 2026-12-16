import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { assemble, clusterOfRun, clusterOfSub, type ClusterPoll, type ThreadInput } from './assemble.ts';
import { openThreads } from './cmux.ts';
import { fetchBoard, resolveRef, type Board } from './cockpit.ts';
import { CONFIG_DIR, STATE_FILE, expandHome, loadConfig, type Config } from './config.ts';
import type { SaidEta } from './eta.ts';
import { appendHistory } from './history.ts';
import { pollQueues, type ClusterQueues } from './queues.ts';
import { pollSlurm, run } from './slurm.ts';
import { attribute, pollRoster, scriptOf, type Attribution, type ClusterRoster, type ThreadCmds } from './roster.ts';
import { scanTranscript, type Submission, type TranscriptState } from './transcripts.ts';
import type { PanelData, PanelNotice } from './types.ts';

/* One pass: read threads, scan transcripts, poll schedulers that are due, write the panel.
   launchd runs it every 30 s and when an ssh certificate changes; `--watch` loops in the foreground for debugging. */

interface State {
  /** Bumped when transcript parsing changes, so the next pass re-reads every transcript. */
  version: number;
  transcripts: Record<string, TranscriptState>;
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
  /** `${cluster}#${id}` → the workspace a job no transcript printed was tied to, and how: kept, as
      the commands that tied it are kept a day only. */
  ties?: Record<string, Omit<Attribution, 'thread'> & { ws: string }>;
  /** After a re-read (STATE_VERSION bump): per transcript, the submissions no cluster had rejected
      as unknown, merged back in once that transcript is read again. A re-read cannot find some
      of them (ids read from a background task's output file, deleted since). */
  carried?: Record<string, Submission[]>;
  /** When the panel became due for a write that is waiting for a pause in input. */
  dueSince: number | null;
}

const HERE = path.dirname(fileURLToPath(import.meta.url));
const VIEW = path.join(HERE, '..', 'dist', 'view.js');

const STATE_VERSION = 18;

function loadState(): State {
  const fresh: State = {
    version: STATE_VERSION, transcripts: {}, polls: {}, adopted: {}, colors: {}, queues: {}, rosters: {},
    written: '', writtenAt: 0, writtenView: '', writtenJobs: {}, writtenNotices: '', writtenEnds: {}, dueSince: null,
  };
  try {
    const s = { ...fresh, ...JSON.parse(fs.readFileSync(STATE_FILE, 'utf8')) } as State;
    // Re-read transcripts and re-ask clusters (for fields older polls did not fetch); colours stay.
    // Adopted follow-ups stay: once they start, squeue no longer shows what they waited on.
    if (s.version !== STATE_VERSION) {
      // Everything no cluster has rejected as unknown (a misread number, another cluster's id).
      const rejected = new Set(Object.values(s.polls ?? {}).flatMap((p) => Object.keys(p.missing ?? {})));
      s.carried = Object.fromEntries(Object.entries(s.transcripts ?? {}).map(([f, t]) => [f, (t.subs ?? []).filter((x) => !rejected.has(x.jobId))]));
      Object.assign(s, { version: STATE_VERSION, transcripts: {}, polls: {} });
    }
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

/* How to run a query on a cluster: the configured command, else the ssh prefix of the newest
   submission that had one, or its wrapper script if the config trusts wrappers. */
function execFor(cfg: Config, cluster: string, subs: Submission[]): string[] | null {
  const rule = cfg.clusters.find((c) => c.name === cluster);
  if (rule?.exec?.length) return rule.exec.map(expandHome);
  for (const s of [...subs].sort((a, b) => b.at - a.at)) {
    if (s.ssh) return s.ssh;
    if (cfg.trustWrappers && s.wrapper && fs.existsSync(s.wrapper)) return [s.wrapper];
  }
  return null;
}

/* Jobs adopted because they wait on one of these submissions join the same thread, submitted
   the same way (so the same cluster and the same way in). Chains are followed to the end. */
export function withFollowers(subs: Submission[], adopted: Record<string, Record<string, string>>, cfg: Config): Submission[] {
  const out = [...subs];
  const have = new Set(subs.map((s) => s.jobId));
  for (let i = 0; i < out.length; i++) {
    const parent = out[i]!;
    const kids = adopted[clusterOfSub(parent, cfg.clusters)] ?? {};
    for (const [child, p] of Object.entries(kids))
      if (p === parent.jobId && !have.has(child)) {
        have.add(child);
        out.push({ ...parent, jobId: child, name: 'follow-up', description: `Runs after job ${parent.jobId}` });
      }
  }
  return out;
}

function latestEtas(all: Record<string, SaidEta>[]): Record<string, SaidEta> {
  const out: Record<string, SaidEta> = {};
  for (const etas of all) for (const [id, e] of Object.entries(etas)) if (e.at > (out[id]?.at ?? -1)) out[id] = e;
  return out;
}

export const OTHER_THREAD = 'other';
const ROSTER_RETRY_SECONDS = 900;

/* `<session>.jsonl` → `<session>/subagents/agent-*.jsonl` written in the last week. */
export function subagentsOf(transcript: string): string[] {
  const dir = path.join(transcript.replace(/\.jsonl$/, ''), 'subagents');
  try {
    const week = Date.now() - 7 * 86400_000;
    return fs.readdirSync(dir).filter((n) => /^agent-[\w-]+\.jsonl$/.test(n)).map((n) => path.join(dir, n)).filter((p) => fs.statSync(p).mtimeMs > week);
  } catch {
    return [];
  }
}

/* Each open thread's commands that may have reached a cluster, with the terminal that ran them;
   one still running (a submit and then a wait loop) up to now. */
const cmdsOf = (state: State, open: Awaited<ReturnType<typeof openThreads>>, threads: ThreadInput[], now: number): ThreadCmds[] =>
  open.map((t, i) => ({
    surfaceId: threads[i]!.surfaceId,
    cmds: t.transcripts.flatMap((f) => [...(state.transcripts[f]?.cmds ?? []), ...Object.values(state.transcripts[f]?.running ?? {}).map((c) => ({ ...c, end: now }))]
      .map((c) => ({ ...c, surfaceId: t.surfaces[f] ?? null }))),
  }));

/* Ask each reachable cluster for your jobs, every pollSeconds and at once after a thread ran sbatch:
   alongside the pass's other queries (a cluster that does not answer must not hold the panel up),
   so the answer is used from the next pass on. */
function pollRosters(cfg: Config, state: State, threads: ThreadInput[], open: Awaited<ReturnType<typeof openThreads>>, now: number): Promise<unknown> {
  const lookback = now - cfg.lookbackDays * 86400;
  const rosters = (state.rosters ??= {});
  const subsOf = new Map<string, Submission[]>();
  for (const t of threads) for (const s of t.subs) {
    const c = clusterOfSub(s, cfg.clusters);
    if (c !== 'unknown') subsOf.set(c, [...(subsOf.get(c) ?? []), s]);
  }
  const clusters = new Set([...cfg.clusters.filter((c) => c.exec?.length).map((c) => c.name), ...subsOf.keys()]);
  for (const c of Object.keys(rosters)) if (!clusters.has(c)) delete rosters[c];
  const cmds = cmdsOf(state, open, threads, now);
  // Finished since the last answer, or started since (one still running counts up to now).
  const ranSbatch = (since: number) =>
    cmds.some((t) => t.cmds.some((c) => (c.end < now ? c.end : c.start) > since && /\bsbatch\b/.test(c.text))) || threads.some((t) => t.subs.some((s) => s.at > since));
  return Promise.all([...clusters].map(async (cluster) => {
    const r = (rosters[cluster] ??= { at: 0, okAt: null, error: null, jobs: {} });
    const rule = cfg.clusters.find((c) => c.name === cluster);
    // A cluster that did not answer is asked again after a quarter of an hour, or a renewed certificate.
    const due = r.error ? now - r.at >= ROSTER_RETRY_SECONDS || changedAt(rule?.certFile) >= r.at : now - r.at >= cfg.pollSeconds || (r.okAt !== null && ranSbatch(r.at));
    if (!due) return;
    const exec = rule?.exec?.length ? rule.exec.map(expandHome) : execFor(cfg, cluster, subsOf.get(cluster) ?? []);
    if (!exec) return;
    r.at = now;
    const res = await pollRoster(exec, r.okAt === null ? now - lookback : now - r.okAt + 600);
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

/* Put each job of the clusters' lists that no transcript printed with the thread most likely to
   have submitted it (src/roster.ts), and the rest that are live or recent under "Other jobs". */
function addRosterJobs(cfg: Config, state: State, threads: ThreadInput[], open: Awaited<ReturnType<typeof openThreads>>, now: number): void {
  const lookback = now - cfg.lookbackDays * 86400;
  const rosters = state.rosters ?? {};
  const ties = (state.ties ??= {});
  const live = Object.fromEntries(Object.entries(rosters).filter(([, r]) => r.okAt !== null).map(([c, r]) => [c, r.jobs]));
  const index = new Map(threads.map((t, i) => [t.workspaceId, i]));
  // Printed in a transcript, or tied on an earlier pass (the commands that tied it may be gone).
  const owned = new Map<string, number>();
  threads.forEach((t, i) => { for (const s of t.subs) owned.set(`${clusterOfSub(s, cfg.clusters)}#${s.jobId}`, i); });
  const printed = new Set(owned.keys());
  for (const [key, t] of Object.entries(ties)) {
    const [cluster, id] = key.split('#') as [string, string];
    // Gone from the cluster's list (past the lookback), or now printed: forgotten.
    if (!live[cluster]?.[id] || printed.has(key)) delete ties[key];
    else if (index.has(t.ws)) owned.set(key, index.get(t.ws)!);
  }
  for (const [key, a] of attribute(live, owned, cmdsOf(state, open, threads, now), cfg.clusters)) {
    const { thread, ...tie } = a;
    ties[key] = { ...tie, ws: threads[thread]!.workspaceId };
  }
  const others: Submission[] = [];
  for (const [cluster, jobs] of Object.entries(live))
    for (const j of Object.values(jobs)) {
      const key = `${cluster}#${j.id}`;
      if (printed.has(key) || j.submit < lookback) continue;
      const t = ties[key];
      const at = t ? index.get(t.ws) : undefined;
      const sub: Submission & { surfaceId?: string | null } = {
        jobId: j.id, at: j.submit, cmd: j.line, name: j.name, ssh: null, wrapper: null, via: null, target: '', cluster, how: at !== undefined ? t!.how : 'none',
        description: at === undefined ? `No open thread submitted it${scriptOf(j.line) ? `: ${scriptOf(j.line)}` : ''} in ${j.wd.replace(/\/+$/, '').split('/').slice(-2).join('/')}`
          : t!.how === 'time' ? t!.description
          : t!.how === 'dependency' ? `Runs after job ${t!.from}`
          : `Probably this thread's: same script and folder as its job ${t!.from}`,
        surfaceId: t?.surfaceId ?? null,
      };
      if (at !== undefined) threads[at]!.subs.push(sub);
      else if (j.state === 'queued' || j.state === 'running' || (j.end ?? 0) >= now - cfg.recent * 3600) others.push(sub);
    }
  // A cluster that does not answer says so through its job poll, when a thread has jobs there.
  if (others.length) threads.push({ workspaceId: OTHER_THREAD, title: 'Other jobs', surfaceId: null, subs: others, refs: [] });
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

export async function pass(cfg: Config, state: State, now = Math.floor(Date.now() / 1000)): Promise<PanelData> {
  const notices: PanelNotice[] = [];
  const open = await openThreads(cfg.cmux);
  // A thread's subagents keep transcripts of their own beside it: their jobs are the thread's.
  for (const t of open)
    for (const f of [...t.transcripts])
      for (const a of subagentsOf(f)) if (!t.transcripts.includes(a)) {
        t.transcripts.push(a);
        t.surfaces[a] = t.surfaces[f] ?? null;
      }

  // Transcripts: read only what was appended; forget files no open thread uses.
  const live = new Set(open.flatMap((t) => t.transcripts));
  for (const f of Object.keys(state.transcripts)) if (!live.has(f)) delete state.transcripts[f];
  for (const f of live) {
    const st = (state.transcripts[f] = scanTranscript(f, state.transcripts[f]));
    const kept = state.carried?.[f];
    if (kept) {
      const have = new Set(st.subs.map((x) => x.jobId));
      st.subs.push(...kept.filter((x) => !have.has(x.jobId)));
      st.subs.sort((a, b) => a.at - b.at);
      delete state.carried![f];
    }
  }
  // Carried submissions of transcripts no longer open are dropped with them.
  if (state.carried) for (const f of Object.keys(state.carried)) if (!live.has(f)) delete state.carried[f];

  const lookback = now - cfg.lookbackDays * 86400;
  const threads: ThreadInput[] = open.map((t) => ({
    workspaceId: t.workspaceId,
    title: t.title,
    surfaceId: t.surfaceId,
    subs: withFollowers(t.transcripts.flatMap((f) => (state.transcripts[f]?.subs ?? []).map((s) => ({ ...s, surfaceId: t.surfaces[f] }))).filter((s) => s.at >= lookback), state.adopted, cfg),
    refs: t.transcripts.flatMap((f) => (state.transcripts[f]?.refs ?? []).map((r) => ({ ...r, surfaceId: t.surfaces[f] }))),
    etas: latestEtas(t.transcripts.map((f) => state.transcripts[f]?.etas ?? {})),
  }));

  const rosterPolls = pollRosters(cfg, state, threads, open, now);
  addRosterJobs(cfg, state, threads, open, now);

  let board: Board | null = null;
  if (cfg.cockpit) {
    const b = await fetchBoard(cfg.cockpit).catch((e: Error) => ({ error: `cockpit: ${e.message}` }));
    if ('board' in b) board = b.board;
    else notices.push({ cluster: 'cockpit', level: 'warn', text: b.error });
  }

  // Which job ids to ask each cluster about: submissions not known to be over, and the
  // allocations that referenced cockpit runs live in.
  const wanted = new Map<string, { ids: Set<string>; all: Set<string>; subs: Submission[]; fresh: boolean }>();
  const want = (cluster: string, id: string, sub?: Submission) => {
    const w = wanted.get(cluster) ?? { ids: new Set<string>(), all: new Set<string>(), subs: [], fresh: false };
    w.all.add(id);
    const known = state.polls[cluster]?.jobs[id];
    const missing = state.polls[cluster]?.missing?.[id];
    if (!missing && (!known || known.state === 'running' || known.state === 'queued')) w.ids.add(id);
    // An id the cluster has never been asked about is polled on this pass, not after pollSeconds.
    if (!missing && !known) w.fresh = true;
    if (sub) w.subs.push(sub);
    wanted.set(cluster, w);
  };
  for (const t of threads) {
    for (const s of t.subs) {
      // Nowhere to ask: no ssh host, wrapper or cluster pattern says where it ran.
      const c = clusterOfSub(s, cfg.clusters);
      if (c !== 'unknown') want(c, s.jobId, s);
    }
    if (board)
      for (const ref of t.refs) {
        const r = resolveRef(board, ref.target, ref.experiment);
        const c = r?.jobId ? clusterOfRun(r, cfg.clusters) : null;
        if (r?.jobId && c && (r.status === 'running' || r.status === 'setting-up')) want(c, r.jobId);
      }
  }

  // Queues: every cluster with a way in, polled jobs or not, every queueSeconds.
  const probes = new Map<string, string[]>();
  for (const rule of cfg.clusters) if (rule.exec?.length && rule.queues !== false) probes.set(rule.name, rule.exec.map(expandHome));
  for (const [cluster, w] of wanted) if (!probes.has(cluster) && cfg.clusters.find((c) => c.name === cluster)?.queues !== false) {
    const exec = execFor(cfg, cluster, w.subs);
    if (exec) probes.set(cluster, exec);
  }
  for (const c of Object.keys(state.queues)) if (!probes.has(c)) delete state.queues[c];
  const queueProbes = [...probes].map(async ([cluster, exec]) => {
    const q = (state.queues[cluster] ??= { at: 0, okAt: null, error: null, lanes: [] });
    const rule = cfg.clusters.find((c) => c.name === cluster);
    // A renewed certificate may be what a failing probe was waiting for: ask again at once.
    if (now - q.at < cfg.queueSeconds && !(q.error && changedAt(rule?.certFile) >= q.at)) return;
    q.at = now;
    const res = await pollQueues(exec, rule?.lanes);
    if ('error' in res) q.error = res.error;
    else {
      Object.assign(q, { okAt: now, error: null, lanes: res.lanes });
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
      const exec = execFor(cfg, cluster, w.subs);
      prev.at = now;
      if (!exec) {
        prev.error = 'no way to reach it: add an exec command for it in config.json';
        return;
      }
      const owned = new Set([...w.ids, ...w.subs.map((s) => s.jobId), ...Object.keys(prev.jobs)]);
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
