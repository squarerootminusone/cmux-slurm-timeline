import { spawn } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { STATE_FILE, expandHome, loadConfig, type ClusterRule, type Config } from './config.ts';
import { parseEta } from './eta.ts';
import { appendLedger, foldLedger, jobKey, readLedger, type LedgerEvent } from './ledger.ts';
import { run, withPooling } from './slurm.ts';

/* cbatch, cqueue, ccancel, ccontrol: Slurm's sbatch, squeue, scancel and scontrol for threads in cmux,
   and the only way they submit, re-time and cancel jobs (scripts/hook.sh refuses the bare ones). Every
   call that touches a job appends to the ledger (src/ledger.ts) with the cmux workspace and terminal
   it ran in, so the panel knows each job's thread, purpose and ETA. bin/cbatch is the one entry point;
   the others are links to it, told apart by name. Options of their own are long only: sbatch's
   short ones (-c, -d, -e, -n) pass through. */

const ETA_HELP = `ETA: the whole job's run time ("25m", "1h20m"), its end on this Mac's clock ("16:40",
"Thu 02:10"), or both ("25m, done 16:40"). Estimate it from the closest finished run, not the
time limit; give a new one with \`ccontrol update ID --eta …\` whenever it moves.`;

export const USAGE: Record<string, string> = {
  cbatch: `cbatch: sbatch on a cluster, recorded for the cmux jobs panel.

  cbatch --cluster C --desc "what it is for" --eta ETA [--dir DIR] [SBATCH OPTIONS] SCRIPT [ARGS]
      sbatch on cluster C (in DIR there, else your home) over its configured ssh.
  cbatch --cluster C --desc "what it is for" --eta ETA -- ./submit.sh [ARGS]
      Runs a local script that submits (syncs code, then sbatch over ssh, …); every
      "Submitted batch job N" it prints is recorded. Use \`-- bash -c '…'\` for a pipeline.

  Clusters: \`cqueue --clusters\`. ${ETA_HELP}`,
  cqueue: `cqueue: this thread's Slurm jobs, as recorded by cbatch, with their last known state.

  cqueue            this thread's jobs of the last 14 days
  cqueue --all      every thread's
  cqueue --clusters the names --cluster takes`,
  ccancel: `ccancel: scancel, recorded for the cmux jobs panel.

  ccancel [--cluster C] ID…    (the cluster is looked up when one recorded job has the id)`,
  ccontrol: `ccontrol: scontrol on a cluster, and what a job is for and when it ends.

  ccontrol update ID… [--eta ETA] [--desc "what it is for"] [--cluster C]
      A new ETA or description. A job not recorded yet (submitted another way, a chain on the
      cluster) becomes this thread's: give --desc, --eta and --cluster.
  ccontrol [--cluster C] SCONTROL ARGS…
      scontrol there: \`ccontrol hold 296151\`, \`ccontrol update JobId=296151 TimeLimit=4:00:00 --eta 3h\`.
      The cluster is looked up from the job ids in ARGS when --cluster is not given.

  ${ETA_HELP}`,
};

class UsageError extends Error {}

export interface Opts {
  cluster?: string;
  desc?: string;
  eta?: string;
  dir?: string;
  all?: boolean;
  clusters?: boolean;
  help?: boolean;
  /** Everything else, in order: passed on to sbatch or scontrol, or job ids. */
  rest: string[];
  /** Everything after `--`: a local command. */
  cmd: string[] | null;
}

/** Our long options anywhere before `--`; everything else is kept in order for the Slurm command. */
export function parseArgs(argv: string[]): Opts {
  const o: Opts = { rest: [], cmd: null };
  const valued: Record<string, 'cluster' | 'desc' | 'eta' | 'dir'> = { '--cluster': 'cluster', '--desc': 'desc', '--eta': 'eta', '--dir': 'dir' };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]!;
    if (a === '--') {
      o.cmd = argv.slice(i + 1);
      break;
    }
    if (a === '--all') o.all = true;
    else if (a === '--clusters') o.clusters = true;
    else if (a === '--help') o.help = true;
    else {
      const eq = /^(--[\w-]+)=(.*)$/s.exec(a);
      const flag = valued[eq?.[1] ?? a];
      if (!flag) {
        o.rest.push(a);
        continue;
      }
      const v = eq ? eq[2] : argv[++i];
      if (v === undefined) throw new UsageError(`${a} needs a value`);
      o[flag] = v;
    }
  }
  return o;
}

/** A word for a POSIX shell, quoted only when it has to be. */
export const shq = (s: string): string => (/^[\w@%+=:,./-]+$/.test(s) ? s : `'${s.replace(/'/g, `'\\''`)}'`);

/** Job ids in what a submitting command printed: sbatch's own line, and a bare id per line as
    `--parsable` prints it. */
export function submittedIds(out: string): string[] {
  const ids = [...out.matchAll(/Submitted batch job (\d+)/g)].map((m) => m[1]!);
  for (const m of out.matchAll(/^\s*(\d{4,})(?:;[\w.-]+)?\s*$/gm)) ids.push(m[1]!);
  return [...new Set(ids)];
}

/** --job-name / -J in sbatch arguments. */
export function jobNameIn(args: string[]): string | null {
  for (let i = 0; i < args.length; i++) {
    const a = args[i]!;
    const m = /^(?:--job-name=|-J)(.+)$/.exec(a);
    if (m) return m[1]!;
    if ((a === '--job-name' || a === '-J') && args[i + 1]) return args[i + 1]!;
  }
  return null;
}

/** Job ids named in scontrol or scancel arguments: bare (`296151`, `296151_3`, `1,2`) or `JobId=N`. */
export function idsInArgs(args: string[]): string[] {
  const ids: string[] = [];
  for (const a of args) {
    const m = /^(?:jobid=)?(\d+(?:_\d+)?(?:,\d+(?:_\d+)?)*)$/i.exec(a);
    if (m) ids.push(...m[1]!.split(','));
  }
  return [...new Set(ids)];
}

const reachable = (cfg: Config) => cfg.clusters.filter((c) => c.exec?.length).map((c) => c.name);

function clusterRule(cfg: Config, name: string | undefined): ClusterRule {
  if (!name) throw new UsageError(`--cluster is required (one of: ${reachable(cfg).join(', ')})`);
  const rule = cfg.clusters.find((c) => c.name.toLowerCase() === name.toLowerCase());
  if (!rule?.exec?.length) throw new UsageError(`no cluster "${name}" with an exec command in ~/.config/cmux-jobs/config.json (known: ${reachable(cfg).join(', ')})`);
  return rule;
}

/* --cluster, else the one cluster where recorded jobs have these ids. */
function clusterFor(cfg: Config, given: string | undefined, ids: string[]): ClusterRule {
  if (given) return clusterRule(cfg, given);
  const jobs = [...foldLedger(readLedger()).values()];
  const where = new Set(ids.flatMap((id) => jobs.filter((j) => j.jobId === id.split('_')[0]).map((j) => j.cluster)));
  if (where.size !== 1) throw new UsageError(where.size ? `those ids are on ${[...where].join(' and ')}: give --cluster` : `no recorded job has ${ids.length ? 'those ids' : 'an id here'}: give --cluster (one of: ${reachable(cfg).join(', ')})`);
  return clusterRule(cfg, [...where][0]);
}

function here(): Pick<LedgerEvent, 'ws' | 'surface' | 'cwd'> {
  return {
    ws: process.env.CMUX_WORKSPACE_ID?.toUpperCase() || null,
    surface: process.env.CMUX_SURFACE_ID?.toUpperCase() || null,
    cwd: process.cwd(),
  };
}

function etaOf(text: string | undefined, now: number): LedgerEvent['eta'] {
  if (text === undefined) return undefined;
  const e = parseEta(text, now);
  if (!e) throw new UsageError(`cannot read the ETA "${text}": give a run time ("25m", "1h20m") and/or an end ("16:40", "Thu 02:10")`);
  const { at: _at, ...rest } = e;
  return rest;
}

/* Run a command, passing its output through as it comes, and keep it. */
function tee(argv: string[]): Promise<{ code: number; out: string }> {
  return new Promise((resolve) => {
    const p = spawn(argv[0]!, argv.slice(1), { stdio: ['inherit', 'pipe', 'pipe'] });
    let out = '';
    p.stdout.on('data', (d: Buffer) => {
      out += d;
      process.stdout.write(d);
    });
    p.stderr.on('data', (d: Buffer) => {
      out += d;
      process.stderr.write(d);
    });
    p.on('error', (e) => {
      process.stderr.write(`${argv[0]}: ${e.message}\n`);
      resolve({ code: 127, out });
    });
    p.on('close', (code) => resolve({ code: code ?? 1, out }));
  });
}

const remote = (rule: ClusterRule, command: string) => [...withPooling(rule.exec!.map(expandHome)), command];

function when(t: number): string {
  const d = new Date(t * 1000);
  const hm = `${String(d.getHours()).padStart(2, '0')}:${String(d.getMinutes()).padStart(2, '0')}`;
  return d.toDateString() === new Date().toDateString() ? hm : `${d.toDateString().slice(0, 3)} ${hm}`;
}

function describeEta(e: LedgerEvent['eta']): string {
  if (!e) return '';
  const parts = [];
  if (e.run !== undefined) parts.push(`~${e.run >= 3600 ? `${Math.floor(e.run / 3600)}h${String(Math.round((e.run % 3600) / 60)).padStart(2, '0')}m` : `${Math.round(e.run / 60)} min`} run`);
  if (e.done !== undefined) parts.push(`done ~${when(e.done)}`);
  return parts.join(', ');
}

async function cbatch(cfg: Config, o: Opts): Promise<number> {
  const rule = clusterRule(cfg, o.cluster);
  if (!o.desc?.trim()) throw new UsageError('--desc "what it is for" is required: the panel shows it on hover');
  if (!o.eta) throw new UsageError('--eta is required (a run time like "25m" or an end like "16:40"; change it later with `ccontrol update ID --eta …`)');
  const now = Math.floor(Date.now() / 1000);
  const eta = etaOf(o.eta, now);
  // `-- sbatch ARGS` is the same as ARGS.
  const local = o.cmd && o.cmd[0] !== 'sbatch' ? o.cmd : null;
  const args = o.cmd && !local ? [...o.rest, ...o.cmd.slice(1)] : o.rest;
  let ids: string[];
  let code: number;
  let name: string | null;
  if (!local) {
    if (!args.length) throw new UsageError('give the batch script: cbatch --cluster C --desc … --eta … [SBATCH OPTIONS] SCRIPT');
    name = jobNameIn(args);
    const sbatch = ['sbatch', ...(args.some((a) => a.startsWith('--parsable')) ? [] : ['--parsable']), ...args].map(shq).join(' ');
    const r = await run(remote(rule, o.dir ? `cd ${shq(o.dir)} && ${sbatch}` : sbatch), 120_000);
    process.stderr.write(r.err);
    ids = r.ok ? submittedIds(r.out) : [];
    if (!r.ok) process.stdout.write(r.out);
    code = r.ok ? 0 : 1;
  } else {
    if (o.dir) throw new UsageError('--dir is for sbatch on the cluster; a local script runs where you are');
    if (o.rest.length) throw new UsageError(`${o.rest[0]}: with a local script after --, give cbatch only --cluster, --desc and --eta`);
    const r = await tee(local);
    ids = submittedIds(r.out);
    code = r.code;
    name = path.basename(local.find((a, i) => i > 0 || !/^(bash|sh|zsh|python3?|uv|node)$/.test(a)) ?? local[0]!).replace(/\.\w+$/, '');
  }
  if (!ids.length) {
    process.stderr.write(`cbatch: no job id in the output, nothing recorded. If it did submit, record it: ccontrol update ID… --cluster ${rule.name} --desc … --eta …\n`);
    return code || 1;
  }
  appendLedger({ t: now, op: 'submit', cluster: rule.name, ids, ...here(), ...(name && { name }), desc: o.desc.trim(), eta });
  // sbatch --parsable printed bare ids; a script printed its own lines.
  if (!local) for (const id of ids) console.log(`Submitted batch job ${id} on ${rule.name}`);
  console.log(`cbatch: recorded ${ids.join(', ')} for this thread (${describeEta(eta)}). New ETA: ccontrol update ${ids.join(' ')} --eta …`);
  return code;
}

function cqueue(cfg: Config, o: Opts): number {
  if (o.clusters) {
    console.log(reachable(cfg).join('\n'));
    return 0;
  }
  const ws = here().ws;
  const jobs = [...foldLedger(readLedger(), Math.floor(Date.now() / 1000) - 14 * 86400).values()].filter((j) => o.all || j.ws === ws);
  let polls: Record<string, { jobs?: Record<string, { state: string; raw?: string }> }> = {};
  try {
    polls = (JSON.parse(fs.readFileSync(STATE_FILE, 'utf8')) as { polls?: typeof polls }).polls ?? {};
  } catch {
    // no poll yet
  }
  if (!jobs.length) {
    console.log(o.all ? 'No jobs recorded in the last 14 days.' : 'No jobs recorded for this thread in the last 14 days (--all for every thread).');
    return 0;
  }
  for (const j of jobs.sort((a, b) => a.at - b.at)) {
    const p = polls[j.cluster]?.jobs?.[j.jobId];
    const state = p ? (p.raw ?? p.state).toLowerCase() : j.cancelledAt ? 'cancelled' : 'not polled yet';
    const eta = j.eta ? `, ETA ${describeEta(j.eta)} (said ${when(j.eta.at)})` : '';
    console.log(`${j.cluster} ${j.jobId}  ${j.name || '-'}  [${state}]  recorded ${when(j.at)}${eta}${j.description ? `\n    ${j.description}` : ''}`);
  }
  return 0;
}

async function ccancel(cfg: Config, o: Opts): Promise<number> {
  const ids = idsInArgs(o.rest);
  if (!ids.length) throw new UsageError('give the job ids: ccancel [--cluster C] ID…');
  const rule = clusterFor(cfg, o.cluster, ids);
  const r = await run(remote(rule, ['scancel', ...o.rest].map(shq).join(' ')), 60_000);
  process.stdout.write(r.out);
  process.stderr.write(r.err);
  if (!r.ok) return 1;
  // scancel exits 0 on an id it does not know, saying so on stderr.
  const failed = new Set([...r.err.matchAll(/job id (\d+(?:_\d+)?)/gi)].map((m) => m[1]!));
  const done = ids.filter((id) => !failed.has(id));
  if (done.length) {
    appendLedger({ t: Math.floor(Date.now() / 1000), op: 'cancel', cluster: rule.name, ids: done.map((id) => id.split('_')[0]!), ...here() });
    console.log(`ccancel: cancelled ${done.join(', ')} on ${rule.name}.`);
  }
  return done.length === ids.length ? 0 : 1;
}

async function ccontrol(cfg: Config, o: Opts): Promise<number> {
  if (!o.rest.length) throw new UsageError('give a command: ccontrol update ID… --eta …, or scontrol arguments');
  const ids = idsInArgs(o.rest);
  // `update` with only job ids and our options is about the panel only; anything else goes to scontrol.
  const ours = o.rest[0]!.toLowerCase() === 'update' && o.rest.slice(1).every((a) => /^\d+(?:_\d+)?(?:,\d+(?:_\d+)?)*$/.test(a));
  if (ours && !ids.length) throw new UsageError('give the job ids: ccontrol update ID… --eta …');
  if (ours && !o.desc && !o.eta) throw new UsageError('nothing to change: give --eta or --desc (or scontrol fields, as in `update JobId=N TimeLimit=…`)');
  const now = Math.floor(Date.now() / 1000);
  const eta = etaOf(o.eta, now);
  const base = ids.map((id) => id.split('_')[0]!);
  const known = foldLedger(readLedger());
  let rule: ClusterRule;
  if (o.cluster) rule = clusterRule(cfg, o.cluster);
  else if (ids.length) rule = clusterFor(cfg, undefined, ids);
  else throw new UsageError(`give --cluster (one of: ${reachable(cfg).join(', ')})`);
  const fresh = base.filter((id) => !known.has(jobKey(rule.name, id)));
  if ((o.desc || o.eta) && fresh.length && !o.desc) throw new UsageError(`${fresh.join(', ')} not recorded yet: give --desc "what it is for" too`);
  if (!ours) {
    const r = await tee(remote(rule, ['scontrol', ...o.rest].map(shq).join(' ')));
    if (r.code) return r.code;
  }
  if (o.desc || o.eta) {
    if (!base.length) throw new UsageError('--eta and --desc need job ids in the arguments');
    appendLedger({ t: now, op: 'set', cluster: rule.name, ids: base, ...here(), ...(o.desc && { desc: o.desc.trim() }), ...(eta && { eta }) });
    console.log(`ccontrol: ${fresh.length ? `recorded ${fresh.join(', ')} for this thread` : `updated ${base.join(', ')}`}${eta ? ` (${describeEta(eta)})` : ''}.`);
  }
  return 0;
}

export async function main(command: string, argv: string[]): Promise<number> {
  const usage = USAGE[command];
  if (!usage) {
    console.error(`unknown command ${command}: one of ${Object.keys(USAGE).join(', ')}`);
    return 2;
  }
  try {
    const o = parseArgs(argv);
    if (o.help || (!argv.length && command !== 'cqueue')) {
      console.log(usage);
      return o.help ? 0 : 2;
    }
    const cfg = loadConfig();
    switch (command) {
      case 'cbatch': return await cbatch(cfg, o);
      case 'cqueue': return cqueue(cfg, o);
      case 'ccancel': return await ccancel(cfg, o);
      default: return await ccontrol(cfg, o);
    }
  } catch (e) {
    if (!(e instanceof UsageError)) throw e;
    console.error(`${command}: ${e.message}\nRun \`${command} --help\` for usage.`);
    return 2;
  }
}

// bin/cbatch passes the name it was called by first.
if (process.argv[1] && fileURLToPath(import.meta.url) === fs.realpathSync(process.argv[1]))
  main(process.argv[2] ?? '', process.argv.slice(3)).then((code) => process.exit(code), (e) => {
    console.error(`${process.argv[2]}: ${e instanceof Error ? e.message : e}`);
    process.exit(1);
  });
