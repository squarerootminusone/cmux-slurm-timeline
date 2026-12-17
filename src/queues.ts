import { run, USAGE_QUERY, USAGE_SPLIT, withPooling } from './slurm.ts';
import { parseUsage, SIZES_SPLIT, type UsageSpan } from './usage.ts';

/* Queues per cluster: how long a new job would wait now (`sbatch --test-only`, which submits
   nothing), and how many jobs you run there against your per-user cap. Two lanes by default:
   `debug` (a partition named debug, else a QOS named debug you may use) and `normal` (the default
   partition). A cluster rule's `lanes` replaces lanes of the same label or adds new ones; a lane
   with no args is dropped. */

export interface LaneRule {
  label: string;
  /** sbatch options that put a job in this lane, e.g. ["-p", "h100", "-q", "gpuq"]. */
  args: string[];
}

export interface QueueLane {
  label: string;
  /** Partition and QOS, for the tooltip. */
  where: string;
  /** Expected start of a one-node test job asked at `at`; null with `err` when there is no estimate. */
  start: number | null;
  err: string;
  /** What the cap counts, how much of it you hold, and the cap; cap null = no per-user cap. */
  unit: 'jobs' | 'gpus' | 'nodes';
  held: number;
  cap: number | null;
  /** Jobs running and waiting in the cap's scope (or the lane's, without a cap). */
  running: number;
  pending: number;
  /** Per-user submit cap (running + pending), if any. */
  submitCap: number | null;
}

export interface ClusterQueues {
  at: number;
  okAt: number | null;
  error: string | null;
  lanes: QueueLane[];
  /** Your allocations for node-hours, as of okAt. */
  usage?: UsageSpan[];
  /** How many jobs of yours the cluster listed, as of okAt. */
  mine?: number;
}

/* Lane counts sit above the jobs' own bars, which follow pollSeconds: while you have jobs on a
   cluster (by its last listing, or live in a thread) its lanes are asked about as often, so the
   counts don't trail the bars by up to queueSeconds. An idle cluster waits queueSeconds. */
export function queueDue(q: Pick<ClusterQueues, 'at' | 'mine'>, now: number, every: { pollSeconds: number; queueSeconds: number }, live: boolean): boolean {
  const busy = live || (q.mine ?? 0) > 0;
  return now - q.at >= (busy ? Math.min(every.pollSeconds, every.queueSeconds) : every.queueSeconds);
}

const SPLIT = '@@cmux-jobs-q@@';
const TEST_SPLIT = '@@cmux-jobs-t@@';

export const INFO_QUERY = [
  'export SLURM_TIME_FORMAT=%s',
  'scontrol show partition -o 2>/dev/null',
  `echo ${SPLIT}`,
  'sacctmgr -n -P show qos format=Name,MaxJobsPU,MaxSubmitPU,MaxTRESPU 2>/dev/null',
  `echo ${SPLIT}`,
  'sacctmgr -n -P show assoc user="$USER" format=Partition,QOS,DefaultQOS,Account 2>/dev/null',
  `echo ${SPLIT}`,
  `squeue -h -u "$USER" -o '%A|%P|%q|%T|%D' 2>/dev/null`,
  `echo ${SPLIT}`,
  'sacct -X -n -P -u "$USER" -s R --format=JobIDRaw,AllocTRES 2>/dev/null',
  `echo ${SPLIT}`,
  `sinfo -h -o '%P|%G' 2>/dev/null`,
  `echo ${SPLIT}`,
  'sacctmgr -n -P show user "$USER" format=DefaultAccount 2>/dev/null',
  `echo ${SPLIT}`,
  // Cluster-wide load, for the history: nodes allocated/idle/other/total, and everyone's jobs
  // running and pending per partition (counted there, so a busy queue sends back a few lines).
  `sinfo -h -o '%R|%F' 2>/dev/null`,
  `echo ${SPLIT}`,
  `squeue -h -t R,PD -o '%P|%T' 2>/dev/null | awk '{c[$0]++} END {for (k in c) print k "|" c[k]}'`,
  `echo ${USAGE_SPLIT}`,
  USAGE_QUERY,
].join('; ');

interface Partition { name: string; isDefault: boolean; up: boolean; qos: string | null; gpus: boolean }
interface Qos { maxJobs: number | null; maxSubmit: number | null; gpus: number | null; nodes: number | null }
/** One partition's load: nodes by state, and everyone's jobs. */
/** running/pending are null where squeue shows only your own jobs (PrivateData=jobs). */
export interface PartitionLoad { alloc: number; idle: number; other: number; total: number; running: number | null; pending: number | null }

interface MyJob { id: string; partitions: string[]; qos: string; state: string; nodes: number; gpus: number }

export interface ClusterInfo {
  partitions: Partition[];
  qos: Map<string, Qos>;
  /** QOS names your associations allow, and the default QOS. */
  allowed: Set<string>;
  defaultQos: string;
  /** Default QOS per account: an association's own, which may differ from the first one's. */
  defaultQosOf: Map<string, string>;
  /** Your default account, else the first non-root one: some clusters refuse any job without -A. */
  account: string | null;
  jobs: MyJob[];
  load: Record<string, PartitionLoad>;
}

const num = (s: string | undefined): number | null => (s && /^\d+$/.test(s.trim()) ? +s : null);
const tres = (s: string, key: RegExp): number | null => {
  const m = key.exec(s);
  return m ? +m[1]! : null;
};

export function parseInfo(out: string): ClusterInfo {
  const [parts = '', qosText = '', assoc = '', queue = '', running = '', sinfo = '', defAcct = '', nodes = '', everyone = ''] = out.split(SPLIT);
  const gpuParts = new Set<string>();
  for (const line of sinfo.split('\n')) {
    const [p, g = ''] = line.trim().split('|');
    if (p && /gpu/.test(g)) gpuParts.add(p.replace(/\*$/, ''));
  }
  const partitions: Partition[] = [];
  for (const line of parts.split('\n')) {
    const name = /PartitionName=(\S+)/.exec(line)?.[1];
    if (!name) continue;
    const qos = /\bQoS=(\S+)/.exec(line)?.[1];
    partitions.push({
      name,
      isDefault: /\bDefault=YES\b/.test(line),
      up: !/\bState=(?!UP\b)/.test(line),
      qos: qos && qos !== 'N/A' ? qos : null,
      gpus: gpuParts.has(name),
    });
  }
  const qos = new Map<string, Qos>();
  for (const line of qosText.split('\n')) {
    const [name, maxJobs, maxSubmit, perUser = ''] = line.trim().split('|');
    if (!name) continue;
    qos.set(name, {
      maxJobs: num(maxJobs),
      maxSubmit: num(maxSubmit),
      gpus: tres(perUser, /gres\/gpu(?::[\w-]+)?=(\d+)/),
      nodes: tres(perUser, /(?:^|,)node=(\d+)/),
    });
  }
  const allowed = new Set<string>();
  let defaultQos = '';
  const def0 = defAcct.trim().split('\n')[0]?.trim();
  let account: string | null = def0 && def0 !== 'root' ? def0 : null;
  const defaultQosOf = new Map<string, string>();
  for (const line of assoc.split('\n')) {
    const [, list = '', def = '', acct = ''] = line.trim().split('|');
    if (acct && acct !== 'root' && !account) account = acct;
    if (acct && def && !defaultQosOf.has(acct)) defaultQosOf.set(acct, def);
    for (const q of list.split(',')) if (q) allowed.add(q);
    if (def && !defaultQos) defaultQos = def;
  }
  const gpusOf = new Map<string, number>();
  for (const line of running.split('\n')) {
    const [id, t = ''] = line.trim().split('|');
    if (id) gpusOf.set(id, tres(t, /gres\/gpu(?::[\w-]+)?=(\d+)/) ?? 0);
  }
  const jobs: MyJob[] = [];
  for (const line of queue.split('\n')) {
    const [id, p = '', q = '', state = '', nodes = ''] = line.trim().split('|');
    if (!id || !state) continue;
    jobs.push({ id, partitions: p.split(','), qos: q, state, nodes: num(nodes) ?? 1, gpus: gpusOf.get(id) ?? 0 });
  }
  const load: Record<string, PartitionLoad> = {};
  const at = (p: string) => (load[p] ??= { alloc: 0, idle: 0, other: 0, total: 0, running: 0, pending: 0 });
  for (const line of nodes.split('\n')) {
    const [p, f = ''] = line.trim().split('|');
    const n = f.split('/').map(Number);
    if (!p || n.length !== 4 || n.some((x) => !Number.isFinite(x))) continue;
    Object.assign(at(p), { alloc: n[0], idle: n[1], other: n[2], total: n[3] });
  }
  let seen = 0;
  for (const line of everyone.split('\n')) {
    const [p, state = '', count = ''] = line.trim().split('|');
    const n = Number(count);
    if (!p || !Number.isFinite(n)) continue;
    // A job pending on several partitions counts once, on the first.
    const l = at(p.split(',')[0]!);
    if (state === 'RUNNING') l.running! += n;
    else if (state === 'PENDING') l.pending! += n;
    seen += n;
  }
  // Nobody's jobs, or only yours: the cluster hides the others, so the counts say nothing.
  if (seen <= jobs.length) for (const l of Object.values(load)) Object.assign(l, { running: null, pending: null });
  return { load, partitions, qos, allowed, defaultQos: (account && defaultQosOf.get(account)) || defaultQos || [...allowed][0] || 'normal', defaultQosOf, account, jobs };
}

/* `-p x`, `--partition=x`, `-q x`, `--qos x`. */
export function optionOf(args: string[], short: string, long: string): string | null {
  for (let i = 0; i < args.length; i++) {
    const a = args[i]!;
    if (a === short || a === long) return args[i + 1] ?? null;
    if (a.startsWith(long + '=')) return a.slice(long.length + 1);
    if (a.startsWith(short) && a.length > short.length && !a.startsWith('--')) return a.slice(short.length);
  }
  return null;
}

export function lanesFor(info: ClusterInfo, overrides: LaneRule[] = []): LaneRule[] {
  const lanes: LaneRule[] = [];
  const debugPart = info.partitions.find((p) => p.up && /^debug/i.test(p.name));
  if (debugPart) lanes.push({ label: 'debug', args: ['-p', debugPart.name] });
  else if (info.allowed.has('debug')) lanes.push({ label: 'debug', args: ['-q', 'debug'] });
  const def = info.partitions.find((p) => p.isDefault);
  if (def && def !== debugPart) lanes.push({ label: 'normal', args: ['-p', def.name] });
  for (const o of overrides) {
    const i = lanes.findIndex((l) => l.label === o.label);
    if (i >= 0) lanes.splice(i, 1);
    if (o.args.length) lanes.splice(i >= 0 ? i : lanes.length, 0, o);
  }
  // A lane that names no partition needs a default one to land in.
  return lanes.filter((l) => def || optionOf(l.args, '-p', '--partition') !== null);
}

/* The command that asks for each lane's start estimate, one test job each. */
export function testQuery(info: ClusterInfo, lanes: LaneRule[]): string {
  const shq = (s: string) => `'${s.replace(/'/g, `'\\''`)}'`;
  const parts = ['export SLURM_TIME_FORMAT=%s'];
  for (const l of lanes) {
    const p = optionOf(l.args, '-p', '--partition') ?? info.partitions.find((x) => x.isDefault)?.name;
    const askedGpus = l.args.some((a) => /^--(gres|gpus)/.test(a) || a === '-G');
    const gpu = !askedGpus && info.partitions.find((x) => x.name === p)?.gpus ? ['--gres=gpu:1'] : [];
    const acct = info.account && optionOf(l.args, '-A', '--account') === null ? ['-A', info.account] : [];
    // No -N 1: one task takes one node anyway, and some clusters refuse -N without a default partition.
    const argv = ['sbatch', '--test-only', '-J', 'cmux-jobs-probe', ...acct, ...gpu, ...l.args, '--wrap=true'];
    // Not just the tail: some sites print a cost table around the start estimate.
    parts.push(`${argv.map(shq).join(' ')} 2>&1 | head -n 40`, `echo ${TEST_SPLIT}`);
  }
  return parts.join('; ');
}

/* `sbatch: Job 123 to start at 1765730000 using 288 processors on nodes x in partition debug`. */
export function parseTest(out: string): { start: number | null; err: string } {
  const at = /to start at (\S+)/.exec(out)?.[1];
  if (at) {
    const n = /^\d{9,}$/.test(at) ? +at : Math.floor(Date.parse(at) / 1000);
    if (Number.isFinite(n) && n > 0) return { start: n, err: '' };
  }
  // A submit filter prints its reason on a line of its own before "cli_filter plugin terminated".
  const lines = out.split('\n').map((l) => l.trim()).filter(Boolean);
  const err = lines.find((l) => /^error:/i.test(l))?.replace(/^error:\s*/i, '')
    ?? lines.map((l) => /error:\s*(.+)/.exec(l)?.[1]).find(Boolean) ?? lines.pop() ?? '';
  return { start: null, err: err.slice(0, 120) || 'no estimate' };
}

/* Your use of a lane against the first per-user cap that applies: the partition's QOS overrides
   the job's QOS, as in Slurm. A partition QOS counts jobs in that partition; a job QOS counts
   jobs under it wherever they run. */
export function laneUse(info: ClusterInfo, lane: LaneRule): Omit<QueueLane, 'start' | 'err' | 'label'> {
  const pName = optionOf(lane.args, '-p', '--partition') ?? info.partitions.find((x) => x.isDefault)?.name ?? '';
  const part = info.partitions.find((x) => x.name === pName);
  const jobQos = optionOf(lane.args, '-q', '--qos');
  const where = [pName, jobQos ?? part?.qos].filter(Boolean).join(' · ');
  const scopes: [string, (j: MyJob) => boolean][] = [];
  if (part?.qos) scopes.push([part.qos, (j) => j.partitions.includes(pName)]);
  const acct = optionOf(lane.args, '-A', '--account') ?? info.account;
  const q = jobQos ?? (acct && info.defaultQosOf.get(acct)) ?? info.defaultQos;
  scopes.push([q, (j) => j.qos === q]);
  // Every QOS that applies is enforced; show the tightest: most used first, then a job cap.
  type Use = Omit<QueueLane, 'start' | 'err' | 'label'>;
  const uses: Use[] = [];
  for (const [name, inScope] of scopes) {
    const c = info.qos.get(name);
    if (!c) continue;
    const mine = info.jobs.filter(inScope);
    const live = mine.filter((j) => j.state === 'RUNNING');
    const base = { where, running: live.length, pending: mine.length - live.length, submitCap: c.maxSubmit };
    if (c.maxJobs !== null) uses.push({ ...base, unit: 'jobs', held: live.length, cap: c.maxJobs });
    if (c.gpus !== null) uses.push({ ...base, unit: 'gpus', held: live.reduce((s, j) => s + j.gpus, 0), cap: c.gpus });
    if (c.nodes !== null) uses.push({ ...base, unit: 'nodes', held: live.reduce((s, j) => s + j.nodes, 0), cap: c.nodes });
  }
  const fill = (u: Use) => (u.cap ? u.held / u.cap : 1);
  uses.sort((x, y) => fill(y) - fill(x) || (x.unit === 'jobs' ? 0 : 1) - (y.unit === 'jobs' ? 0 : 1) || x.cap! - y.cap!);
  if (uses[0]) return { ...uses[0], submitCap: uses.map((u) => u.submitCap).find((n) => n !== null) ?? null };
  const mine = info.jobs.filter((j) => j.partitions.includes(pName) && (!jobQos || j.qos === jobQos));
  const running = mine.filter((j) => j.state === 'RUNNING').length;
  return { where, unit: 'jobs', held: running, cap: null, running, pending: mine.length - running, submitCap: null };
}

export async function pollQueues(
  exec: string[],
  overrides: LaneRule[] = []
): Promise<{ lanes: QueueLane[]; load: Record<string, PartitionLoad>; usage: UsageSpan[] | null; mine: Set<string> } | { error: string }> {
  const ssh = withPooling(exec);
  const r = await run([...ssh, INFO_QUERY]);
  if (!r.out.includes(SPLIT)) return { error: (r.err.trim().split('\n').pop() ?? 'no answer').slice(0, 160) };
  const [infoText = '', usageText = ''] = r.out.split(USAGE_SPLIT);
  const info = parseInfo(infoText);
  // Only a whole answer: a cut-off one would count partial-node jobs as whole nodes.
  const usage = r.ok && usageText.includes(SIZES_SPLIT) ? parseUsage(usageText) : null;
  const mine = new Set(info.jobs.map((j) => j.id.split(/[_.+]/)[0]!));
  const lanes = lanesFor(info, overrides);
  if (!lanes.length) return { lanes: [], load: info.load, usage, mine };
  const t = await run([...ssh, testQuery(info, lanes)]);
  const answers = t.out.split(TEST_SPLIT);
  return {
    usage,
    mine,
    load: info.load,
    lanes: lanes.map((l, i) => ({
      label: l.label,
      ...(answers[i] !== undefined && i < answers.length - 1 ? parseTest(answers[i]!) : { start: null, err: 'no answer' }),
      ...laneUse(info, l),
    })),
  };
}
