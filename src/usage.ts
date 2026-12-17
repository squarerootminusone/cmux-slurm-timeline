/* Node-hours: how much of a cluster you used, from every allocation you held (not only those a
   thread submitted). Shared by the poller (parsing) and the panel (summing against the live clock,
   so running jobs count up without the file being rewritten). */

/** [start, end or null while running, nodes held], epoch seconds. Nodes can be a fraction. */
export type UsageSpan = [number, number | null, number];

export const USAGE_DAYS = 30;
export const SIZES_SPLIT = '@@cmux-jobs-sizes@@';

/* `sinfo -h -o '%P|%c|%G|%h'`: CPUs and GPUs per node by partition (`standard*` is the default;
   `gpu:nvidia_b200:8(S:0-1)` → 8), and whether a job there gets whole nodes (OverSubscribe
   EXCLUSIVE, as on CSCS: a job that asks for no GPUs still holds every GPU on its nodes). */
export function parseNodeSizes(text: string): Map<string, { cpus: number; gpus: number; exclusive?: boolean }> {
  const sizes = new Map<string, { cpus: number; gpus: number; exclusive?: boolean }>();
  for (const line of text.split('\n')) {
    const [part, cpus, gres = '', share = ''] = line.trim().split('|');
    if (!part || !Number(cpus)) continue;
    const gpus = Math.max(0, ...[...gres.matchAll(/gpu(?::[\w.-]+)*:(\d+)/g)].map((m) => +m[1]!));
    const name = part.replace(/\*$/, '');
    const prev = sizes.get(name);
    const exclusive = /^EXCLUSIVE/i.test(share) && (prev?.exclusive ?? true);
    sizes.set(name, { cpus: Math.max(prev?.cpus ?? 0, +cpus), gpus: Math.max(prev?.gpus ?? 0, gpus), exclusive });
  }
  return sizes;
}

/* sacct rows `JobID|Start|End|NNodes|Partition|AllocTRES` (epochs, SLURM_TIME_FORMAT=%s), then
   SIZES_SPLIT and the sinfo node sizes. A job on part of a node counts its share: the larger of
   its CPU and GPU share. Jobs that never started hold nothing. */
export function parseUsage(text: string): UsageSpan[] {
  const [rows = '', sizesText = ''] = text.split(SIZES_SPLIT);
  const sizes = parseNodeSizes(sizesText);
  const out: UsageSpan[] = [];
  for (const line of rows.split('\n')) {
    const [, start, end, nodes, part = '', tres = ''] = line.trim().split('|');
    const s = Number(start);
    const n = Number(nodes);
    if (!start || !Number.isFinite(s) || s <= 0 || !Number.isFinite(n) || n <= 0) continue;
    const e = Number(end);
    const size = sizes.get(part.split(',')[0]!);
    let held = n;
    if (size) {
      const cpus = Number(/(?:^|,)cpu=(\d+)/.exec(tres)?.[1] ?? 0);
      const gpus = Math.max(0, ...[...tres.matchAll(/gres\/gpu(?::[\w-]+)?=(\d+)/g)].map((m) => +m[1]!));
      const share = Math.max(cpus / (n * size.cpus), size.gpus ? gpus / (n * size.gpus) : 0);
      if (share > 0) held = Math.round(n * Math.min(1, share) * 1000) / 1000;
    }
    out.push([s, end && Number.isFinite(e) && e > 0 ? e : null, held]);
  }
  return out.sort((a, b) => a[0] - b[0]);
}

/* Node-hours in the last `hours` up to `now`. A running job counts up to now. */
export function nodeHours(spans: UsageSpan[], now: number, hours: number): number {
  const from = now - hours * 3600;
  let s = 0;
  for (const [start, end, nodes] of spans) s += nodes * Math.max(0, Math.min(end ?? now, now) - Math.max(start, from));
  return s / 3600;
}
