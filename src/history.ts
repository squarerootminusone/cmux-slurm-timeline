import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { CONFIG_DIR } from './config.ts';
import type { PartitionLoad, QueueLane } from './queues.ts';

/* Every queue probe, kept for later analysis: one JSON line per cluster and probe, in a file per
   month (history/2026-12.jsonl). A failed probe is kept too, so gaps say "unreachable", not
   "no data". `node src/history.ts` prints it all as CSV, one row per lane or partition. */

export const HISTORY_DIR = path.join(CONFIG_DIR, 'history');

export type HistoryRecord =
  | { t: number; cluster: string; error: string }
  | { t: number; cluster: string; lanes: QueueLane[]; load: Record<string, PartitionLoad> };

export function appendHistory(rec: HistoryRecord, dir = HISTORY_DIR): void {
  fs.mkdirSync(dir, { recursive: true });
  const month = new Date(rec.t * 1000).toISOString().slice(0, 7);
  fs.appendFileSync(path.join(dir, `${month}.jsonl`), JSON.stringify(rec) + '\n');
}

export function* readHistory(dir = HISTORY_DIR): Generator<HistoryRecord> {
  if (!fs.existsSync(dir)) return;
  for (const f of fs.readdirSync(dir).filter((f) => f.endsWith('.jsonl')).sort())
    for (const line of fs.readFileSync(path.join(dir, f), 'utf8').split('\n'))
      if (line.trim())
        try {
          yield JSON.parse(line) as HistoryRecord;
        } catch {
          // a line cut short by a crash mid-write
        }
}

const CSV_HEADER = 'time,cluster,kind,name,wait_min,held,cap,unit,my_running,my_pending,nodes_alloc,nodes_idle,nodes_other,nodes_total,jobs_running,jobs_pending,error';

/* kind = lane (your view: wait and use against your cap), partition (everyone's load) or error. */
export function toCsv(recs: Iterable<HistoryRecord>): string {
  const q = (v: unknown) => (v === null || v === undefined ? '' : /[",\n]/.test(String(v)) ? `"${String(v).replace(/"/g, '""')}"` : String(v));
  const rows = [CSV_HEADER];
  for (const r of recs) {
    const time = new Date(r.t * 1000).toISOString();
    if ('error' in r) {
      rows.push([time, r.cluster, 'error', '', '', '', '', '', '', '', '', '', '', '', '', '', r.error].map(q).join(','));
      continue;
    }
    for (const l of r.lanes)
      rows.push([time, r.cluster, 'lane', l.label, l.start === null ? '' : Math.max(0, Math.round((l.start - r.t) / 60)), l.held, l.cap, l.unit,
        l.running, l.pending, '', '', '', '', '', '', l.start === null ? l.err : ''].map(q).join(','));
    for (const [p, x] of Object.entries(r.load))
      rows.push([time, r.cluster, 'partition', p, '', '', '', '', '', '', x.alloc, x.idle, x.other, x.total, x.running, x.pending, ''].map(q).join(','));
  }
  return rows.join('\n') + '\n';
}

if (process.argv[1] && fileURLToPath(import.meta.url) === fs.realpathSync(process.argv[1])) process.stdout.write(toCsv(readHistory()));
