import type { SlurmJob } from './slurm.ts';

/* When a job will end: as the thread said through `cbatch … --eta` or `ccontrol update … --eta` (src/cli.ts), or as earlier
   jobs like it ran. */

export interface SaidEta {
  /** When it was said, epoch seconds. */
  at: number;
  /** How long the whole job runs, seconds. */
  run?: number;
  /** When it ends, epoch seconds. */
  done?: number;
}

const UNIT: Record<string, number> = { d: 86400, h: 3600, m: 60, s: 1 };
const DURATION = String.raw`\d+(?:\.\d+)?(?:\s*[-–]\s*\d+(?:\.\d+)?)?\s*(?:days?|d|hours?|hrs?|h|minutes?|mins?|m|seconds?|secs?|s)(?![a-z])`;
const PIECE = /(\d+(?:\.\d+)?)(?:\s*[-–]\s*(\d+(?:\.\d+)?))?\s*([dhms])/g;
const DAYS = ['sun', 'mon', 'tue', 'wed', 'thu', 'fri', 'sat'];
const MONTHS = ['jan', 'feb', 'mar', 'apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct', 'nov', 'dec'];

/** "1 h 20 min" → 4800; of a range, the later end. */
function seconds(text: string): number {
  let s = 0;
  for (const m of text.matchAll(PIECE)) s += Number(m[2] ?? m[1]) * UNIT[m[3]!]!;
  return s;
}

/* A clock time, in this Mac's zone: on the date or weekday named, else the first such time after it
   was said (or up to an hour before: "done 16:40", written at 16:41). */
function clock(at: number, hours: number, minutes: number, day: string | undefined, date: string | undefined): number | undefined {
  if (hours > 23 || minutes > 59) return undefined;
  const d = new Date(at * 1000);
  d.setHours(hours, minutes, 0, 0);
  const on = /(\d{1,2})\s+([a-z]{3})/i.exec(date ?? '');
  if (on) {
    d.setMonth(MONTHS.indexOf(on[2]!.toLowerCase()), Number(on[1]));
    if (d.getTime() / 1000 < at - 180 * 86400) d.setFullYear(d.getFullYear() + 1);
  } else if (day) d.setDate(d.getDate() + ((DAYS.indexOf(day.slice(0, 3).toLowerCase()) - d.getDay() + 7) % 7));
  else if (d.getTime() / 1000 < at - 3600) d.setDate(d.getDate() + 1);
  return Math.floor(d.getTime() / 1000);
}

const DONE = new RegExp(
  String.raw`(?:^|[\s,(])(?:(sun|mon|tue|wed|thu|fri|sat)[a-z]*\s+)?(\d{1,2}\s+(?:${MONTHS.join('|')})[a-z]*\s+)?(\d{1,2}):(\d{2})\b`, 'i');

/** An ETA as given to `--eta`: a run time ("25m", "1h20m", "2 h"), an end on this Mac's clock
    ("16:40", "done Thu 02:10"), or both ("25m, done 16:40"). Null if it is neither. */
export function parseEta(text: string, at: number): SaidEta | null {
  const t = DONE.exec(text);
  const done = t ? clock(at, Number(t[3]), Number(t[4]), t[1], t[2]) : undefined;
  // The clock time is not a duration: "16:40" has no unit, but "done 16:40 (1h)" would.
  const rest = t ? text.slice(0, t.index) + text.slice(t.index + t[0].length) : text;
  const run = seconds((rest.match(new RegExp(DURATION, 'gi')) ?? []).join(' ').replace(/[a-z]+/gi, (u) => u[0]!.toLowerCase())) || undefined;
  if (run === undefined && done === undefined) return null;
  return { at, ...(run !== undefined && { run }), ...(done !== undefined && { done }) };
}

/** When a job that started at `start` ends, by what was said. Said before it started, only the run
    time still holds: the end was a guess at the start too. */
export function saidEnd(e: SaidEta, start: number): number | null {
  if (e.done !== undefined && e.done > start && (e.at >= start || e.run === undefined)) return e.done;
  return e.run !== undefined ? start + e.run : null;
}

// Names Slurm or a script gives when nobody named the job: alike in name only.
const UNNAMED = new Set(['', 'wrap', 'batch', 'bash', 'sh', 'sbatch', 'interactive', 'job', 'run']);
const family = (name: string) => name.toLowerCase().replace(/\d+/g, '#');

/** How long a job like this one ran before: the median of the last five that finished under the
    same name (numbers aside), time limit and array size. Null if there were none. */
export function pastRun(j: SlurmJob, jobs: Iterable<SlurmJob>): number | null {
  if (UNNAMED.has(j.name.toLowerCase()) || j.limit === null) return null;
  const runs: { end: number; ran: number }[] = [];
  for (const k of jobs)
    if (k.id !== j.id && k.state === 'done' && k.start !== null && k.end !== null && k.end - k.start >= 60 &&
      k.limit === j.limit && k.tasks === j.tasks && family(k.name) === family(j.name)) runs.push({ end: k.end, ran: k.end - k.start });
  const ran = runs.sort((a, b) => b.end - a.end).slice(0, 5).map((r) => r.ran).sort((a, b) => a - b);
  if (!ran.length) return null;
  const mid = ran.length >> 1;
  return ran.length % 2 ? ran[mid]! : Math.round((ran[mid - 1]! + ran[mid]!) / 2);
}
