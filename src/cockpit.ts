import fs from 'node:fs';
import path from 'node:path';
import { CONFIG_DIR, expandHome } from './config.ts';

/* Runs from a cockpit research board (GET /api/data). Optional: with no `cockpit` in the
   config the panel shows Slurm jobs only. */

export interface CockpitRun {
  id: string;
  entryId: string;
  entryTitle: string;
  url: string;
  title: string;
  fullTitle: string;
  /** What the run is, as plain text cut to a tooltip's length. */
  description: string;
  status: string;
  runningSince: number | null;
  estimateMin: number | null;
  pct: number | null;
  updatedAt: number | null;
  /** Provider, GPU and notes text, for cluster matching. */
  where: string;
  /** The Slurm allocation the run lives in, when its notes say so. */
  jobId: string | null;
  /** Which GPU lane of that allocation, when the notes say ("job 3722338 lane 1"). */
  lane: number | null;
  podName: string | null;
  queuedAt: number | null;
  afterIds: string[];
}

interface RawExperiment {
  id: string;
  parentId?: string | null;
  afterIds?: string[];
  title: string;
  shortTitle?: string | null;
  description?: string | null;
  status: string;
  trashed?: boolean;
  timings?: { estimateMin?: number } | null;
  system?: { gpu?: string; provider?: string; notes?: string; attemptHistory?: { runId?: string }[] } | null;
  progress?: { pct?: number; step?: number; total?: number; updatedAt?: number; note?: string } | null;
  runningSince?: number | null;
  podId?: string | null;
  queuedAt?: number | null;
}

interface RawEntry {
  id: string;
  slug?: string;
  title: string;
  experiments?: RawExperiment[];
}

interface RawBoard {
  ideas?: RawEntry[];
  projects?: RawEntry[];
  pods?: { pods?: { id: string; name: string; provider?: string; gpu?: string }[] } | { id: string; name: string }[];
}

export interface Board {
  entries: { id: string; title: string; slug: string }[];
  /** Every non-trashed experiment, leaf or not, for resolving references. */
  all: CockpitRun[];
  /** Ids of experiments that hold other experiments (boxes, sweeps). */
  parents: Set<string>;
}

const CACHE = path.join(CONFIG_DIR, 'cockpit-cache.json');

/* The board is ~1 MB; an ETag turns an unchanged one into an empty 304. */
export async function fetchBoard(cfg: { url: string; tokenFile: string }): Promise<{ board: Board } | { error: string }> {
  let cached: { etag: string; body: string } | null = null;
  try {
    cached = JSON.parse(fs.readFileSync(CACHE, 'utf8'));
  } catch {}
  let token: string;
  try {
    token = fs.readFileSync(expandHome(cfg.tokenFile), 'utf8').trim();
  } catch (e) {
    return { error: `cockpit token: ${(e as Error).message}` };
  }
  const base = cfg.url.replace(/\/$/, '');
  let body: string;
  let fresh: { etag: string; body: string } | null = null;
  try {
    const res = await fetch(`${base}/api/data`, {
      headers: { Authorization: `Bearer ${token}`, ...(cached ? { 'If-None-Match': cached.etag } : {}) },
      signal: AbortSignal.timeout(20_000),
    });
    if (res.status === 304 && cached) body = cached.body;
    else if (res.ok) {
      body = await res.text();
      const etag = res.headers.get('etag');
      if (etag) fresh = { etag, body };
    } else return { error: `cockpit HTTP ${res.status}` };
  } catch (e) {
    if (!cached) return { error: `cockpit unreachable: ${(e as Error).message}` };
    body = cached.body;
  }
  // A body that is not the board (a login page from a proxy, say) is a notice, and is never cached.
  let board: Board;
  try {
    board = parseBoard(JSON.parse(body) as RawBoard, base);
  } catch (e) {
    return { error: `cockpit sent something that is not the board: ${(e as Error).message.slice(0, 80)}` };
  }
  if (fresh) fs.writeFileSync(CACHE, JSON.stringify(fresh));
  return { board };
}

/* A board description as plain text: `[[exp:id]]` links become the run's title, markdown marks go. */
const MAX_DESCRIPTION = 300;
function plain(text: string, titles: Map<string, string>): string {
  const s = text
    .replace(/\[\[(?:(\w+):)?([^\]]+)\]\]/g, (_, kind: string | undefined, ref: string) => (kind === 'exp' ? titles.get(ref) ?? 'another run' : ref))
    .replace(/\*\*|`/g, '')
    .replace(/\s+/g, ' ')
    .trim();
  return s.length <= MAX_DESCRIPTION ? s : s.slice(0, MAX_DESCRIPTION).replace(/\s+\S*$/, '') + '…';
}

export function parseBoard(raw: RawBoard, base: string): Board {
  const podList = Array.isArray(raw.pods) ? raw.pods : raw.pods?.pods ?? [];
  const pods = new Map(podList.map((p) => [p.id, p as { id: string; name: string; provider?: string; gpu?: string }]));
  const entries: Board['entries'] = [];
  const all: CockpitRun[] = [];
  const parents = new Set<string>();
  const titles = new Map([...(raw.ideas ?? []), ...(raw.projects ?? [])].flatMap((e) => (e.experiments ?? []).map((x) => [x.id, x.shortTitle || x.title] as const)));
  for (const [tab, list] of [['research', raw.ideas ?? []], ['projects', raw.projects ?? []]] as const) {
    for (const e of list) {
      entries.push({ id: e.id, title: e.title, slug: e.slug || e.id });
      for (const x of e.experiments ?? []) {
        if (x.trashed) continue;
        if (x.parentId) parents.add(x.parentId);
        const pod = x.podId ? pods.get(x.podId) : undefined;
        const notes = [x.system?.notes, x.progress?.note].filter(Boolean).join(' ');
        const attempt = x.system?.attemptHistory?.at(-1)?.runId;
        const jobMatch = /\bjob[s]?\s+(\d{4,})(?:\s*,?\s*lane\s+(\d+))?/i.exec(notes);
        const jobId = jobMatch?.[1] ?? (attempt && /^\d{4,}$/.test(attempt) ? attempt : null);
        const lane = jobMatch?.[2] !== undefined ? +jobMatch[2] : null;
        const pct = x.progress?.pct ?? (x.progress?.step != null && x.progress?.total ? x.progress.step / x.progress.total : null);
        all.push({
          id: x.id,
          entryId: e.id,
          entryTitle: e.title,
          // `?exp=` opens the run's drawer on the board.
          url: `${base}/${tab}/${e.slug || e.id}?exp=${x.id}`,
          title: x.shortTitle || x.title,
          fullTitle: x.title,
          description: plain(x.description || (x.shortTitle ? x.title : ''), titles),
          status: x.status,
          runningSince: x.runningSince ?? null,
          estimateMin: x.timings?.estimateMin ?? null,
          pct: pct != null && Number.isFinite(pct) ? Math.max(0, Math.min(1, pct)) : null,
          updatedAt: x.progress?.updatedAt ?? null,
          where: [x.system?.provider, x.system?.gpu, pod?.name, pod?.provider, notes].filter(Boolean).join(' · '),
          jobId,
          lane,
          podName: pod?.name ?? null,
          queuedAt: x.queuedAt ?? null,
          afterIds: x.afterIds ?? [],
        });
      }
    }
  }
  return { entries, all, parents };
}

/* Resolve a tool call's (target, experiment) the way cockpit does: entry by exact title or
   unique substring; run by id, exact title/short title, or unique title substring. */
export function resolveRef(board: Board, target: string | null, experiment: string): CockpitRun | null {
  const q = (s: string) => s.toLowerCase().trim();
  let pool = board.all;
  if (target) {
    const t = q(target);
    const exact = board.entries.filter((e) => q(e.title) === t || e.id === target || e.slug === target);
    const entries = exact.length ? exact : board.entries.filter((e) => q(e.title).includes(t));
    if (entries.length === 1) pool = pool.filter((r) => r.entryId === entries[0]!.id);
  }
  const x = q(experiment);
  const byId = pool.filter((r) => r.id === experiment || (x.length >= 8 && r.id.startsWith(x)));
  if (byId.length === 1) return byId[0]!;
  const exact = pool.filter((r) => q(r.fullTitle) === x || q(r.title) === x);
  if (exact.length === 1) return exact[0]!;
  if (exact.length) return null;
  const sub = pool.filter((r) => q(r.fullTitle).includes(x));
  return sub.length === 1 ? sub[0]! : null;
}
