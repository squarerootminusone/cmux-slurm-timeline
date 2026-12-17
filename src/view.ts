/// <reference path="./runtime.d.ts" />
import type { PanelBar, PanelData, PanelJob, PanelNotice, PanelSection, PanelThread } from './types.ts';
import type { QueueLane } from './queues.ts';
import { nodeHours, USAGE_DAYS } from './usage.ts';
import { PAST, SPANS } from './zoom.ts';

/* The panel. The poller prepends `var JOBS = {…}`; everything time-based (bar positions, "now",
   shading of live jobs, the fitted window, "12 min ago", node-hours) is computed here against the
   live clock, so the file is only rewritten when the jobs themselves change (each rewrite reloads
   the panel). Rows are grouped by thread, then by cluster into lanes; colour = block of lanes.
   The data holds ended jobs as far back as the widest zoom shows; only those in range are built.
   Each bar is shaded from its start to the last time we heard from the job; the rest, to its
   expected end, is a pale tint. Thread titles, order and liveness come from cmux's own list. */

declare const JOBS: PanelData;

const D = JOBS;
const TRACK = D.track;
const ROW_H = 16;
const BAR_H = 13;
const CHAR_W = 5.6; // rough width of one character at font 10
const TICKS = [0.25, 0.5, 1, 2, 3, 6, 12, 24];
const MAX_TICKS = 8;

const colorOf: Record<string, string> = {};
for (const g of D.groups) colorOf[g.key] = g.color;

const clamp = (v: number, lo: number, hi: number) => Math.max(lo, Math.min(hi, v));
const now = computed(() => Math.floor(data.clock()?.epoch ?? Date.now() / 1000));
const minute = computed(() => Math.floor(now() / 60) * 60);

// ---------------------------------------------------------------------------
// Threads: only those whose workspace is open, titled and ordered as in cmux.
const OTHER = 'other';
type LiveWs = { title: string; index: number; agentSurface: string | null; surfaces: string[] };
const live = computed(() => {
  const m = new Map<string, LiveWs>();
  (data.workspaces() ?? []).forEach((w, i) => {
    const agent = (w.agents ?? []).find((a) => a.kind === 'claude' && a.surfaceId) ?? (w.agents ?? [])[0];
    m.set(String(w.id).toUpperCase(), {
      title: w.title || '', index: w.index ?? i, agentSurface: agent?.surfaceId ?? null,
      surfaces: (w.agents ?? []).flatMap((a) => a.surfaceId ?? []),
    });
  });
  return m;
});
const open = computed(() => {
  const ws = live();
  // Without a workspace list (it should always be there) show everything rather than nothing.
  if (!ws.size) return D.threads;
  // "Other jobs" (src/poll.ts) has no workspace: it goes last.
  return D.threads
    .filter((t) => ws.has(t.id) || t.id === OTHER)
    .map((t) => ({ ...t, title: ws.get(t.id)?.title || t.title }))
    .sort((a, b) => (ws.get(a.id)?.index ?? Infinity) - (ws.get(b.id)?.index ?? Infinity));
});
const openBars = computed(() => open().flatMap((t) => t.sections.flatMap((s) => s.bars)));

/* Select the workspace and focus its agent: `own` (the one that submitted a job) if it still runs
   there, else the workspace's. */
function openThread(t: PanelThread, own: string | null = null): void {
  if (t.id === OTHER) return;
  cmux('workspace.select', { workspace_id: t.id });
  const ws = live().get(t.id);
  const surface = ws?.surfaces.find((s) => s.toUpperCase() === own) ?? ws?.agentSurface ?? own ?? t.surfaceId;
  if (surface) cmux('surface.focus', { surface_id: surface, workspace_id: t.id });
}

// ---------------------------------------------------------------------------
// Zoom: hours across the panel, two thirds in the past; null = fitted to the jobs that are live
// or ended in the last `recent` hours. A reload (the poller rewrote the file) starts again at the
// configured span.
const [span, setSpan] = signal<number | null>(D.span);
const fitted = computed(() => {
  const t = minute();
  const bars = openBars().filter((j) => j.state === 'running' || j.state === 'queued' || j.end >= t - D.recent * 3600);
  const pastH = Math.max(0, ...bars.map((j) => (t - (j.start ?? t)) / 3600));
  // A bare Slurm job only has its time limit, an upper bound: fit as if it runs as long again.
  const endOf = (j: PanelBar) =>
    j.start === null ? t + j.duration
      : j.state !== 'running' ? j.end
      : j.key.startsWith('slurm:') ? Math.min(Math.max(j.end, t), t + Math.max(3600, t - j.start)) : Math.max(j.end, t);
  const futureH = Math.max(0, ...bars.map((j) => (endOf(j) - t) / 3600));
  const before = Math.min(D.before, Math.max(1, pastH * 1.05));
  const after = Math.min(D.after, Math.max(1, futureH * 1.05));
  const tick = TICKS.find((k) => (before + after) / k <= 6) ?? 24;
  return { before: Math.ceil(before / tick) * tick, after: Math.ceil(after / tick) * tick };
});
const view = computed(() => {
  const s = span();
  const { before, after } = s === null ? fitted() : { before: s * PAST, after: s * (1 - PAST) };
  const tick = TICKS.find((t) => (before + after) / t <= 6) ?? 24;
  return { before, after, tick };
});
const total = () => view().before + view().after;
const spanLabel = (h: number) => (h < 1 ? Math.round(h * 60) + 'm' : h < 48 ? +h.toFixed(1) + 'h' : Math.round(h / 24) + 'd');
function zoom(dir: 1 | -1): void {
  const cur = total();
  const next = dir < 0 ? [...SPANS].reverse().find((s) => s < cur - 1e-6) : SPANS.find((s) => s > cur + 1e-6);
  if (next) setSpan(next);
}

const xAt = (t: number) => {
  const v = view();
  return clamp(Math.round(((t - (minute() - v.before * 3600)) / ((v.before + v.after) * 3600)) * TRACK), 0, TRACK);
};
const ticks = computed(() => {
  const v = view();
  const out: number[] = [];
  for (let h = -Math.floor(v.before / v.tick) * v.tick; h <= v.after + 1e-9 && out.length < MAX_TICKS; h += v.tick) out.push(h);
  return out;
});
const tickX = (h: number) => Math.round(((h + view().before) / total()) * TRACK);
const tickLabel = (h: number) => (h === 0 ? 'now' : (h > 0 ? '+' : '−') + spanLabel(Math.abs(h)));

/* Where a job sits in time, with the open ends drawn: a floating queued job from now, a running
   one at least to now. */
function extent(j: PanelJob, t: number): [number, number] {
  const start = j.start ?? t;
  const end = j.start === null ? t + j.duration : j.state === 'running' ? Math.max(j.end, t) : j.end;
  return [start, Math.max(end, start)];
}
const inRange = (j: PanelJob) => {
  const t = minute();
  const v = view();
  const [a, b] = extent(j, t);
  return b >= t - v.before * 3600 && a <= t + v.after * 3600;
};

// Threads with a job in range, and those jobs.
const shown = computed(() => open().filter((t) => t.sections.some((s) => s.bars.some(inRange))));
const shownJobs = computed(() => shown().flatMap((t) => t.jobs.filter(inRange)));

// ---------------------------------------------------------------------------
// Node ids. cmux numbers nodes as they are created (a container after its children), and SwiftUI
// keeps a view whose id it has seen. A reload that moves a view to a new id rebuilds it, which
// stalls all of cmux for a second: one new job used to renumber everything after it. So threads,
// sections, bars and the containers around them start at fixed ids, and a new job rebuilds only
// itself. A skipped id is a node that is never shown, but cmux still makes and keeps it, so only
// the bars in range when the panel loads get a slot: one for every bar of a week of history made
// 16,000 such nodes at a 12 h zoom. If the runtime stops exposing ids, this does nothing.
/* Bars are built oldest first (for their ids) and then drawn by lane, so that a bar's card, which
   covers the lanes above it, is drawn over the bars there. Set once the panel is built. */
const [built, setBuilt] = signal(false);
const THREAD_IDS = 512;
const SECTION_IDS = 64;
const BAR_IDS = 24; // a bar is about 20 nodes
const nextId = () => Number((Rectangle() as View & { __nodeId?: string }).__nodeId?.slice(1));
/* Only while the panel is first built: a reload starts again at the configured span, so what
   zooming builds later never meets its ids again, and skipping them would only make nodes. */
function skipIdsTo(target: number): void {
  if (built()) return;
  while (nextId() < target);
}
function alignIds(multiple: number): number {
  if (built()) return 0;
  const target = Math.ceil(nextId() / multiple) * multiple;
  skipIdsTo(target);
  return target;
}

// ---------------------------------------------------------------------------
// Lanes. A thread has a block of lanes per cluster, one lane per GPU it holds at once there; jobs
// that do not overlap in time share lanes, whichever node they ran on. A job holding several
// GPUs is one bar several lanes tall.
const LANE_GAP = 2;
const laneY = (lane: number) => lane * (ROW_H + LANE_GAP);

interface Geo {
  x0: number;
  w: number;
  shade: number;
  labelX: number;
  labelW: number;
  label: string;
}

/* Where a bar sits now: a running job past its expected end is drawn up to now, a floating
   queued one from now; a job alive at the latest poll is shaded up to now. */
function place(j: PanelBar): { x0: number; w: number; shade: number } {
  const t = minute();
  const [start, end] = extent(j, t);
  const x0 = Math.min(xAt(start), TRACK - 2);
  const w = Math.min(Math.max(xAt(end), x0 + 4) - x0, TRACK - x0);
  const shade = j.state === 'queued' ? 0 : clamp(xAt(j.last ?? t) - x0, 0, w);
  return { x0, w, shade };
}

/* Labels sit on a bar's top lane: inside it if it fits, else in the free space to its right, then
   to its left, else squeezed. Each lane is placed newest first, so the latest job gets the room
   and an older label never runs into a newer bar or label. Keyed by bar. */
function sectionGeometry(bars: PanelBar[], lanes: number): Map<string, Geo> {
  const ps = bars.map(place);
  const out: Geo[] = ps.map((p) => ({ ...p, label: '', labelX: 0, labelW: 0 }));
  for (let lane = 0; lane < lanes; lane++) {
    const on = bars.map((_, i) => i).filter((i) => bars[i]!.lane <= lane && lane < bars[i]!.lane + bars[i]!.rows);
    on.sort((a, b) => ps[a]!.x0 - ps[b]!.x0);
    let right = TRACK; // left edge of whatever is drawn to the right of the bar being placed
    for (let n = on.length - 1; n >= 0; n--) {
      const i = on[n]!;
      const j = bars[i]!;
      const p = ps[i]!;
      if (j.lane !== lane || !j.label) {
        right = Math.min(right, p.x0);
        continue;
      }
      const label = (j.state === 'failed' ? '✕ ' : '') + j.label;
      const prev = n ? ps[on[n - 1]!]! : null;
      const left = prev ? prev.x0 + prev.w + 3 : 0;
      const bound = right - 3;
      const textW = Math.ceil(label.length * CHAR_W) + 2;
      let g: Geo = { ...p, label, labelX: 0, labelW: 0 };
      if (textW + 8 <= p.w) g = { ...g, labelX: p.x0 + 4, labelW: p.w - 8 };
      else if (p.x0 + p.w + 4 + textW <= bound) g = { ...g, labelX: p.x0 + p.w + 4, labelW: textW };
      else if (p.x0 - 4 - textW >= left) g = { ...g, labelX: p.x0 - 4 - textW, labelW: textW };
      else {
        // Squeezed: whichever side has more room, and no label at all if it would be just "…".
        const inside = p.w - 8;
        const outside = bound - p.x0 - p.w - 4;
        if (Math.max(inside, outside) >= 24)
          g = inside >= outside ? { ...g, labelX: p.x0 + 4, labelW: inside } : { ...g, labelX: p.x0 + p.w + 4, labelW: outside };
      }
      out[i] = g;
      right = Math.min(right, p.x0, g.labelW ? g.labelX : TRACK);
    }
  }
  return new Map(bars.map((b, i) => [b.bar, out[i]!]));
}
const HIDDEN: Geo = { x0: 0, w: 0, shade: 0, labelX: 0, labelW: 0, label: '' };

/* Every view is a stall when the panel reloads, so nothing here is built from spacer rows. A
   node's padding sits outside what it draws but inside its tap area, hence the wrapper for what
   can be tapped. cmux tracks the pointer over every node, padding included, so a wrapper reaching
   from the corner to its content would take the hover from all it crosses: the negative padding
   leaves it no size. */
const at = (x: () => number, y: number, content: View) =>
  ZStack({ alignment: 'topLeading' }, [content]).paddingLeading(x).paddingTop(y).paddingTrailing(-4000).paddingBottom(-4000);

/* Gridlines, once per section: a fixed set of slots whose positions follow the zoom; unused
   slots collapse. */
function grid(height: () => number): View[] {
  return Array.from({ length: MAX_TICKS }, (_, i) =>
    Rectangle()
      .fill(() => (ticks()[i] === 0 ? '#7f7f7f80' : '#7f7f7f26'))
      .frame(() => ({ width: i < ticks().length ? 1 : 0, height: height() }))
      .marginLeading(() => (i < ticks().length ? tickX(ticks()[i]!) : 0)));
}

function clockAt(t: number): string {
  const d = new Date(t * 1000);
  const time = `${d.getHours()}:${String(d.getMinutes()).padStart(2, '0')}`;
  const today = d.toDateString() === new Date(minute() * 1000).toDateString();
  if (today) return time;
  const [day, date, month] = [d.toDateString().slice(0, 3), d.getDate(), d.toDateString().slice(4, 7)];
  return Math.abs(t - minute()) < 6 * 86400 ? `${day} ${time}` : `${date} ${month}`;
}
/* When a job runs, for its card: "15:01 to ~15:46 (in 29 min)", or start + run time while the start is
   not known, and a small line on what an end still to come rests on: its thread's word and how old
   that is, jobs like it, cockpit, or only the time limit. */
const hours = (s: number) => `${+(s / 3600).toFixed(s < 3600 ? 2 : 1)} h`;
function timesOf(j: PanelBar): [line: string, small: string] {
  const t = minute();
  if (j.state === 'done' || j.state === 'failed') {
    const ended = `ended ${ago(t - j.end)} ago`;
    return j.start !== null && j.start < j.end ? [`${clockAt(j.start)} to ${clockAt(j.end)} (ran ${hours(j.end - j.start)})`, ended] : ['never started', ended];
  }
  const from = j.basis === 'limit' ? 'time limit' : j.basis === 'past' ? 'from past runs'
    : j.basis === null ? 'end not known' : j.saidAt !== null ? `updated ${ago(t - j.saidAt)} ago` : 'cockpit estimate';
  if (j.start === null) return [j.basis ? `start + ${hours(j.duration)}` : 'not started', from];
  const queued = j.state === 'queued';
  const start = queued ? Math.max(j.start, t) : j.start;
  const starts = !queued ? clockAt(start) : start > t ? `~${clockAt(start)}` : 'now';
  const small = queued ? `${start - t >= 60 ? `starts in ${ago(Math.floor(start / 60) * 60 - t)}` : 'due to start'} · ${from}` : from;
  if (!j.basis) return [`from ${starts}`, small];
  // In whole minutes, as the clock times show them: 15:46:45 is 30 min from 15:16.
  const end = Math.floor((queued ? start + j.duration : j.end) / 60) * 60;
  const ends = (end > t && j.basis !== 'limit' ? '~' : '') + clockAt(end);
  const gap = end > t ? `in ${ago(end - t)}` : end === t ? 'due now' : `${ago(t - end)} over`;
  return [`${starts} to ${ends} (${gap})`, small];
}

/* What a job is, shown above it while the pointer is on it. cmux ignores `.help` in JS sidebars and
   tells JS nothing about hovering: all there is is `showOnHover` inside a view with a
   `hoverBackground`. So each bar carries its card, in a box as wide as the panel whose padding
   cancels its size: it moves nothing, and the card stands on the box's floor, however tall its text.
   The times are its last lines, so they are always in the same place above the bar.
   The bar's own tap area keeps the card from catching the pointer. `x` is where the bar starts. */
const CARD_BOX_H = 220;
function card(j: PanelBar, x: () => number): View {
  const facts = [j.cluster, j.jobId ? `job ${j.jobId}` : '', j.rows > 1 ? `${j.rows} lanes` : '', j.state, j.note];
  const width = { minWidth: TRACK - 16, maxWidth: TRACK - 16 };
  const lines = [Text(j.name).font(11).weight('semibold').color('white').lineLimit(2).frame(width)];
  if (j.description) lines.push(Text(j.description).font(10).color('white').frame(width));
  lines.push(Text(facts.filter(Boolean).join(' · ')).font(9).color('#B0B0B0').lineLimit(2).frame(width));
  lines.push(VStack({ spacing: 0, alignment: 'leading' }, [
    Text(() => timesOf(j)[0]).font(13).weight('semibold').color('white').lineLimit(1).frame(width),
    Text(() => timesOf(j)[1]).font(9).color('#B0B0B0').lineLimit(1).frame(width),
  ]).paddingTop(4));
  const box = VStack({ spacing: 0, alignment: 'leading' }, [
    Spacer({ minLength: 0 }),
    VStack({ spacing: 2, alignment: 'leading' }, lines).padding(8).background('#262626').cornerRadius(6).borderColor('#7f7f7f80'),
  ]).frame({ width: TRACK, height: CARD_BOX_H });
  return ZStack({ alignment: 'topLeading' }, [box])
    .paddingTop(-CARD_BOX_H - LANE_GAP)
    .paddingLeading(() => -x())
    .paddingTrailing(() => x() - TRACK)
    .showOnHover();
}

/* A bar, its label and its card: one view spanning bar and label, so both take the hover and tap. */
function bar(j: PanelBar, geo: () => Geo, thread: () => PanelThread): View {
  const color = colorOf[j.group] ?? '#9AA3B2';
  const tint = color + ({ queued: '1F', running: '40', done: '30', failed: '30' } as const)[j.state];
  const shadeColor = color + (j.state === 'running' ? 'E6' : '66');
  const height = j.rows * (ROW_H + LANE_GAP) - LANE_GAP;
  const inset = (ROW_H - BAR_H) / 2;
  const go = () => openThread(thread(), j.surfaceId);
  const x = () => (geo().labelW ? Math.min(geo().x0, geo().labelX) : geo().x0);
  const right = () => Math.max(geo().x0 + geo().w, geo().labelW ? geo().labelX + geo().labelW : 0);
  const parts = [
    RoundedRectangle({ cornerRadius: 3 })
      .fill(tint)
      .stroke(j.state === 'queued' ? color : 'clear')
      .strokeWidth(1)
      .paddingVertical(inset)
      .frame(() => ({ width: geo().w, height }))
      .marginLeading(() => geo().x0 - x()),
    RoundedRectangle({ cornerRadius: 3 })
      .fill(shadeColor)
      .paddingVertical(inset)
      .frame(() => ({ width: geo().shade, height }))
      .marginLeading(() => geo().x0 - x()),
  ];
  if (j.label)
    parts.push(Text(() => geo().label)
      .font(10)
      .color(j.state === 'running' || j.state === 'queued' ? 'primary' : 'secondary')
      .lineLimit(1)
      .truncation('tail')
      .frame(() => ({ width: geo().labelW, height: ROW_H, alignment: 'leading' }))
      // cmux gives one-line text priority 1, and a ZStack is sized by its highest priority alone:
      // the bar would be centred as if it were only as big as its label.
      .layoutPriority(0)
      .marginLeading(() => (geo().labelW ? geo().labelX - x() : 0)));
  // A background at rest too: without one, hovering would rebuild what is inside.
  const whole = ZStack({ alignment: 'topLeading' }, [...parts, card(j, x)])
    .background('clear')
    .hoverBackground('#00000001')
    .frame(() => ({ width: right() - x(), height }))
    .cursor('pointer')
    .onTap(go)
    .contextMenu([
      Button(j.url ? 'Open in cockpit' : 'No cockpit run', () => j.url && openURL(j.url)),
      Button('Go to thread', go),
      Button(j.jobId ? `Copy job id ${j.jobId}` : 'No job id', () => j.jobId && clipboard.write(j.jobId)),
    ]);
  return at(x, laneY(j.lane), whole);
}


/* One cluster's lanes, as many as the jobs in range need; only the bars in range are built. Those
   in range when it is built get a slot of ids each, oldest first, so that a new job comes last and
   moves nothing; one that comes into range later (zooming out) takes whatever ids are next. */
function section(sec: PanelSection, thread: () => PanelThread): View {
  const order = [...sec.bars].sort((a, b) => (a.start ?? Infinity) - (b.start ?? Infinity));
  const slot = new Map<string, number>();
  const bars = computed(() => order.filter(inRange));
  // Zooming changes how many lanes the bars in range need: the section grows or shrinks in place.
  const lanes = computed(() => Math.max(1, ...bars().map((b) => b.lane + b.rows)));
  const height = () => laneY(lanes()) - LANE_GAP;
  const drawn = () => (built() ? [...bars()].sort((a, b) => a.lane - b.lane) : bars());
  const geos = computed(() => sectionGeometry(bars(), lanes()));
  alignIds(SECTION_IDS);
  const laneList = computed(() => Array.from({ length: lanes() }, (_, i) => i));
  const stripes = VStack({ spacing: LANE_GAP }, [
    ForEach({ items: laneList, key: (i) => String(i) }, () => Rectangle().fill('#7f7f7f10').frame({ width: TRACK, height: ROW_H })),
  ]);
  const lines = grid(height);
  const first = alignIds(SECTION_IDS);
  const rows = ForEach({ items: drawn, key: (b) => b.bar }, (b) => {
    const j = b();
    if (!built() && !slot.has(j.bar)) slot.set(j.bar, slot.size);
    if (slot.has(j.bar)) skipIdsTo(first + BAR_IDS * slot.get(j.bar)!);
    return bar(j, () => geos().get(j.bar) ?? HIDDEN, thread);
  });
  alignIds(SECTION_IDS);
  return ZStack({ alignment: 'topLeading' }, [stripes, ...lines, rows]).frame(() => ({ width: TRACK, height: height() }));
}

function threadBlock(t: () => PanelThread): View {
  const sections = computed(() => t().sections.filter((sec) => sec.bars.some(inRange)));
  alignIds(THREAD_IDS);
  const header =
    HStack({ spacing: 6 }, [
      Text(() => t().title).font(11).weight('semibold').lineLimit(1).truncation('tail'),
      Spacer({ minLength: 4 }),
      Text(() => countLine(t().jobs.filter(inRange))).font(9).monospaced().color('tertiary').lineLimit(1).fixedSize().layoutPriority(2),
    ])
      .frame({ width: TRACK })
      .paddingTop(6)
      .hoverBackground('#7f7f7f1a')
      .cornerRadius(4)
      .help('Open this thread')
      .cursor('pointer')
      .onTap(() => openThread(t()));
  const rows = ForEach({ items: sections, key: (s) => s.cluster }, (s) => section(s(), t));
  alignIds(THREAD_IDS);
  return VStack({ spacing: 2, alignment: 'leading' }, [header, VStack({ spacing: 4, alignment: 'leading' }, [rows])]);
}

/* The timeline as one Canvas, where cmux has it: every thread, lane, gridline, bar and label is
   drawn in a single view, and cmux finds the bar under the pointer itself. Built from views, each bar
   is some twenty of them, and AppKit checks every view on screen three or four times per scroll
   event: a busy panel made scrolling all of cmux lag. Same layout and cards as the views below. */
const HEADER_H = 20;
function timeline(): View {
  const targets = new Map<string, { thread: PanelThread; bar?: PanelBar }>();
  const content = (): CanvasContent => {
    const items: CanvasItem[] = [];
    const hits: CanvasTarget[] = [];
    targets.clear();
    let y = 0;
    const threads = shown();
    threads.forEach((t, ti) => {
      if (ti) y += 6;
      const count = countLine(t.jobs.filter(inRange));
      const countW = Math.ceil(count.length * 5.5) + 4;
      items.push({ x: 0, y: y + 6, w: TRACK - countW - 6, h: HEADER_H - 6, text: t.title, size: 11, weight: 'semibold' });
      items.push({ x: TRACK - countW, y: y + 6, w: countW, h: HEADER_H - 6, text: count, size: 9, mono: true, color: 'tertiary', align: 'trailing' });
      if (t.id !== OTHER) {
        targets.set('thread:' + t.id, { thread: t });
        hits.push({ key: 'thread:' + t.id, x: 0, y, w: TRACK, h: HEADER_H, cursor: 'pointer', label: `Open ${t.title}` });
      }
      y += HEADER_H + 2;
      t.sections.filter((sec) => sec.bars.some(inRange)).forEach((sec, si) => {
        if (si) y += 4;
        const bars = [...sec.bars].filter(inRange).sort((a, b) => a.lane - b.lane);
        const lanes = Math.max(1, ...bars.map((b) => b.lane + b.rows));
        const height = laneY(lanes) - LANE_GAP;
        for (let l = 0; l < lanes; l++) items.push({ x: 0, y: y + laneY(l), w: TRACK, h: ROW_H, fill: '#7f7f7f10' });
        for (const h of ticks()) items.push({ x: tickX(h), y, w: 1, h: height, fill: h === 0 ? '#7f7f7f80' : '#7f7f7f26' });
        const geos = sectionGeometry(bars, lanes);
        for (const j of bars) {
          const g = geos.get(j.bar) ?? HIDDEN;
          const color = colorOf[j.group] ?? '#9AA3B2';
          const top = y + laneY(j.lane);
          const barH = j.rows * (ROW_H + LANE_GAP) - LANE_GAP;
          const inset = (ROW_H - BAR_H) / 2;
          items.push({ x: g.x0, y: top + inset, w: g.w, h: barH - 2 * inset, r: 3,
            fill: color + ({ queued: '1F', running: '40', done: '30', failed: '30' } as const)[j.state],
            stroke: j.state === 'queued' ? color : undefined });
          if (g.shade > 0) items.push({ x: g.x0, y: top + inset, w: g.shade, h: barH - 2 * inset, r: 3, fill: color + (j.state === 'running' ? 'E6' : '66') });
          if (g.labelW) items.push({ x: g.labelX, y: top, w: g.labelW, h: ROW_H, text: g.label, size: 10,
            color: j.state === 'running' || j.state === 'queued' ? 'primary' : 'secondary' });
          const x = g.labelW ? Math.min(g.x0, g.labelX) : g.x0;
          const right = Math.max(g.x0 + g.w, g.labelW ? g.labelX + g.labelW : 0);
          targets.set(j.bar, { thread: t, bar: j });
          hits.push({ key: j.bar, x, y: top, w: right - x, h: barH, cursor: 'pointer', tip: tipOf(j),
            menu: [
              { action: 'cockpit', title: j.url ? 'Open in cockpit' : 'No cockpit run' },
              { action: 'thread', title: 'Go to thread' },
              { action: 'copy', title: j.jobId ? `Copy job id ${j.jobId}` : 'No job id' },
            ] });
        }
        y += height;
      });
    });
    return { items, targets: hits, tipFill: '#262626', tipBorder: '#7f7f7f80' };
  };
  const data = computed(content);
  const height = computed(() => Math.max(0, ...data().items.map((i) => i.y + i.h)));
  return Canvas({
    content: data,
    onTap: (e) => {
      const hit = targets.get(e.key);
      if (!hit) return;
      const j = hit.bar;
      if (!j) return openThread(hit.thread);
      if (e.action === 'cockpit') return void (j.url && openURL(j.url));
      if (e.action === 'copy') return void (j.jobId && clipboard.write(j.jobId));
      openThread(hit.thread, j.surfaceId);
    },
  }).frame(() => ({ width: TRACK, height: height() }));
}

/* A job's hover card, the same lines as card() draws. */
function tipOf(j: PanelBar): CanvasTipLine[] {
  const facts = [j.cluster, j.jobId ? `job ${j.jobId}` : '', j.rows > 1 ? `${j.rows} lanes` : '', j.state, j.note].filter(Boolean).join(' · ');
  const [when, basis] = timesOf(j);
  return [
    { text: j.name, size: 11, weight: 'semibold', color: 'white', lines: 2 },
    ...(j.description ? [{ text: j.description, size: 10, color: 'white' }] : []),
    { text: facts, size: 9, color: '#B0B0B0', lines: 2 },
    { text: when, size: 13, weight: 'semibold', color: 'white', lines: 1, top: 4 },
    { text: basis, size: 9, color: '#B0B0B0', lines: 1 },
  ];
}

function countLine(jobs: PanelJob[]): string {
  const n = (s: string) => jobs.filter((j) => j.state === s).length;
  const parts = [[n('running'), 'run'], [n('queued'), 'queued'], [n('done') + n('failed'), 'ended']] as const;
  return parts.filter(([c]) => c).map(([c, w]) => `${c} ${w}`).join(' · ');
}

// ---------------------------------------------------------------------------
// Header: counts, zoom, axis, legend.
function chip(label: Bind<string>, tip: Bind<string>, onTap: () => void, active: () => boolean = () => false): View {
  return Text(label)
    .font(10)
    .monospaced()
    .weight('semibold')
    .color(() => (active() ? 'primary' : 'secondary'))
    .paddingHorizontal(5)
    .paddingVertical(1)
    .cornerRadius(4)
    .background(() => (active() ? '#7f7f7f33' : '#7f7f7f14'))
    .hoverBackground('#7f7f7f33')
    .help(tip)
    .cursor('pointer')
    .onTap(onTap);
}


/* The time axis, with zoom out (−) and in (+) at its two ends. Tick labels that would run into
   them are left out. */
const ZOOM_W = 18;
function axis(): View {
  return ZStack({ alignment: 'topLeading' }, [
    Rectangle().fill('clear').frame({ width: TRACK, height: 15 }),
    ...Array.from({ length: MAX_TICKS }, (_, i) => {
      const w = () => (i < ticks().length ? tickLabel(ticks()[i]!).length * 6 : 0);
      const x = () => (i < ticks().length ? clamp(tickX(ticks()[i]!) - w() / 2, 0, TRACK - w()) : 0);
      const hidden = () => i >= ticks().length || x() < ZOOM_W + 3 || x() + w() > TRACK - ZOOM_W - 3;
      return Text(() => (hidden() ? '' : tickLabel(ticks()[i]!)))
        .font(9)
        .monospaced()
        .color(() => (ticks()[i] === 0 ? 'secondary' : 'tertiary'))
        .frame(() => ({ width: w(), height: 15 }))
        .marginLeading(x);
    }),
    // Placed by a wrapper's padding: a node's own margin would widen its tap area across the row.
    at(() => 0, 0, chip('−', () => `Zoom out (${spanLabel(total())} across)`, () => zoom(1))),
    at(() => TRACK - ZOOM_W, 0, chip('+', () => `Zoom in (${spanLabel(total())} across)`, () => zoom(-1))),
  ]);
}

/* Node-hours per cluster your open threads used: every allocation of yours there (not only those
   a thread submitted) over the last day, week and month, counted live so running jobs tick up. */
/* One table, one row per cluster: node-hours of every allocation of yours there over the last
   day, week and month (counted live, so running jobs tick up), then debug and normal inline: your
   use against your per-user cap ("X/Y", green to red by how full) and the wait in hours a one-node
   job would have had at the last probe. Clusters: those your open threads use, and those that
   answered a queue probe. */
const queueOf = (c: string) => D.queues?.[c];
const legendClusters = computed(() => [...new Set([...openBars().map((b) => b.cluster), ...Object.keys(D.queues ?? {})])].filter((c) => c !== "unknown").sort());
const familyOf: Record<string, string> = {};
for (const g of D.groups) familyOf[g.cluster] ??= g.family;
const PERIODS = [['24h', 24], ['7d', 168], [`${USAGE_DAYS}d`, USAGE_DAYS * 24]] as const;
const COL_W = 34;
const LANES = ['debug', 'normal'] as const;
const nameW = computed(() => Math.max(40, ...legendClusters().map((c) => Math.ceil(c.length * 6.4) + 6)));

function hoursText(c: string, hours: number): string {
  const spans = D.usage[c];
  if (!spans?.length) return '–';
  const v = nodeHours(spans, minute(), hours);
  return v === 0 ? '0' : v < 10 ? v.toFixed(1) : String(Math.round(v));
}

function waitText(l: QueueLane, at: number): string {
  if (l.start === null) return '?';
  const m = Math.max(0, l.start - at) / 60;
  return m < 59.5 ? `${Math.round(m)}m` : `${Math.round(m / 60)}h`;
}
const occText = (l: QueueLane) => `${l.held}/${l.cap ?? '-'}`;

/* Green at 0, yellow half full, red at the cap; plain without a per-user cap, grey once stale. */
function hsl(h: number, s: number, l: number): string {
  const f = (n: number) => {
    const k = (n + h / 30) % 12;
    const v = l - s * Math.min(l, 1 - l) * Math.max(-1, Math.min(k - 3, 9 - k, 1));
    return Math.round(v * 255).toString(16).padStart(2, '0');
  };
  return '#' + f(0) + f(8) + f(4);
}
function occColor(l: QueueLane, stale: boolean): string {
  if (stale) return 'tertiary';
  if (l.cap === null || l.cap === 0) return 'secondary';
  return hsl(120 * (1 - clamp(l.held / l.cap, 0, 1)), 0.75, 0.55);
}
function laneTip(c: string, label: string, l: QueueLane | undefined, at: number): string {
  if (!l || !at) return `${c} ${label}: none found`;
  const unit = l.unit === 'jobs' ? 'running jobs' : l.unit === 'gpus' ? 'GPUs held' : 'nodes held';
  return [
    `${c} ${label} (${l.where})`,
    l.cap === null ? `${l.running} running, no per-user cap` : `${l.held}/${l.cap} ${unit} (per-user cap)` + (l.held >= l.cap ? ': at the cap, a new job waits for yours' : ''),
    l.start === null ? `wait: no estimate (${l.err})` : `wait for a 1-node job: ${waitText(l, at)} (sbatch --test-only)`,
    `${l.pending} waiting` + (l.submitCap === null ? '' : `, ${l.running + l.pending}/${l.submitCap} submitted`),
    `as of ${ago(minute() - at)} ago`,
  ].join(' · ');
}

const nameCell = (name: View) => HStack({ spacing: 0 }, [name, Spacer({ minLength: 0 })]).frame(() => ({ width: nameW() }));
const right = (w: number, kids: View[]) => HStack({ spacing: 0 }, [Spacer({ minLength: 0 }), ...kids]).frame({ width: w });
const tableRow = (kids: View[]) => HStack({ spacing: 0 }, [...kids, Spacer({ minLength: 0 })]).frame({ width: TRACK, alignment: 'leading' });
const mono = (t: Bind<string>, size = 10) => Text(t).font(size).monospaced().lineLimit(1).fixedSize();

const GAP_W = 14;
const LANE_W = Math.max(56, Math.floor((TRACK - 44 - COL_W * 3 - GAP_W) / 2));
const left = (w: number, kids: View[]) => HStack({ spacing: 0 }, [...kids, Spacer({ minLength: 0 })]).frame({ width: w });
const gap = () => Rectangle().fill('clear').frame({ width: GAP_W, height: 1 });

function queueCell(c: () => string, label: (typeof LANES)[number]): View {
  const q = () => queueOf(c());
  const lane = () => q()?.lanes.find((x) => x.label === label);
  const at = () => q()?.okAt ?? 0;
  const stale = () => !q()?.okAt || minute() - at() > 3600;
  return left(LANE_W, [
    mono(() => (lane() ? occText(lane()!) : '–')).weight('semibold').color(() => (lane() ? occColor(lane()!, stale()) : 'tertiary')),
    mono(() => (lane() ? '  ' + waitText(lane()!, at()) : '')).color(() => (stale() ? 'tertiary' : 'secondary')),
  ]).help(() => laneTip(c(), label, lane(), at()));
}

/* The last probe failed (VPN down, expired certificate): say so across both lanes. Queue data
   only changes with a rewrite of the file, so a row builds one or the other. */
function queueCells(c: () => string): View[] {
  const q = queueOf(c());
  if (!q?.error) return LANES.map((l) => queueCell(c, l));
  return [
    left(LANE_W * 2, [mono("can't connect", 9).color('tertiary')])
      .help(`${c()}: ${q.error}` + (q.okAt ? ` (last answer ${ago(minute() - q.okAt)} ago)` : '')),
  ];
}

function legend(): View {
  return VStack({ spacing: 4, alignment: 'leading' }, [
    tableRow([
      nameCell(mono('node-h', 9).color('tertiary')),
      ...PERIODS.map((p) => right(COL_W, [mono(p[0], 9).color('tertiary')])),
      gap(),
      ...LANES.map((l) => left(LANE_W, [mono(l, 9).color('tertiary')])),
    ]),
    ForEach({ items: legendClusters, key: (c) => c }, (c) =>
      tableRow([
        nameCell(Text(c).font(10).weight('semibold').color(() => familyOf[c()] ?? 'secondary').lineLimit(1).fixedSize()),
        ...PERIODS.map((p) => right(COL_W, [mono(() => hoursText(c(), p[1])).color('secondary')])),
        gap(),
        ...queueCells(c),
      ]).help(() => `${c()}: node-hours of all your jobs there, running ones up to now. A job on part of a node counts its share: the larger of its CPU and GPU share.`)),
  ]);
}

function ago(s: number): string {
  return s < 3600 ? `${Math.max(1, Math.round(s / 60))} min` : s < 86400 ? `${(s / 3600).toFixed(1)} h` : `${Math.round(s / 86400)} d`;
}

function noticeText(n: PanelNotice): string {
  const t = minute();
  let text = `${n.cluster}: ${n.text}`;
  if (n.until !== undefined) text += n.until <= t ? ' (expired)' : ` in ${ago(n.until - t)}`;
  if (n.since !== undefined) text += n.since === null ? ' (never answered)' : ` (last answer ${ago(t - n.since)} ago)`;
  return (n.level === 'warn' ? '⚠ ' : '') + text;
}

sidebar(() => {
  const head = [
    HStack({ spacing: 6 }, [
      Text('Slurm').font(13).weight('semibold'),
      Spacer({ minLength: 4 }),
      Text(() => countLine(shownJobs())).font(10).monospaced().color('secondary').lineLimit(1).fixedSize(),
    ]).frame({ width: TRACK }),
    legend(),
    Divider(),
    axis(),
    Text(() => (shownJobs().length ? '' : openBars().length ? 'No jobs in this range: zoom out.' : 'No jobs from open threads.'))
      .font(11).color('secondary').frame(() => ({ height: shownJobs().length ? 0 : 16 })),
  ];
  let threads: View;
  if (typeof Canvas === 'function') threads = timeline();
  else {
    alignIds(THREAD_IDS);
    threads = ForEach({ items: shown, key: (t) => t.id }, threadBlock);
    alignIds(THREAD_IDS);
  }
  setBuilt(true);
  const notices = D.notices.map((n) =>
    Text(() => noticeText(n))
      .font(10)
      .color(n.level === 'warn' ? 'orange' : 'secondary')
      .frame({ width: TRACK, alignment: 'leading' }));
  return VStack({ spacing: 6, alignment: 'leading' }, [...head, threads, ...notices, Spacer()])
    .paddingHorizontal(10)
    .frame({ maxWidth: 'infinity', alignment: 'leading' });
});
