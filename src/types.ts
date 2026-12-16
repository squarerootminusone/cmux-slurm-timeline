import type { QueueLane } from './queues.ts';
import type { UsageSpan } from './usage.ts';

/* The data the poller embeds in the sidebar file. Every time is epoch seconds, so the
   view can place bars against the live clock without the poller rewriting the file. */

export type JobState = 'running' | 'queued' | 'done' | 'failed';

export interface PanelJob {
  key: string;
  name: string;
  cluster: string;
  group: string;
  state: JobState;
  /** When it started, or when a queued job is expected to start; null = queued with no
      estimate, drawn from now for `duration`. */
  start: number | null;
  /** Last moment we know it was alive (a progress beat, a scheduler poll that saw it); null =
      alive at the latest poll, shaded up to now by the panel so the file need not change. */
  last: number | null;
  /** Expected or actual end. A running job past it is drawn up to now. */
  end: number;
  /** Seconds; used to draw a queued job that has no start estimate. */
  duration: number;
  /** What `end` and `duration` rest on: the job's time limit (an upper bound), an estimate (the
      thread's, progress, or a planned run time), how long jobs like it ran before, or null = a guess,
      only good for drawing. */
  basis: 'limit' | 'estimate' | 'past' | null;
  /** When the thread gave that estimate; null = it did not. */
  saidAt: number | null;
  /** Slurm job id (allocation), when known. */
  jobId: string | null;
  /** What a queued job waits on, or why it ended. Short. */
  note: string;
  /** What the job is for, shown on hover; empty when nobody said. */
  description: string;
  /** Terminal of the agent that submitted it, focused on tap; null = the thread's. */
  surfaceId: string | null;
  /** Its cockpit page, in the context menu. */
  url: string | null;
}

/* A bar covering `rows` lanes from `lane`: a job holding 4 GPUs is one bar 4 lanes tall, unless
   runs inside it take lanes of their own. */
export interface PanelBar extends PanelJob {
  /** Unique in its section. */
  bar: string;
  lane: number;
  rows: number;
  /** The name on it; empty on the rest of an allocation split around its runs. */
  label: string;
}

/* A thread's lanes on one cluster: as many as it ever holds GPUs at once there (the panel shows
   those the jobs in its range need). Jobs that do not overlap in time reuse the same lanes,
   whichever node they ran on. */
export interface PanelSection {
  cluster: string;
  lanes: number;
  bars: PanelBar[];
}

export interface PanelThread {
  /** cmux workspace id: the panel takes the live title and order from it, and hides closed ones. */
  id: string;
  /** Used only when the panel cannot see the workspace's title. */
  title: string;
  /** The agent's terminal, focused on tap (a job may name another in the same workspace). */
  surfaceId: string | null;
  /** One per run or allocation, for counts and the legend. */
  jobs: PanelJob[];
  sections: PanelSection[];
}

export interface PanelGroup {
  key: string;
  color: string;
  /** The cluster's colour family: every group on one cluster is a shade of it. */
  family: string;
  cluster: string;
  label: string;
  jobs: number;
  threads: number;
}

/* Times are epochs, not text, so "12 min ago" ticks in the panel without rewriting the file. */
export interface PanelNotice {
  cluster: string;
  text: string;
  level: 'info' | 'warn';
  /** Last good answer (null: never), shown as "last answer … ago". */
  since?: number | null;
  /** A deadline, shown as "in …". */
  until?: number;
}

export interface PanelData {
  /** Per cluster shown: allocations of the last 30 days, for node-hours (summed live by the panel). */
  usage: Record<string, UsageSpan[]>;
  /** Per cluster that ever answered: queue lanes as of `at` (`okAt` = last good answer). */
  queues: Record<string, { okAt: number | null; error: string | null; lanes: QueueLane[] }>;
  /** Hours across the panel when it opens (two thirds of it in the past). */
  span: number;
  /** The most "fit" may show, in hours before and after now. */
  before: number;
  after: number;
  /** "fit" covers jobs that ended this many hours back; older ones show when you zoom out. */
  recent: number;
  /** Track width in points. */
  track: number;
  threads: PanelThread[];
  groups: PanelGroup[];
  notices: PanelNotice[];
}
