import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import type { LaneRule } from './queues.ts';

/* One cluster. `match` patterns are case-insensitive regexes tried against the command that
   submitted a job, a cockpit run's provider text, or an ssh host. `exec` is how to run a read-only
   scheduler query there (argv; the query is appended as the last argument). Without `exec`, the
   poller reuses the plain `ssh … host` prefix of the command that submitted the job, if it had one. */
export interface ClusterRule {
  name: string;
  match: string[];
  exec?: string[];
  /** An ssh certificate whose expiry is worth showing (CSCS-style 24 h certs). launchd watches the
      file, so run scripts/install.sh again after changing this. */
  certFile?: string;
  /** Queue lanes to show, replacing the detected lane of the same label ([] args drops it). */
  lanes?: LaneRule[];
  /** false: never probe its queues (no row unless a thread has jobs there). */
  queues?: boolean;
}

export interface Config {
  /** Hours across the timeline when the panel (re)loads. */
  span: number;
  /** Longest timeline "fit" may show, hours before and after now. */
  before: number;
  after: number;
  /** "fit" covers jobs that ended this many hours back; zoom out for older ones. */
  recent: number;
  /** Track width in points; match it to your right-sidebar width. */
  track: number;
  /** Seconds between scheduler polls per cluster. */
  pollSeconds: number;
  /** Seconds between queue probes (wait estimate, running vs cap) per cluster. */
  queueSeconds: number;
  /** Only jobs submitted this many days back are polled. */
  lookbackDays: number;
  cockpit: { url: string; tokenFile: string } | null;
  clusters: ClusterRule[];
  /** Run a wrapper script a transcript submitted through (`/path/cscs.sh 'sbatch …'`) to poll its
      cluster. Off by default: such a script may do more than pass the query on (sync, deploy),
      and it would do that on every poll. */
  trustWrappers: boolean;
  /** Where the panel is written; cmux hot-reloads it. */
  sidebarFile: string;
  cmux: string;
}

/* Well-known clusters, by login-host patterns only, so ordinary words in a command
   ("lambda", "frontier", "euler") do not count as a cluster. */
export const DEFAULT_CLUSTERS: ClusterRule[] = [
  { name: 'CSCS', match: ['\\bcscs\\b', 'clariden', '\\.alps\\.cscs', 'daint', 'santis', 'iopsstor', 'capstor'] },
  { name: 'Jed', match: ['\\bjed\\d?\\b', 'jed\\.hpc\\.epfl'] },
  { name: 'Kuma', match: ['\\bkuma\\d?\\b'] },
  { name: 'Lyra', match: ['\\blyra\\d?\\b'] },
  { name: 'Izar', match: ['\\bizar\\b'] },
  { name: 'DelftBlue', match: ['delftblue'] },
  { name: 'Snellius', match: ['snellius'] },
  { name: 'Euler', match: ['euler\\.ethz'] },
  { name: 'LUMI', match: ['lumi\\.csc\\.fi', '\\blumi\\b'] },
  { name: 'Leonardo', match: ['leonardo\\.cineca', 'login\\.leonardo'] },
  { name: 'JUWELS', match: ['juwels', 'jureca', 'jusuf'] },
  { name: 'Isambard', match: ['isambard'] },
  { name: 'Perlmutter', match: ['perlmutter', '\\.nersc\\.gov'] },
  { name: 'Frontier', match: ['frontier\\.olcf'] },
  { name: 'Polaris', match: ['polaris\\.alcf'] },
  { name: 'Della', match: ['della\\.princeton', '\\bdella-gpu\\b'] },
  { name: 'Sherlock', match: ['sherlock\\.stanford'] },
  { name: 'Narval', match: ['narval', 'alliancecan'] },
  { name: 'Vast', match: ['vast\\.ai', '\\bvastai\\b'] },
  { name: 'Lium', match: ['\\blium\\b'] },
  { name: 'RunPod', match: ['runpod'] },
  { name: 'Lambda', match: ['lambdalabs', 'lambda\\.cloud'] },
];

export const CONFIG_DIR = path.join(os.homedir(), '.config', 'cmux-jobs');
export const CONFIG_FILE = path.join(CONFIG_DIR, 'config.json');
export const STATE_FILE = path.join(CONFIG_DIR, 'state.json');

export function expandHome(p: string): string {
  return p === '~' ? os.homedir() : p.startsWith('~/') ? path.join(os.homedir(), p.slice(2)) : p;
}

export function loadConfig(file = CONFIG_FILE): Config {
  let user: Partial<Config> = {};
  try {
    user = JSON.parse(fs.readFileSync(file, 'utf8')) as Partial<Config>;
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code !== 'ENOENT') throw new Error(`${file}: ${(e as Error).message}`);
  }
  // A rule may only add an exec or lanes to a built-in cluster: it keeps the built-in patterns.
  // Lanes without args count as empty (drop that lane).
  const userClusters = (user.clusters ?? []).map((c) => ({
    ...c,
    match: c.match ?? DEFAULT_CLUSTERS.find((d) => d.name.toLowerCase() === c.name.toLowerCase())?.match ?? [],
    lanes: c.lanes?.map((l) => ({ ...l, args: l.args ?? [] })),
  }));
  const named = new Set(userClusters.map((c) => c.name.toLowerCase()));
  return {
    span: user.span ?? 8,
    before: user.before ?? 12,
    after: user.after ?? 24,
    recent: user.recent ?? 6,
    track: user.track ?? 250,
    pollSeconds: user.pollSeconds ?? 180,
    queueSeconds: user.queueSeconds ?? 600,
    lookbackDays: user.lookbackDays ?? 7,
    cockpit: user.cockpit ?? null,
    trustWrappers: user.trustWrappers ?? false,
    // A user rule replaces the default of the same name and is tried first.
    clusters: [...userClusters, ...DEFAULT_CLUSTERS.filter((c) => !named.has(c.name.toLowerCase()))],
    sidebarFile: expandHome(user.sidebarFile ?? '~/.config/cmux/sidebars/jobs.js'),
    cmux: user.cmux ?? '/Applications/cmux.app/Contents/Resources/bin/cmux',
  };
}

/* The cluster a piece of text points at: the rule whose pattern matches earliest in it,
   so "cscs.sh 'sbatch …'; scp … jed:" is CSCS. */
export function classify(text: string, rules: ClusterRule[]): string | null {
  let best: { name: string; at: number } | null = null;
  for (const rule of rules) {
    for (const pattern of rule.match) {
      const m = new RegExp(pattern, 'i').exec(text);
      if (m && (!best || m.index < best.at)) best = { name: rule.name, at: m.index };
    }
  }
  return best?.name ?? null;
}
