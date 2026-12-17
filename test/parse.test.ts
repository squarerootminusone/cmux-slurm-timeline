import assert from 'node:assert/strict';
import test from 'node:test';
import { assemble, FAMILIES, pack } from '../src/assemble.ts';
import type { PanelJob, PanelSection } from '../src/types.ts';
import { certCleared, idleFromIoreg, shouldWrite } from '../src/poll.ts';
import { parseEta, pastRun } from '../src/eta.ts';
import { parseRoster } from '../src/roster.ts';
import { fetchBoard, parseBoard } from '../src/cockpit.ts';
import { classify, DEFAULT_CLUSTERS, loadConfig, type ClusterRule } from '../src/config.ts';
import { appendLedger, foldLedger, readLedger, type Submission } from '../src/ledger.ts';
import { idsInArgs, jobNameIn, parseArgs, shq, submittedIds } from '../src/cli.ts';
import { bareSlurm, respond } from '../src/hook.ts';
import { hookCommand, withHook, withoutHook } from '../src/settings.ts';
import { threadsOf, OTHER_THREAD } from '../src/poll.ts';
import { nodeHours, parseUsage, SIZES_SPLIT } from '../src/usage.ts';
import { HISTORY_HOURS } from '../src/zoom.ts';
import { appendHistory, readHistory, toCsv } from '../src/history.ts';
import { lanesFor, laneUse, optionOf, parseInfo, parseTest, queueDue, testQuery } from '../src/queues.ts';
import { followersIn, gpusIn, limitSeconds, liveness, parseQuery, QUERY_SPLIT, stateOf, USAGE_SPLIT } from '../src/slurm.ts';
import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const RULES: ClusterRule[] = [{ name: 'CSCS', match: ['cscs', 'clariden'], exec: ['true'] }, ...DEFAULT_CLUSTERS.filter((c) => c.name !== 'CSCS')];

/* A job as the ledger gives it. */
const S = (jobId: string, cluster: string, at: number, x: Partial<Submission> = {}): Submission =>
  ({ jobId, cluster, at, ws: 'W', surfaceId: null, cwd: '/x', name: jobId, description: '', eta: null, cancelledAt: null, ...x });

test('clusters: earliest match wins, and ordinary words are not clusters', () => {
  assert.equal(classify(`/tmp/cscs.sh 'sbatch a'; scp out jed:`, RULES), 'CSCS');
  assert.equal(classify(`ssh alice@10.0.56.10 -o HostKeyAlias=lyra.hpc.epfl.ch`, RULES), 'Lyra');
  assert.equal(classify(`python -c "f = lambda x: x"  # pareto frontier, euler step`, RULES), null);
  assert.equal(classify('ssh kuma sbatch serve_kuma.sbatch', RULES), 'Kuma');
});

test('slurm time limits in every format', () => {
  assert.equal(limitSeconds('30'), 1800);
  assert.equal(limitSeconds('30:00'), 1800);
  assert.equal(limitSeconds('01:00:00'), 3600);
  assert.equal(limitSeconds('1-00:00:00'), 86400);
  assert.equal(limitSeconds('2-12'), 2 * 86400 + 12 * 3600);
  assert.equal(limitSeconds('UNLIMITED'), null);
  assert.equal(stateOf('CANCELLED by 123'), 'failed');
});

test('sacct + squeue: arrays fold into one job, pending jobs take squeue start estimates', () => {
  const out = [
    '3722338|phys0|RUNNING|1792600000|1792700000|Unknown|1-00:00:00|None',
    '184585_0|em-arm|COMPLETED|1792800000|1792800100|1792803000|02:00:00|None',
    '184585_1|em-arm|RUNNING|1792800000|1792800200|Unknown|02:00:00|None',
    '184585_[2-11]|em-arm|PENDING|1792800000|Unknown|Unknown|02:00:00|JobArrayTaskLimit',
    '3799999|smoke|PENDING|1792900000|Unknown|Unknown|00:30:00|Dependency',
    '9999|other|RUNNING|1|2|Unknown|10|None',
    QUERY_SPLIT,
    '3799999|smoke|PENDING|1792900000|1792990000|1792991800|30:00|Dependency',
  ].join('\n');
  const jobs = parseQuery(out, new Set(['3722338', '184585', '3799999']));
  assert.equal(jobs.size, 3);
  const arr = jobs.get('184585')!;
  assert.equal(arr.tasks, 12);
  assert.equal(arr.tasksDone, 1);
  assert.equal(arr.state, 'running');
  assert.equal(arr.start, 1792800100);
  assert.equal(jobs.get('3799999')!.start, 1792990000);
  assert.equal(jobs.get('3799999')!.reason, 'Dependency');
  assert.equal(jobs.get('3722338')!.limit, 86400);
});

const NOW = 1_793_000_000;

/* The bars covering lane i of a section, left to right. */
const laneOf = (sec: PanelSection, i: number) => sec.bars.filter((b) => b.lane <= i && i < b.lane + b.rows);

const board = parseBoard(
  {
    ideas: [
      {
        id: 'idea1', slug: 'idea', title: 'Some idea',
        experiments: [
          { id: 'box1', title: 'latent TO box', status: 'running' },
          ...[0, 1, 2, 3].map((lane) => ({
            id: `lane${lane}`, parentId: 'box1', title: `ρ-VAE lane ${lane}`, status: 'running',
            runningSince: (NOW - 3 * 3600) * 1000, timings: { estimateMin: 600 },
            system: { provider: 'CSCS clariden', notes: `job 3722338 lane ${lane}` },
            progress: { pct: 0.25, updatedAt: (NOW - 1800) * 1000 },
          })),
          { id: 'next', parentId: 'box1', title: 'ρ-VAE seed 1', status: 'setting-up', system: { provider: 'CSCS clariden' } },
          { id: 'old', parentId: 'box1', title: 'finished one', status: 'finished' },
        ],
      },
    ],
  },
  'https://cockpit.example'
);

test('one thread, many jobs on two clusters; a shared allocation keeps one colour across threads', () => {
  const panel = assemble({
    now: NOW, span: 8, before: 12, after: 24, recent: 6, track: 240, rules: RULES, board, colors: {}, notices: [],
    threads: [
      {
        workspaceId: 'W1', title: 'Thread one', surfaceId: null,
        subs: [S('3722338', 'CSCS', NOW - 4 * 3600, { name: 'lanes', ws: 'W1' }), S('184585', 'Jed', NOW - 3600, { name: 'ce', ws: 'W1' })],
      },
      {
        workspaceId: 'W2', title: 'Thread two', surfaceId: null,
        subs: [S('3722338', 'CSCS', NOW - 4 * 3600, { name: 'lanes', ws: 'W2' })],
      },
    ],
    polls: {
      CSCS: { at: NOW - 60, okAt: NOW - 60, error: null, jobs: { '3722338': { id: '3722338', name: 'lanes', state: 'running', raw: 'RUNNING', submit: NOW - 4 * 3600, start: NOW - 3 * 3600, end: null, limit: 86400, reason: '', tasks: 1, tasksDone: 0, gpus: 4 } } },
      Jed: { at: NOW - 60, okAt: NOW - 600, error: 'Connection timed out', jobs: { '184585': { id: '184585', name: 'ce', state: 'running', raw: 'RUNNING', submit: NOW - 3600, start: NOW - 3000, end: null, limit: 7200, reason: '', tasks: 120, tasksDone: 37, gpus: 0 } } },
    },
  });
  const [w1, w2] = panel.threads;
  assert.equal(w1!.jobs.length, 5, '4 lanes + the Jed array; the lanes cover their allocation; a run with no job is not this thread\'s');
  assert.deepEqual(w1!.jobs.map((j) => j.cluster).sort(), ['CSCS', 'CSCS', 'CSCS', 'CSCS', 'Jed']);
  const lane = w1!.jobs.find((j) => j.key === 'cockpit:lane0')!;
  assert.equal(lane.group, 'CSCS#3722338', 'the job list keeps the allocation');
  assert.equal(lane.last, null, 'its allocation was running at the latest poll: the panel shades it to now, the file does not change');
  const beat = Math.floor((NOW - 1800) / 1800) * 1800; // beats count in 30-minute steps
  assert.equal(lane.end, NOW - 3 * 3600 + (beat - (NOW - 3 * 3600)) / 0.25, 'end extrapolated from the progress beat, not the poll');
  assert.equal(lane.basis, 'estimate');
  const jed = w1!.jobs.find((j) => j.cluster === 'Jed')!;
  assert.equal(jed.basis, 'limit', 'a bare Slurm job only has its time limit');
  assert.equal(jed.name, 'ce ×120');
  assert.equal(jed.last, NOW - 600, 'Jed is not answering: shaded only up to its last answer');
  assert.equal(lane.url, 'https://cockpit.example/research/idea?exp=lane0');
  assert.equal(jed.url, null, 'no run names this job');
  // Colour is the block of lanes. The other thread holds the same allocation, so its block is
  // the same group and colour.
  assert.equal(w2!.jobs.length, 1);
  const w1Block = laneOf(w1!.sections[0]!, 0)[0]!.group;
  assert.equal(w1Block, 'CSCS|W1|0+4');
  assert.equal(w2!.sections[0]!.bars[0]!.group, w1Block);
  const cscs = panel.groups.find((g) => g.key === w1Block)!;
  assert.equal(cscs.threads, 2);
  assert.equal(cscs.label, '4 lanes');
  const jedGroup = panel.groups.find((g) => g.cluster === 'Jed')!;
  assert.notEqual(cscs.family, jedGroup.family, 'each cluster has its own colour family');
  assert.ok(FAMILIES.some((f) => f.includes(cscs.color) && f[0] === cscs.family));
  assert.deepEqual([panel.span, panel.before, panel.after], [8, 12, 24], 'the window is the panel\'s to fit');
  // Lanes: the node's 4 GPUs are 4 lanes, each run on the lane its notes name. The allocation
  // alone, in W2, is 4 lanes named once.
  const cscsSec = w1!.sections.find((x) => x.cluster === 'CSCS')!;
  const cscsLanes = Array.from({ length: cscsSec.lanes }, (_, i) => laneOf(cscsSec, i));
  assert.deepEqual(cscsLanes.map((l) => l.map((b) => b.key)), [['cockpit:lane0'], ['cockpit:lane1'], ['cockpit:lane2'], ['cockpit:lane3']]);
  assert.deepEqual(w2!.sections[0]!.bars.map((b) => [b.label, b.lane, b.rows]), [['lanes', 0, 4]], 'the allocation alone is one bar 4 lanes tall');
});

test('colours stay put across passes', () => {
  const base = { now: NOW, span: 8, before: 12, after: 24, recent: 6, track: 240, rules: RULES, board: null, notices: [], polls: {} };
  const sub = (id: string, cluster: string) => S(id, cluster, NOW - 60);
  const first = assemble({ ...base, colors: {}, threads: [{ workspaceId: 'W', title: 't', surfaceId: null, subs: [sub('1', 'CSCS'), sub('2', 'Kuma')] }] });
  const second = assemble({ ...base, colors: { 'cluster:Kuma': 2, 'Kuma|W|0+1': 1 }, threads: [{ workspaceId: 'W', title: 't', surfaceId: null, subs: [sub('2', 'Kuma'), sub('3', 'Kuma')] }] });
  assert.equal(second.groups.find((g) => g.key === 'Kuma|W|0+1')!.color, FAMILIES[2]![1]);
  assert.equal(second.groups.find((g) => g.key === 'Kuma|W|1+1')!.color, FAMILIES[2]![0], 'a new block takes the first free shade');
  assert.equal(first.colors['cluster:CSCS'], 0);
  assert.equal(first.colors['cluster:Kuma'], 1);
});

test('the panel data does not depend on the clock between polls', () => {
  // Same inputs a minute apart give the same file, so cmux is not made to reload (which resets zoom).
  const inp = (now: number) => ({
    now, span: 8, before: 12, after: 24, recent: 6, track: 240, rules: RULES, board: null, colors: {}, notices: [],
    threads: [{ workspaceId: 'W', title: 't', surfaceId: null, subs: [S('7', 'CSCS', NOW - 7200, { name: 'x' })] }],
    polls: { CSCS: { at: NOW - 30, okAt: NOW - 30, error: null, jobs: { '7': { id: '7', name: 'x', state: 'running' as const, raw: 'RUNNING', submit: NOW - 7200, start: NOW - 7000, end: null, limit: 3600, reason: '', tasks: 1, tasksDone: 0, gpus: 1 } } } },
  });
  const a = assemble(inp(NOW)), b = assemble(inp(NOW + 50));
  assert.deepEqual(a.threads, b.threads, 'an overdue running job is not clamped to now in the file');
});

test('queued jobs waiting on an owned job are found through squeue dependencies', () => {
  const out = ['x', QUERY_SPLIT,
    '3769563|fno_flow|PENDING|1|Unknown|Unknown|40:00|Dependency|afterok:3769562(unfulfilled)',
    '3769600|eval|PENDING|1|Unknown|Unknown|10:00|Dependency|afterany:3769563_*(unfulfilled)',
    '3769700|other|PENDING|1|Unknown|Unknown|10:00|Priority|(null)',
  ].join('\n');
  const f = followersIn(out, new Set(['3769562', '3769563']));
  assert.deepEqual([...f], [['3769600', '3769563']], 'owned ids are not their own followers; unrelated jobs are ignored');
});

test('jobs on different nodes that do not overlap reuse the same lanes', () => {
  const job = (id: string, start: number, end: number | null, gpus: number) => ({
    id, name: `j${id}`, state: (end ? 'done' : 'running') as 'done' | 'running', raw: end ? 'COMPLETED' : 'RUNNING',
    submit: start, start, end, limit: 4 * 3600, reason: '', tasks: 1, tasksDone: 0, gpus,
  });
  const sub = (id: string) => S(id, 'CSCS', NOW - 6 * 3600);
  const panel = assemble({
    now: NOW, span: 8, before: 12, after: 24, recent: 6, track: 240, rules: RULES, board: null, colors: {}, notices: [],
    threads: [{ workspaceId: 'W', title: 't', surfaceId: null, subs: [sub('1'), sub('2'), sub('3')] }],
    polls: { CSCS: { at: NOW, okAt: NOW, error: null, jobs: {
      '1': job('1', NOW - 5 * 3600, NOW - 3 * 3600, 4), // node A, finished
      '2': job('2', NOW - 2 * 3600, null, 4), // node B, after it
      '3': job('3', NOW - 3600, null, 1), // while 2 runs
    } } },
  });
  const sec = panel.threads[0]!.sections[0]!;
  const lanes = Array.from({ length: sec.lanes }, (_, i) => laneOf(sec, i));
  assert.equal(lanes.length, 5);
  assert.deepEqual(lanes[0]!.map((b) => b.key), ['slurm:CSCS:1', 'slurm:CSCS:2']);
  assert.deepEqual(sec.bars.map((b) => [b.key, b.lane, b.rows]), [['slurm:CSCS:1', 0, 4], ['slurm:CSCS:2', 0, 4], ['slurm:CSCS:3', 4, 1]]);
  assert.deepEqual(lanes[4]!.map((b) => b.key), ['slurm:CSCS:3']);
  assert.deepEqual(new Set(lanes.slice(0, 4).flat().map((b) => b.group)), new Set(['CSCS|W|0+4']), 'jobs 1 and 2 share the block, so the colour');
  assert.equal(lanes[4]![0]!.group, 'CSCS|W|4+1');
  assert.equal(panel.threads[0]!.jobs.length, 3, 'counted once each, not per lane');
});

test('ended jobs stay in the data as far back as the widest zoom shows', () => {
  const done = (id: string, endH: number) => ({
    id, name: `j${id}`, state: 'done' as const, raw: 'COMPLETED', submit: NOW - (endH + 2) * 3600, start: NOW - (endH + 2) * 3600,
    end: NOW - endH * 3600, limit: 4 * 3600, reason: '', tasks: 1, tasksDone: 0, gpus: 1,
  });
  const sub = (id: string, agoH: number) => S(id, 'CSCS', NOW - agoH * 3600);
  const panel = assemble({
    now: NOW, span: 8, before: 12, after: 24, recent: 6, track: 240, rules: RULES, board: null, colors: {}, notices: [],
    threads: [{ workspaceId: 'W', title: 't', surfaceId: null, subs: [sub('1', 22), sub('2', 102), sub('3', 132)] }],
    polls: { CSCS: { at: NOW, okAt: NOW, error: null, jobs: { '1': done('1', 20), '2': done('2', HISTORY_HOURS - 10), '3': done('3', HISTORY_HOURS + 10) } } },
  });
  assert.deepEqual(panel.threads[0]!.jobs.map((j) => j.key), ['slurm:CSCS:1', 'slurm:CSCS:2'], 'past `recent`, still there to zoom out to');
  assert.equal(panel.recent, 6, 'the panel fits to `recent` hours');
});

test('GPU counts come from the allocated (else requested) TRES', () => {
  assert.equal(gpusIn('billing=288,cpu=288,gres/gpu=4,mem=460G,node=1'), 4);
  assert.equal(gpusIn('cpu=16,gres/gpu:rtx6000=2,gres/gpu=2,node=1'), 2);
  assert.equal(gpusIn('cpu=1,mem=4G,node=1'), 0);
});

test('node-hours count every allocation in the period, running ones up to now', () => {
  const spans = parseUsage([
    `1|${NOW - 40 * 3600}|${NOW - 30 * 3600}|2|normal|billing=576,cpu=576,gres/gpu=8,node=2`, // 2 whole nodes, 10 h
    `2_7|${NOW - 3600}|Unknown|1|standard|billing=72,cpu=72,mem=200G,node=1`, // running for an hour
    `3|Unknown|Unknown|1|standard|`, // pending: holds nothing
    `4|${NOW - 7200}|${NOW - 3600}|1|rtx6000|cpu=8,gres/gpu:rtx=1,gres/gpu=1,node=1`, // 1 of 8 GPUs
    SIZES_SPLIT,
    'normal*|288|gpu:4(S:0-3)', 'standard|72|(null)', 'rtx6000|128|gpu:nvidia_rtx_pro_6000:8(S:0-1,4-5)',
  ].join('\n'));
  assert.equal(spans.length, 3);
  assert.equal(spans.find((x) => x[0] === NOW - 7200)![2], 0.125, 'a share of a node, not a whole one');
  assert.equal(nodeHours(spans.filter((x) => x[0] !== NOW - 7200), NOW, 24), 1);
  assert.equal(nodeHours(spans, NOW, 24), 1.125);
  assert.equal(nodeHours(spans, NOW, 36), 1 + 0.125 + 2 * 6, 'only the part inside the period');
  assert.equal(nodeHours(spans, NOW, 168), 21.125);
});

test('the panel is rewritten at once only for what you want to see now', () => {
  const prev = { writtenAt: NOW - 600, writtenView: 'v', writtenJobs: { a: 'running', b: 'done' }, writtenNotices: '[]' };
  const same = { a: 'running', b: 'done' };
  assert.equal(shouldWrite(prev, same, '[]', 'v', NOW), false, 'node-hours, beats or lanes moving: wait');
  assert.equal(shouldWrite(prev, { a: 'done', b: 'done' }, '[]', 'v', NOW), true, 'a job ended');
  assert.equal(shouldWrite(prev, { ...same, c: 'queued' }, '[]', 'v', NOW), true, 'a new job');
  assert.equal(shouldWrite(prev, { a: 'running' }, '[]', 'v', NOW), false, 'an ended job ageing out can wait');
  assert.equal(shouldWrite(prev, { b: 'done' }, '[]', 'v', NOW), true, 'a live job gone');
  assert.equal(shouldWrite(prev, same, '[["Jed","unreachable","warn"]]', 'v', NOW), true, 'a cluster went dark');
  assert.equal(shouldWrite(prev, same, '[]', 'v2', NOW), true, 'a new view');
  assert.equal(shouldWrite(prev, same, '[]', 'v', NOW + 1200), true, 'and anything else within half an hour');
  const just = { ...prev, writtenAt: NOW - 30 };
  assert.equal(shouldWrite(just, { a: 'done', b: 'done' }, '[]', 'v', NOW), false, 'not again right after a write');
  assert.equal(shouldWrite(just, same, '[]', 'v2', NOW), true, 'unless the view changed');
  const said = { ...prev, writtenEnds: { a: 5000 } };
  assert.equal(shouldWrite(said, same, '[]', 'v', NOW, { a: 5100 }), false, 'an ETA that barely moved');
  assert.equal(shouldWrite(said, same, '[]', 'v', NOW, { a: 5600 }), true, 'an ETA that moved');
  assert.equal(shouldWrite(prev, same, '[]', 'v', NOW, { a: 5000 }), true, 'a first ETA');
});

test('a live job ends by its thread, else by past runs, else at its limit', () => {
  const job = (id: string, name: string, state: 'running' | 'queued' | 'done', start: number | null, end: number | null = null) =>
    ({ id, name, state, raw: state.toUpperCase(), submit: NOW - 9000, start, end, limit: 7200, reason: '', tasks: 1, tasksDone: 0, gpus: 1 });
  const jobs = Object.fromEntries([
    job('5001', 'nabla-s41', 'done', NOW - 9000, NOW - 7800), job('5002', 'nabla-s42', 'done', NOW - 7000, NOW - 5600),
    job('5003', 'nabla-s43', 'running', NOW - 600), job('5004', 'nabla-s44', 'running', NOW - 600), job('5005', 'nabla-s45', 'queued', null),
    job('5006', 'nabla-s46', 'queued', null), job('5007', 'other', 'running', NOW - 600), job('5008', 'nabla-s48', 'running', NOW - 3000),
    job('5009', 'nabla-s49', 'running', NOW - 600), job('5010', 'wrap', 'running', NOW - 600), job('5011', 'wrap', 'done', NOW - 9000, NOW - 7800),
  ].map((j) => [j.id, j]));
  const etas: Record<string, Submission['eta']> = { 5004: { at: NOW - 60, done: NOW + 1000 }, 5006: { at: NOW - 60, run: 900 }, 5009: { at: NOW - 60, done: NOW + 99999 } };
  const subs = Object.keys(jobs).map((jobId) => S(jobId, 'Kuma', NOW - 9000, { name: 'x', eta: etas[jobId] ?? null }));
  const panel = assemble({
    now: NOW, span: 8, before: 12, after: 24, recent: 6, track: 240, rules: RULES, board: null, colors: {}, notices: [],
    threads: [{ workspaceId: 'W', title: 't', surfaceId: null, subs }],
    polls: { Kuma: { at: NOW, okAt: NOW, error: null, jobs } },
  });
  const of = (id: string) => {
    const j = panel.threads[0]!.jobs.find((x) => x.jobId === id)!;
    return [j.basis, j.state === 'queued' ? j.duration : j.end - NOW, j.saidAt === null ? null : j.saidAt - NOW];
  };
  assert.equal(pastRun(jobs['5003']!, Object.values(jobs)), 1300);
  assert.deepEqual(of('5003'), ['past', 700, null]);
  assert.deepEqual(of('5004'), ['estimate', 1000, -60]);
  assert.deepEqual(of('5005'), ['past', 1300, null]);
  assert.deepEqual(of('5006'), ['estimate', 900, -60]);
  assert.deepEqual(of('5007'), ['limit', 6600, null], 'no past runs');
  assert.deepEqual(of('5008'), ['limit', 4200, null], 'it outlasted the past runs');
  assert.deepEqual(of('5009'), ['limit', 6600, null], 'never past the limit');
  assert.deepEqual(of('5010'), ['limit', 6600, null], 'jobs nobody named are not alike');
});

test('a run\'s ETA stops where its allocation\'s time limit ends it', () => {
  const b = parseBoard({ ideas: [{ id: 'i', slug: 'i', title: 'I', experiments: [
    { id: 'r', title: 'the run', status: 'running', runningSince: (NOW - 3600) * 1000, timings: { estimateMin: 240 }, system: { provider: 'CSCS clariden', notes: 'job 3722338' } },
  ] }] }, 'https://c');
  const jobs = { '3722338': { id: '3722338', name: 'x', state: 'running' as const, raw: 'RUNNING', submit: NOW - 3 * 3600, start: NOW - 3 * 3600, end: null, limit: 4 * 3600, reason: '', tasks: 1, tasksDone: 0, gpus: 1 } };
  const panel = assemble({
    now: NOW, span: 8, before: 12, after: 24, recent: 6, track: 240, rules: RULES, board: b, colors: {}, notices: [],
    threads: [{ workspaceId: 'W', title: 't', surfaceId: null, subs: [S('3722338', 'CSCS', NOW - 3 * 3600, { eta: { at: NOW - 60, done: NOW + 7200 } })] }],
    polls: { CSCS: { at: NOW, okAt: NOW, error: null, jobs } },
  });
  const r = panel.threads[0]!.jobs.find((j) => j.key === 'cockpit:r')!;
  assert.deepEqual([r.end - NOW, r.basis], [3600, 'limit']);
});

test('a job and its one cockpit run share the ETA; progress measured since outranks it', () => {
  const b = (updatedAt: number) => parseBoard({ ideas: [{ id: 'i', slug: 'i', title: 'I', experiments: [
    { id: 'r', title: 'the run', status: 'running', runningSince: (NOW - 7200) * 1000, timings: { estimateMin: 240 }, system: { provider: 'CSCS clariden', notes: 'job 3722338' }, progress: { pct: 0.5, updatedAt: updatedAt * 1000 } },
  ] }] }, 'https://c');
  const jobs = { '3722338': { id: '3722338', name: 'x', state: 'running' as const, raw: 'RUNNING', submit: NOW - 7200, start: NOW - 7200, end: null, limit: 86400, reason: '', tasks: 1, tasksDone: 0, gpus: 1 } };
  const ends = (updatedAt: number) => assemble({
    now: NOW, span: 8, before: 12, after: 24, recent: 6, track: 240, rules: RULES, board: b(updatedAt), colors: {}, notices: [],
    threads: [{ workspaceId: 'W', title: 't', surfaceId: null, subs: [S('3722338', 'CSCS', NOW - 7200, { eta: { at: NOW - 1800, done: NOW + 500 } })] }],
    polls: { CSCS: { at: NOW, okAt: NOW, error: null, jobs } },
  }).threads[0]!.jobs.map((j) => [j.key.split(':')[0], j.saidAt !== null]);
  assert.ok(ends(NOW - 3600).length && ends(NOW - 3600).every(([, said]) => said));
  assert.ok(ends(NOW).every(([, said]) => !said));
});

test('a renewed certificate clears its warning without waiting', () => {
  const warn = '[[["CSCS","ssh certificate expires","warn"]],[]]';
  assert.equal(certCleared(warn, '[[],[]]'), true);
  assert.equal(certCleared(warn, warn), false);
  assert.equal(certCleared(warn, '[[["Jed","ssh certificate expires","warn"]],[]]'), true, 'another cluster still warns');
  assert.equal(certCleared('[[],[]]', warn), false, 'a new warning can wait');
  assert.equal(certCleared('[[["CSCS","unreachable","warn"]],[]]', '[[],[]]'), false);
  assert.equal(certCleared('', '[[],[]]'), false, 'nothing written yet');
});

test('input idle time comes from the HID registry, and a missing one does not block writes', () => {
  assert.equal(idleFromIoreg('  "HIDIdleTime" = 5430216083\n'), 5.430216083);
  assert.equal(idleFromIoreg(''), Infinity);
});

const Q = '@@cmux-jobs-q@@';
const CSCS_INFO = [
  'PartitionName=normal AllowQos=normal Default=YES QoS=normalp State=UP MaxTime=12:00:00\nPartitionName=debug AllowQos=normal Default=NO QoS=debug-qos State=UP MaxTime=01:30:00\nPartitionName=low AllowQos=slowdown Default=NO QoS=N/A State=UP',
  'normal|||\ndebug-qos|1|2|\nnormalp|||\ngpuq|||gres/gpu=8',
  'normal|normal||root\n|normal|normal|proj1',
  '101|debug|normal|RUNNING|1\n102|debug|normal|PENDING|1\n103|normal|normal|RUNNING|4\n104|h100|gpuq|RUNNING|1',
  '101|cpu=288,gres/gpu=4,node=1\n103|cpu=1152,gres/gpu=16,node=4\n104|cpu=32,gres/gpu=2,node=1',
  'normal*|gpu:4\ndebug|gpu:4\nlow|gpu:4\nxfer|(null)',
].join(`\n${Q}\n`);

test('queues: debug and default-partition lanes, caps from the partition QOS, account from the association', () => {
  const info = parseInfo(CSCS_INFO);
  assert.equal(info.account, 'proj1');
  const lanes = lanesFor(info);
  assert.deepEqual(lanes, [{ label: 'debug', args: ['-p', 'debug'] }, { label: 'normal', args: ['-p', 'normal'] }]);
  const debug = laneUse(info, lanes[0]!);
  assert.deepEqual([debug.unit, debug.held, debug.cap, debug.pending, debug.submitCap], ['jobs', 1, 1, 1, 2]);
  const normal = laneUse(info, lanes[1]!);
  assert.deepEqual([normal.held, normal.cap], [1, null]);
  // A job QOS with a per-user GPU cap counts GPUs under it wherever they run.
  const kuma = laneUse(info, { label: 'normal', args: ['-p', 'h100', '-q', 'gpuq'] });
  assert.deepEqual([kuma.unit, kuma.held, kuma.cap], ['gpus', 2, 8]);
  assert.deepEqual(lanesFor(info, [{ label: 'debug', args: [] }, { label: 'gpu', args: ['-p', 'low'] }]).map((l) => l.label), ['normal', 'gpu']);
  const q = testQuery(info, lanes);
  assert.match(q, /'sbatch' '--test-only' '-J' 'cmux-jobs-probe' '-A' 'proj1' '--gres=gpu:1' '-p' 'debug' '--wrap=true'/);
});

test('queues: the tightest of the partition and job QOS caps; no lane without a partition to land in', () => {
  const info = parseInfo([
    'PartitionName=gpu Default=NO QoS=part_gpu State=UP',
    'normal|||\ndebug|1|5|\npart_gpu|||gres/gpu=400',
    '|disable|disable|course\n|debug,normal|normal|lab',
    '7|gpu|debug|RUNNING|1',
    '7|cpu=8,gres/gpu=1,node=1',
    'gpu|gpu:8',
    'lab',
  ].join(`\n${Q}\n`));
  assert.equal(info.account, 'lab');
  assert.deepEqual(lanesFor(info), [], 'a debug QOS alone needs a default partition');
  const debug = laneUse(info, { label: 'debug', args: ['-p', 'gpu', '-q', 'debug'] });
  assert.deepEqual([debug.unit, debug.held, debug.cap, debug.submitCap], ['jobs', 1, 1, 5]);
  assert.equal(info.defaultQos, 'normal', "the default account's QOS, not the first association's");
  const normal = laneUse(info, { label: 'normal', args: ['-p', 'gpu'] });
  assert.deepEqual([normal.unit, normal.held, normal.cap], ['gpus', 1, 400]);
  assert.equal(parseTest('sbatch: [ESTIMATION] cost CHF 0.00\nsbatch: │ account │\nsbatch: Job 1 to start at 1797265461 using 1 processors').start, 1797265461);
});

test('queues: test-only start estimates and submit-filter refusals', () => {
  assert.deepEqual(parseTest('sbatch: Job 4183796 to start at 1797263355 a using 288 processors on nodes nid007660 in partition debug'), { start: 1797263355, err: '' });
  assert.equal(parseTest('\nERROR: you must specify a project account (-A <account>)\n\nsbatch: error: cli_filter plugin terminated with error').err, 'you must specify a project account (-A <account>)');
  assert.equal(parseTest('sbatch: error: Batch job submission failed: Invalid account').err, 'Batch job submission failed: Invalid account');
  assert.equal(optionOf(['--partition=x', '-qfoo'], '-q', '--qos'), 'foo');
  assert.equal(optionOf(['--partition=x'], '-p', '--partition'), 'x');
});

test('history: partition load from sinfo and squeue counts, kept as JSON lines and exported as CSV', () => {
  const info = parseInfo(['PartitionName=gpu Default=YES State=UP', '', '', '', '', 'gpu|gpu:4', '', 'gpu|300/20/8/328\ncpu|1/2/0/3', 'gpu|RUNNING|250\ngpu,cpu|PENDING|7\ngpu|PENDING|40'].join(`\n${Q}\n`));
  assert.deepEqual(info.load.gpu, { alloc: 300, idle: 20, other: 8, total: 328, running: 250, pending: 47 });
  const hidden = parseInfo(['PartitionName=gpu Default=YES State=UP', '', '', '1|gpu|normal|RUNNING|1', '', '', '', 'gpu|1/0/0/1', 'gpu|RUNNING|1'].join(`\n${Q}\n`));
  assert.deepEqual([hidden.load.gpu!.running, hidden.load.gpu!.pending], [null, null], 'only your own jobs visible');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'cmuxj-hist-'));
  const lane = { label: 'debug', where: 'gpu', start: 1000 + 600, err: '', unit: 'jobs' as const, held: 1, cap: 1, running: 1, pending: 0, submitCap: 2 };
  appendHistory({ t: 1000, cluster: 'X', lanes: [lane], load: { gpu: info.load.gpu! } }, dir);
  appendHistory({ t: 1600, cluster: 'X', error: 'ssh: connect timed out, again' }, dir);
  const csv = toCsv(readHistory(dir)).trim().split('\n');
  assert.equal(csv.length, 4);
  assert.equal(csv[1], '1970-01-01T00:16:40.000Z,X,lane,debug,10,1,1,jobs,1,0,,,,,,,');
  assert.equal(csv[2], '1970-01-01T00:16:40.000Z,X,partition,gpu,,,,,,,300,20,8,328,250,47,');
  assert.match(csv[3]!, /,error,.*"ssh: connect timed out, again"$/);
});

test('lanes: no allocation known leaves unclaimed lanes empty; lanes numbered from 1 shift down', () => {
  const run = (key: string): PanelJob => ({ key, name: key, cluster: 'X', group: 'g', state: 'running', start: 100, last: null, end: 200, duration: 100, basis: null, saidAt: null, jobId: null, note: '', description: '', surfaceId: null, url: null });
  const empty = pack([{ cluster: 'X', alloc: null, gpus: 4, runs: [{ job: run('r1'), lane: 1 }] }], 150, 'X');
  assert.deepEqual(empty.bars.map((b) => [b.key, b.lane]), [['r1', 1]]);
  const oneBased = pack([{ cluster: 'X', alloc: run('alloc'), gpus: 4, runs: [1, 2, 3, 4].map((l) => ({ job: run(`r${l}`), lane: l })) }], 150, 'X');
  assert.equal(oneBased.lanes, 4);
  assert.deepEqual(oneBased.bars.map((b) => [b.key, b.lane]), [['r1', 0], ['r2', 1], ['r3', 2], ['r4', 3]]);
});

test('a silent sacct is not "no such job"; squeue lists what is queued or running', () => {
  const quiet = liveness(`\n${QUERY_SPLIT}\n41|a|PENDING|1|0|0|1:00|Priority|\n@@cmux-jobs-usage@@\n@@cmux-jobs-sizes@@\n`);
  assert.equal(quiet.acctAnswered, false);
  assert.deepEqual([...quiet.queued], ['41']);
  assert.equal(liveness(`41|a|PENDING|1|0|0|1:00|Priority||\n${QUERY_SPLIT}\n`).acctAnswered, true);
});

test('config: a rule that only adds exec keeps the built-in patterns; lanes without args are empty', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'cmuxj-cfg-'));
  const f = path.join(dir, 'config.json');
  fs.writeFileSync(f, JSON.stringify({ clusters: [{ name: 'Jed', exec: ['ssh', 'jed'], lanes: [{ label: 'debug' }] }] }));
  const cfg = loadConfig(f);
  const jed = cfg.clusters.find((c) => c.name === 'Jed')!;
  assert.ok(jed.match.length > 0);
  assert.equal(classify(`ssh jed 'sbatch a.sh'`, cfg.clusters), 'Jed');
  assert.deepEqual(jed.lanes, [{ label: 'debug', args: [] }]);
});

test('cockpit: a missing token is a notice, not a crash', async () => {
  const r = await fetchBoard({ url: 'https://cockpit.example', tokenFile: path.join(os.tmpdir(), 'no-such-token-file') });
  assert.ok('error' in r && /token/.test(r.error));
});

test('a job says what its thread said it is for, else its cockpit run, and names the terminal that recorded it', () => {
  const b = parseBoard({ ideas: [{ id: 'i', title: 'Idea', experiments: [
    { id: 'a', title: 'A long title', shortTitle: 'A', status: 'finished' },
    { id: 'b', title: 'B', status: 'finished', description: 'Repeats **[[exp:a]]**\non `two` nodes', system: { notes: 'job 4242' } },
  ] }] }, 'https://cockpit.example');
  assert.deepEqual(b.all.map((r) => r.description), ['A long title', 'Repeats A on two nodes']);
  const panel = assemble({
    now: NOW, span: 8, before: 12, after: 24, recent: 6, track: 240, rules: RULES, board: b, colors: {}, notices: [], polls: {},
    threads: [{ workspaceId: 'W', title: 't', surfaceId: 'S2', subs: [S('3713994', 'CSCS', NOW - 60, { description: 'Submit the profile job', surfaceId: 'S1' }), S('4242', 'CSCS', NOW - 60)] }],
  });
  assert.deepEqual(panel.threads[0]!.jobs.map((j) => [j.jobId, j.description, j.surfaceId]),
    [['3713994', 'Submit the profile job', 'S1'], ['4242', 'Repeats A on two nodes', null]]);
});

test('roster: one row per job, array tasks folded, the sbatch line may hold the delimiter', () => {
  const out = 'junk\n@@cmux-jobs-roster@@\n'
    + '4209337|o-abscheck5|1797434944|COMPLETED|1797435283|/scratch/p2p|sbatch --parsable abscheck5.sbatch\n'
    + '296001_1|arr|1797432000|COMPLETED|1797433000|/s|sbatch --array=1-3 a.sbatch\n'
    + '296001_2|arr|1797432000|RUNNING|Unknown|/s|sbatch --array=1-3 a.sbatch\n'
    + '296002|wrap|1797432100|PENDING|Unknown|/s|sbatch --wrap=a | b\n';
  const r = parseRoster(out);
  assert.deepEqual([...r.keys()], ['4209337', '296001', '296002']);
  assert.equal(r.get('296001')!.state, 'running');
  assert.equal(r.get('296002')!.line, 'sbatch --wrap=a | b');
  assert.equal(r.get('4209337')!.end, 1797435283);
});


test('ledger: the first record owns a job; later ones from any thread change what it is for and its ETA', () => {
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'cmuxj-ledger-')), 'jobs.jsonl');
  const base = { cluster: 'Lyra', ws: 'A', surface: 'SA', cwd: '/p/proj' };
  appendLedger({ t: 100, op: 'submit', ids: ['11', '12'], ...base, name: 'train', desc: 'sweep', eta: { run: 1500 } }, file);
  fs.appendFileSync(file, '{"torn\n');
  appendLedger({ t: 200, op: 'set', ids: ['12'], ...base, ws: 'B', surface: 'SB', eta: { done: 999 } }, file);
  appendLedger({ t: 300, op: 'set', ids: ['13'], ...base, ws: 'B', surface: 'SB', desc: 'a chain on the cluster' }, file);
  appendLedger({ t: 400, op: 'cancel', ids: ['11', '99'], ...base }, file);
  appendLedger({ t: 50, op: 'submit', ids: ['12'], cluster: 'Kuma', ws: 'C', surface: null, cwd: '/', desc: 'same id elsewhere' }, file);
  const jobs = foldLedger(readLedger(file));
  assert.deepEqual([...jobs.keys()].sort(), ['Kuma#12', 'Lyra#11', 'Lyra#12', 'Lyra#13'], 'a cancel of an unknown id records nothing');
  const j12 = jobs.get('Lyra#12')!;
  assert.deepEqual([j12.ws, j12.surfaceId, j12.description, j12.name, j12.eta], ['A', 'SA', 'sweep', 'train', { at: 200, done: 999 }]);
  assert.equal(jobs.get('Lyra#11')!.cancelledAt, 400);
  assert.equal(jobs.get('Lyra#13')!.ws, 'B');
  assert.deepEqual([...foldLedger(readLedger(file), 150).keys()].sort(), ['Lyra#13'], 'records older than the lookback are dropped');
});

test('--eta: a run time, an end on the clock, or both', () => {
  const at = Math.floor(new Date(2026, 11, 16, 14, 0).getTime() / 1000);
  const clock = (d: number, h: number, m: number) => Math.floor(new Date(2026, 11, d, h, m).getTime() / 1000);
  assert.deepEqual(parseEta('25m', at), { at, run: 1500 });
  assert.deepEqual(parseEta('1h20m', at), { at, run: 4800 });
  assert.deepEqual(parseEta('2 hours', at), { at, run: 7200 });
  assert.deepEqual(parseEta('16:40', at), { at, done: clock(16, 16, 40) });
  assert.deepEqual(parseEta('done 09:10', at), { at, done: clock(17, 9, 10) }, 'an earlier time is tomorrow');
  assert.deepEqual(parseEta('Fri 02:10', at), { at, done: clock(18, 2, 10) });
  assert.deepEqual(parseEta('25m, done 16:40', at), { at, run: 1500, done: clock(16, 16, 40) });
  assert.equal(parseEta('soon', at), null);
});

test('cbatch: our long options are taken out, everything else kept in order for sbatch; ids in the output', () => {
  const o = parseArgs(['--cluster', 'Lyra', '--desc=what it is', '-c', '4', '--eta', '25m', '--dir', '~/x', '-J', 'n', 'a b.sbatch', '-d', 'afterok:5']);
  assert.deepEqual([o.cluster, o.desc, o.eta, o.dir, o.rest, o.cmd], ['Lyra', 'what it is', '25m', '~/x', ['-c', '4', '-J', 'n', 'a b.sbatch', '-d', 'afterok:5'], null], "sbatch's -c, -d pass through");
  assert.deepEqual(parseArgs(['--cluster', 'L', '--', './submit.sh', '--eta', 'x']).cmd, ['./submit.sh', '--eta', 'x'], 'after --, nothing is ours');
  assert.throws(() => parseArgs(['--eta']), /needs a value/);
  assert.equal(shq('a.sbatch'), 'a.sbatch');
  assert.equal(shq("it's here"), `'it'\\''s here'`);
  assert.equal(shq('--export=ALL,X=1'), '--export=ALL,X=1');
  assert.deepEqual(submittedIds('syncing…\nSubmitted batch job 4208449\n4208450;lyra\nstep 1200 done\n'), ['4208449', '4208450']);
  assert.equal(jobNameIn(['--job-name=fno', 'a.sbatch']), 'fno');
  assert.equal(jobNameIn(['-J', 'fno', 'a.sbatch']), 'fno');
  assert.equal(jobNameIn(['a.sbatch']), null);
  assert.deepEqual(idsInArgs(['update', 'JobId=296151', 'TimeLimit=4:00:00']), ['296151']);
  assert.deepEqual(idsInArgs(['hold', '296151,296152_3']), ['296151', '296152_3']);
  assert.deepEqual(idsInArgs(['update', '5', '--eta']), ['5']);
});

test('hook: bare sbatch, scancel and job-changing scontrol are refused; reading about them is not', () => {
  for (const c of ['sbatch x.sh', 'ssh lyra sbatch --parsable x', 'ssh -i k host "cd d && sbatch x"', 'J=$(sbatch --parsable x)', "ssh lyra 'scancel 123'",
    "bash -c 'sbatch a'", 'echo hi; scontrol hold 5', 'ccontrol update 1 --eta 5m && scancel 2'])
    assert.ok(bareSlurm(c), c);
  for (const c of ['grep -rn sbatch .', 'cat train.sbatch', 'rg "sbatch" src', 'scontrol show job 1', 'sacct -j 5', 'cat > a.sh <<EOF\nsbatch x\nEOF',
    'cbatch --cluster Lyra --desc a --eta 1h -- sbatch x', 'cbatch --cluster L --desc a --eta 1h run.sbatch', 'ccontrol hold 5', 'ccancel 5'])
    assert.equal(bareSlurm(c), null, c);
  const deny = respond({ hook_event_name: 'PreToolUse', tool_name: 'Bash', tool_input: { command: 'ssh lyra scancel 5' } }) as { hookSpecificOutput: { permissionDecision: string; permissionDecisionReason: string } };
  assert.equal(deny.hookSpecificOutput.permissionDecision, 'deny');
  assert.match(deny.hookSpecificOutput.permissionDecisionReason, /ccancel \[--cluster C\] ID/);
  const ctl = respond({ hook_event_name: 'PreToolUse', tool_name: 'Bash', tool_input: { command: 'ssh lyra scontrol hold 5' } }) as { hookSpecificOutput: { permissionDecisionReason: string } };
  assert.match(ctl.hookSpecificOutput.permissionDecisionReason, /`ccontrol hold …`/);
  const post = (command: string, stdout: string) => respond({ hook_event_name: 'PostToolUse', tool_name: 'Bash', tool_input: { command }, tool_response: { stdout } }) as { hookSpecificOutput: { additionalContext: string } } | null;
  assert.match(post('./train.sh', 'Submitted batch job 41\n')!.hookSpecificOutput.additionalContext, /ccontrol update 41 --cluster C/);
  assert.equal(post('cbatch --cluster L --desc a --eta 1h -- ./train.sh', 'Submitted batch job 41\n'), null);
  assert.equal(post('ls', 'x'), null);
  const hook = (input: string) => spawnSync('sh', [path.join(import.meta.dirname, '../scripts/hook.sh')], { input, encoding: 'utf8' });
  const r = hook(JSON.stringify({ hook_event_name: 'PreToolUse', tool_name: 'Bash', tool_input: { command: 'sbatch a.sh' } }));
  assert.equal(JSON.parse(r.stdout).hookSpecificOutput.permissionDecision, 'deny');
  for (const bad of ['sbatch not json', JSON.stringify({ hook_event_name: 'PreToolUse', tool_name: 'Bash', tool_input: { command: 'ls' } })])
    assert.deepEqual([hook(bad).status, hook(bad).stdout], [0, '']);
});

test('threads from the ledger: by workspace, newest record names it; jobs recorded outside cmux and followers', () => {
  const threads = threadsOf([
    S('1', 'Lyra', 100, { ws: 'A', cwd: '/p/old', surfaceId: 'S1' }),
    S('2', 'Lyra', 200, { ws: 'A', cwd: '/p/new', surfaceId: 'S2' }),
    S('3', 'Jed', 150, { ws: null }),
  ], { Lyra: { '7': '2', '8': '7' } });
  assert.deepEqual(threads.map((t) => [t.workspaceId, t.title, t.surfaceId]), [['A', 'new', 'S2'], [OTHER_THREAD, 'Other jobs', null]]);
  assert.deepEqual(threads[0]!.subs.map((s) => [s.jobId, s.how ?? 'recorded']), [['1', 'recorded'], ['2', 'recorded'], ['7', 'dependency'], ['8', 'dependency']], 'a chain is followed to the end');
});

test('install --hook adds the hook once, keeps other hooks, and --remove takes only it out', () => {
  const cmd = '/u/cmux-slurm-timeline/scripts/hook.sh';
  const other = { matcher: '*', hooks: [{ type: 'command', command: '/u/other/scripts/hook.sh' }] };
  const before = { model: 'x', hooks: { PreToolUse: [other], PostToolUse: [{ matcher: 'Bash', hooks: [{ type: 'command', command: '/u/cmux-jobs/scripts/eta-hook.sh' }] }] } };
  const added = withHook(before, cmd);
  assert.equal(added.model, 'x');
  assert.deepEqual(added.hooks!.PreToolUse, [other, { matcher: 'Bash', hooks: [{ type: 'command', command: cmd, timeout: 10 }] }]);
  assert.deepEqual(added.hooks!.PostToolUse, [{ matcher: 'Bash', hooks: [{ type: 'command', command: cmd, timeout: 10 }] }], 'the old eta-hook.sh goes');
  assert.deepEqual(withHook(added, cmd), added, 'adding again changes nothing');
  assert.deepEqual(withoutHook(added, cmd).hooks, { PreToolUse: [other] });
  assert.equal(hookCommand('/a b/scripts/hook.sh'), "'/a b/scripts/hook.sh'");
});

test('queue counts follow the job interval while you have jobs on the cluster', () => {
  const every = { pollSeconds: 180, queueSeconds: 600 };
  // Seven minutes after the last listing, as when the panel showed 4 running for 7.
  assert.equal(queueDue({ at: 0, mine: 8 }, 420, every, false), true);
  assert.equal(queueDue({ at: 0, mine: 0 }, 420, every, true), true);
  assert.equal(queueDue({ at: 0, mine: 0 }, 420, every, false), false);
  assert.equal(queueDue({ at: 0 }, 600, every, false), true);
  assert.equal(queueDue({ at: 0, mine: 8 }, 120, every, false), false);
});

test('a GPU-less job on a whole-node GPU partition holds its nodes\' GPUs; elsewhere none', () => {
  const out = [
    // CSCS: queued and cancelled-before-start jobs carry no gres in either TRES.
    '4216619|o-real|PENDING|1797550000|Unknown|Unknown|02:00:00|Resources||cpu=288,mem=450G,node=1|1|normal',
    '4216571|o-real|CANCELLED by 3715|1797550000|Unknown|1797550100|02:00:00|None||cpu=288,mem=450G,node=1|2|normal,debug',
    '4215761|o-vara|COMPLETED|1|2|3|02:00:00|None|billing=1,cpu=288,gres/gpu=4,node=1|cpu=288,node=1|1|normal',
    '77|cpu-on-shared|RUNNING|1|2|Unknown|02:00:00|None|cpu=8,node=1|cpu=8,node=1|1|standard',
    '78|copy|RUNNING|1|2|Unknown|02:00:00|None|cpu=1,node=1|cpu=1,node=1|1|xfer',
    QUERY_SPLIT,
    USAGE_SPLIT,
    SIZES_SPLIT,
    'normal*|288|gpu:4(S:0-3)|EXCLUSIVE', 'debug|288|gpu:4(S:0-3)|EXCLUSIVE', 'xfer|128|(null)|FORCE:10',
    'standard|72|gpu:2|NO',
  ].join('\n');
  const jobs = parseQuery(out, new Set(['4216619', '4216571', '4215761', '77', '78']));
  assert.equal(jobs.get('4216619')!.gpus, 4, 'queued: one whole node');
  assert.equal(jobs.get('4216571')!.gpus, 8, 'two nodes, first partition listed');
  assert.equal(jobs.get('4215761')!.gpus, 4, 'allocated TRES still wins');
  assert.equal(jobs.get('77')!.gpus, 0, 'shared partition: asked for none, has none');
  assert.equal(jobs.get('78')!.gpus, 0, 'no GPUs on the partition');
});
