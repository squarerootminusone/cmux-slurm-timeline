import assert from 'node:assert/strict';
import test from 'node:test';
import { assemble, FAMILIES, pack } from '../src/assemble.ts';
import type { PanelJob, PanelSection } from '../src/types.ts';
import { certCleared, idleFromIoreg, shouldWrite } from '../src/poll.ts';
import { etasIn, pastRun, saidEnd } from '../src/eta.ts';
import { attribute, parseRoster, scriptOf, type RosterJob } from '../src/roster.ts';
import { fetchBoard, parseBoard, resolveRef } from '../src/cockpit.ts';
import { classify, DEFAULT_CLUSTERS, loadConfig, type ClusterRule } from '../src/config.ts';
import { threadsFromSessions } from '../src/cmux.ts';
import { nodeHours, parseUsage, SIZES_SPLIT } from '../src/usage.ts';
import { HISTORY_HOURS } from '../src/zoom.ts';
import { appendHistory, readHistory, toCsv } from '../src/history.ts';
import { lanesFor, laneUse, optionOf, parseInfo, parseTest, testQuery } from '../src/queues.ts';
import { followersIn, gpusIn, limitSeconds, liveness, parseQuery, QUERY_SPLIT, stateOf } from '../src/slurm.ts';
import { fullOutput, jobIdsIn, jobNameOf, submitterOf, runsSbatch, sbatchTarget, scanTranscript, shellWords, sshPrefix, stripHeredocs, wrapperOf } from '../src/transcripts.ts';
import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { clusterOfSub } from '../src/assemble.ts';

const RULES: ClusterRule[] = [{ name: 'CSCS', match: ['cscs', 'clariden'], exec: ['true'] }, ...DEFAULT_CLUSTERS.filter((c) => c.name !== 'CSCS')];

test('shell words keep quoted remote commands whole and split on operators', () => {
  assert.deepEqual(shellWords(`ssh -i k a@b 'cd x && sbatch y'; echo "hi there"`), ['ssh', '-i', 'k', 'a@b', 'cd x && sbatch y', ';', 'echo', 'hi there']);
});

test('ssh prefix stops at the host and refuses unresolved variables', () => {
  assert.deepEqual(
    sshPrefix(`ssh -i ~/.ssh/k -o HostKeyAlias=jed.hpc.epfl.ch alice@10.0.40.5 'sbatch --parsable run.sbatch'`),
    ['ssh', '-i', '~/.ssh/k', '-o', 'HostKeyAlias=jed.hpc.epfl.ch', 'alice@10.0.40.5']
  );
  assert.equal(sshPrefix(`ssh $K host 'sbatch a.sh'`), null);
  assert.deepEqual(sshPrefix(`cd /x && ssh kuma 'sbatch a.sh'`), ['ssh', 'kuma']);
  assert.equal(sshPrefix(`echo ssh kuma`), null);
});

test('a wrapper script named through a variable resolves', () => {
  const body = (p: string) => (p === '/tmp/s/cscs.sh' ? 'exec ssh $K clariden "$@"' : null);
  assert.equal(wrapperOf(`S=/tmp/s\n$S/cscs.sh 'sbatch --parsable a.slurm'`, body), '/tmp/s/cscs.sh');
  assert.equal(wrapperOf(`/tmp/s/cscs.sh 'sbatch a'`, body), '/tmp/s/cscs.sh');
  assert.equal(wrapperOf(`/tmp/s/other.sh 'sbatch a'`, body), null);
  assert.equal(wrapperOf(`bash /tmp/s/cscs.sh 'sbatch a'`, body), '/tmp/s/cscs.sh');
});

test('job ids: plain sbatch output, and --parsable bare ids only when asked for', () => {
  assert.deepEqual(jobIdsIn('sbatch a.sh', 'Submitted batch job 3722338\n'), ['3722338']);
  assert.deepEqual(jobIdsIn(`x.sh 'sbatch --parsable a.slurm && squeue'`, '3725392;clariden\nJOBID PART\n3725392 normal\n'), ['3725392']);
  assert.deepEqual(jobIdsIn('sbatch a.sh', '3725392\n'), []);
  assert.deepEqual(jobIdsIn('for s in 0 1; do sbatch --parsable a.sh; done', '184585\n184586\n'), ['184585', '184586']);
  // The U-F smoke test: ids echoed under labels the command wrote; the squeue listing is not taken.
  const cmd = `ssh x 'run=$(date +%F) && cd y && s=$(SMOKE=1 sbatch --parsable a.sbatch) && f=$(sbatch --parsable --dependency=afterok:$s a.sbatch) && echo "smoke=$s full=$f" && squeue --me'`;
  assert.deepEqual(jobIdsIn(cmd, 'smoke=3769562 full=3769563\n   JOBID USER\n 3769529 alice proj1 fem-mix-bench\nsize=4014208\nrun=2026-10-27\n'), ['3769562', '3769563']);
});

test('job name: --job-name / -J, else the script name', () => {
  assert.equal(jobNameOf(`sbatch --parsable -J fno-cache slurm/x.sbatch`), 'fno-cache');
  assert.equal(jobNameOf(`cscs.sh 'cd /x && sbatch --parsable code/slurm/precision_bench.slurm && sleep 5'`), 'precision_bench');
});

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

test('threads come from cmux session records: one per workspace, newest session focused', () => {
  const t = threadsFromSessions([
    { workspace_id: 'ws-a', surface_id: 's-old', transcript_path: '/t/1.jsonl', cwd: '/x/old', updated_at_unix: 10 },
    { workspace_id: 'WS-A', surface_id: 's-new', transcript_path: '/t/2.jsonl', cwd: '/x/idea', updated_at_unix: 20 },
    { workspace_id: 'ws-b', transcript_path: null },
  ]);
  assert.equal(t.length, 1);
  assert.deepEqual(t[0], { workspaceId: 'WS-A', title: 'idea', surfaceId: 'S-NEW', transcripts: ['/t/1.jsonl', '/t/2.jsonl'], surfaces: { '/t/1.jsonl': 'S-OLD', '/t/2.jsonl': 'S-NEW' } });
});

test('threads include Codex sessions, not agents whose transcripts cannot be read', () => {
  const t = threadsFromSessions([
    { agent: 'claude', workspace_id: 'ws-a', transcript_path: '/t/c.jsonl', updated_at_unix: 10 },
    { agent: 'codex', workspace_id: 'ws-a', transcript_path: '/t/x.jsonl', updated_at_unix: 20 },
    { agent: 'opencode', workspace_id: 'ws-b', transcript_path: '/t/o.jsonl', updated_at_unix: 30 },
  ]);
  assert.deepEqual(t.map((x) => [x.workspaceId, x.transcripts]), [['WS-A', ['/t/c.jsonl', '/t/x.jsonl']]]);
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

test('cockpit references resolve by title, short title substring, and skip ambiguity', () => {
  assert.equal(resolveRef(board, 'Idea', 'ρ-VAE lane 2')?.id, 'lane2');
  assert.equal(resolveRef(board, null, 'lane 3')?.id, 'lane3');
  assert.equal(resolveRef(board, null, 'ρ-VAE lane'), null);
});

test('one thread, many jobs on two clusters; a shared allocation keeps one colour across threads', () => {
  const panel = assemble({
    now: NOW, span: 8, before: 12, after: 24, recent: 6, track: 240, rules: RULES, board, colors: {}, notices: [],
    threads: [
      {
        workspaceId: 'W1', title: 'Thread one', surfaceId: null,
        refs: [0, 1, 2, 3].map((l) => ({ target: 'Idea', experiment: `ρ-VAE lane ${l}`, at: NOW - 100 }))
          .concat([{ target: 'Idea', experiment: 'ρ-VAE seed 1', at: NOW - 50 }, { target: 'Idea', experiment: 'finished one', at: NOW - 40 }]),
        subs: [
          { jobId: '3722338', at: NOW - 4 * 3600, cmd: `/tmp/cscs.sh 'sbatch --parsable lanes.slurm'`, name: 'lanes', ssh: null, wrapper: null, target: '' },
          { jobId: '184585', at: NOW - 3600, cmd: `ssh alice@10.0.40.5 -o HostKeyAlias=jed.hpc.epfl.ch 'sbatch --parsable ce.sbatch'`, name: 'ce', ssh: null, wrapper: null, target: '' },
        ],
      },
      {
        workspaceId: 'W2', title: 'Thread two', surfaceId: null,
        refs: [],
        subs: [{ jobId: '3722338', at: NOW - 4 * 3600, cmd: `/tmp/cscs.sh 'squeue; sbatch --parsable lanes.slurm'`, name: 'lanes', ssh: null, wrapper: null, target: '' }],
      },
    ],
    polls: {
      CSCS: { at: NOW - 60, okAt: NOW - 60, error: null, jobs: { '3722338': { id: '3722338', name: 'lanes', state: 'running', raw: 'RUNNING', submit: NOW - 4 * 3600, start: NOW - 3 * 3600, end: null, limit: 86400, reason: '', tasks: 1, tasksDone: 0, gpus: 4 } } },
      Jed: { at: NOW - 60, okAt: NOW - 600, error: 'Connection timed out', jobs: { '184585': { id: '184585', name: 'ce', state: 'running', raw: 'RUNNING', submit: NOW - 3600, start: NOW - 3000, end: null, limit: 7200, reason: '', tasks: 120, tasksDone: 37, gpus: 0 } } },
    },
  });
  const [w1, w2] = panel.threads;
  assert.equal(w1!.jobs.length, 6, '4 lanes + 1 queued cockpit run + the Jed array; the lanes cover their allocation');
  assert.deepEqual(w1!.jobs.map((j) => j.cluster).sort(), ['CSCS', 'CSCS', 'CSCS', 'CSCS', 'CSCS', 'Jed']);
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
  const next = w1!.jobs.find((j) => j.key === 'cockpit:next')!;
  assert.equal(next.state, 'queued');
  assert.equal(next.start, null, 'no start estimate: the panel draws it from now');
  assert.equal(lane.url, 'https://cockpit.example/research/idea?exp=lane0');
  assert.equal(jed.url, 'https://cockpit.example/research/idea', 'no run names this job: open the idea the thread works on');
  // Colour is the block of lanes. The other thread holds the same allocation, so its block is
  // the same group and colour.
  assert.equal(w2!.jobs.length, 1);
  const w1Block = laneOf(w1!.sections[0]!, 0)[0]!.group;
  assert.equal(w1Block, 'CSCS|W1|0+4');
  assert.equal(w2!.sections[0]!.bars[0]!.group, w1Block);
  assert.equal(laneOf(w1!.sections[0]!, 4)[0]!.group, 'CSCS|W1|4+1', 'the queued run beside them is its own block');
  const cscs = panel.groups.find((g) => g.key === w1Block)!;
  assert.equal(cscs.threads, 2);
  assert.equal(cscs.label, '4 lanes');
  const jedGroup = panel.groups.find((g) => g.cluster === 'Jed')!;
  assert.notEqual(cscs.family, jedGroup.family, 'each cluster has its own colour family');
  assert.ok(FAMILIES.some((f) => f.includes(cscs.color) && f[0] === cscs.family));
  assert.deepEqual([panel.span, panel.before, panel.after], [8, 12, 24], 'the window is the panel\'s to fit');
  // Lanes: the node's 4 GPUs are 4 lanes, each run on the lane its notes name; the queued run
  // overlaps them in time, so it gets a fifth. The allocation alone, in W2, is 4 lanes named once.
  const cscsSec = w1!.sections.find((x) => x.cluster === 'CSCS')!;
  const cscsLanes = Array.from({ length: cscsSec.lanes }, (_, i) => laneOf(cscsSec, i));
  assert.deepEqual(cscsLanes.map((l) => l.map((b) => b.key)), [['cockpit:lane0'], ['cockpit:lane1'], ['cockpit:lane2'], ['cockpit:lane3'], ['cockpit:next']]);
  assert.deepEqual(w2!.sections[0]!.bars.map((b) => [b.label, b.lane, b.rows]), [['lanes', 0, 4]], 'the allocation alone is one bar 4 lanes tall');
});

test('colours stay put across passes', () => {
  const base = { now: NOW, span: 8, before: 12, after: 24, recent: 6, track: 240, rules: RULES, board: null, notices: [], polls: {} };
  const sub = (id: string, cmd: string) => ({ jobId: id, at: NOW - 60, cmd, name: id, ssh: null, wrapper: null, target: '' });
  const first = assemble({ ...base, colors: {}, threads: [{ workspaceId: 'W', title: 't', surfaceId: null, refs: [], subs: [sub('1', 'cscs.sh sbatch'), sub('2', 'ssh kuma sbatch')] }] });
  const second = assemble({ ...base, colors: { 'cluster:Kuma': 2, 'Kuma|W|0+1': 1 }, threads: [{ workspaceId: 'W', title: 't', surfaceId: null, refs: [], subs: [sub('2', 'ssh kuma sbatch'), sub('3', 'ssh kuma sbatch')] }] });
  assert.equal(second.groups.find((g) => g.key === 'Kuma|W|0+1')!.color, FAMILIES[2]![1]);
  assert.equal(second.groups.find((g) => g.key === 'Kuma|W|1+1')!.color, FAMILIES[2]![0], 'a new block takes the first free shade');
  assert.equal(first.colors['cluster:CSCS'], 0);
  assert.equal(first.colors['cluster:Kuma'], 1);
});

test('heredoc bodies do not break word splitting, and the cluster is where sbatch ran', () => {
  const cmd = [
    "cat > scripts/jed_x.sbatch <<'EOF'",
    '#!/bin/bash',
    '#SBATCH --account=lab',
    `echo "it's lyra's turn" # an apostrophe that used to break quoting`,
    'EOF',
    "scp scripts/jed_x.sbatch jed:; ssh -i ~/.ssh/k -o HostKeyAlias=lyra.hpc.epfl.ch alice@10.0.56.10 'cd sg && sbatch --parsable jed_x.sbatch'",
  ].join('\n');
  assert.ok(!stripHeredocs(cmd).includes('apostrophe'));
  const t = sbatchTarget(cmd);
  assert.deepEqual(t.ssh, ['ssh', '-i', '~/.ssh/k', '-o', 'HostKeyAlias=lyra.hpc.epfl.ch', 'alice@10.0.56.10']);
  const sub = { jobId: '1', at: 0, cmd: stripHeredocs(cmd), name: 'x', ssh: t.ssh, wrapper: null, target: t.target };
  assert.equal(clusterOfSub(sub, RULES), 'Lyra', 'the script is named jed_ but it was submitted on Lyra');
  const w = sbatchTarget(`S=/tmp/s\n$S/cscs.sh 'cd /x && sbatch --parsable a.slurm'`);
  assert.equal(w.target, '/tmp/s/cscs.sh');
  assert.equal(clusterOfSub({ ...sub, ssh: null, target: w.target, cmd: '' }, RULES), 'CSCS');
});

test('the panel data does not depend on the clock between polls', () => {
  // Same inputs a minute apart give the same file, so cmux is not made to reload (which resets zoom).
  const inp = (now: number) => ({
    now, span: 8, before: 12, after: 24, recent: 6, track: 240, rules: RULES, board: null, colors: {}, notices: [],
    threads: [{ workspaceId: 'W', title: 't', surfaceId: null, refs: [], subs: [{ jobId: '7', at: NOW - 7200, cmd: 'cscs.sh sbatch', name: 'x', ssh: null, wrapper: null, target: '' }] }],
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
  const sub = (id: string) => ({ jobId: id, at: NOW - 6 * 3600, cmd: 'cscs.sh sbatch', name: id, ssh: null, wrapper: null, target: '' });
  const panel = assemble({
    now: NOW, span: 8, before: 12, after: 24, recent: 6, track: 240, rules: RULES, board: null, colors: {}, notices: [],
    threads: [{ workspaceId: 'W', title: 't', surfaceId: null, refs: [], subs: [sub('1'), sub('2'), sub('3')] }],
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
  const sub = (id: string, agoH: number) => ({ jobId: id, at: NOW - agoH * 3600, cmd: 'cscs.sh sbatch', name: id, ssh: null, wrapper: null, target: '' });
  const panel = assemble({
    now: NOW, span: 8, before: 12, after: 24, recent: 6, track: 240, rules: RULES, board: null, colors: {}, notices: [],
    threads: [{ workspaceId: 'W', title: 't', surfaceId: null, refs: [], subs: [sub('1', 22), sub('2', 102), sub('3', 132)] }],
    polls: { CSCS: { at: NOW, okAt: NOW, error: null, jobs: { '1': done('1', 20), '2': done('2', HISTORY_HOURS - 10), '3': done('3', HISTORY_HOURS + 10) } } },
  });
  assert.deepEqual(panel.threads[0]!.jobs.map((j) => j.key), ['slurm:CSCS:1', 'slurm:CSCS:2'], 'past `recent`, still there to zoom out to');
  assert.equal(panel.recent, 6, 'the panel fits to `recent` hours');
});

test('replayed tool calls (api-request-blob rows) do not re-date a submission', () => {
  const use = { type: 'tool_use', id: 't1', name: 'Bash', input: { command: "ssh clariden 'sbatch x.sbatch'" } };
  const result = { type: 'tool_result', tool_use_id: 't1', content: 'Submitted batch job 3713994' };
  const rows = [
    { type: 'assistant', timestamp: '2026-10-21T15:03:00Z', message: { content: [use] } },
    { type: 'user', timestamp: '2026-10-21T15:03:29Z', message: { content: [result] } },
    { type: 'api-request-blob', message: { content: [use] } },
    { type: 'api-request-blob', message: { content: [result] } },
  ];
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'cmuxj-')), 't.jsonl');
  fs.writeFileSync(file, rows.map((r) => JSON.stringify(r)).join('\n') + '\n');
  const st = scanTranscript(file, undefined);
  assert.deepEqual(st.subs.map((x) => [x.jobId, x.at]), [['3713994', Date.parse('2026-10-21T15:03:29Z') / 1000]]);
});

test('Codex: submissions and cockpit calls come from finished-item events', () => {
  const item = (timestamp: string, item: object) => ({ timestamp, type: 'event_msg', payload: { type: 'item_completed', item } });
  const run = (cmd: string, aggregated_output: string, exit_code = 0) =>
    ({ type: 'CommandExecution', command: ['/bin/zsh', '-lc', cmd], status: exit_code ? 'failed' : 'completed', aggregated_output, exit_code });
  const rows = [
    // A real shape: the code that asked for it, and the output with ssh's warning first.
    { timestamp: '2026-11-01T17:13:17Z', type: 'response_item', payload: { type: 'custom_tool_call', name: 'exec',
      input: `text(await tools.exec_command({cmd:"ssh jed 'sbatch --parsable old.sbatch'"}));` } },
    item('2026-11-01T17:13:22Z', run(`bash /x/cscs.sh 'cd d && sbatch --parsable repo/job.slurm'`, '** WARNING: not post-quantum\r\n3827449\n')),
    item('2026-11-01T17:14:00Z', run(`ssh jed "sbatch x.sbatch"`, 'Submitted batch job 111222\n')),
    item('2026-11-01T17:15:00Z', run(`ssh jed "sbatch --parsable y.sbatch"`, '333444\n', 1)),
    item('2026-11-01T17:16:00Z', run(`bash /x/cscs.sh 'sbatch --test-only job.slurm'`, 'sbatch: Job 3827448 to start at 18:13:01\n')),
    item('2026-11-01T17:17:00Z', run(`grep -n sbatch job.slurm`, '555666\n')),
    item('2026-11-01T17:18:00Z', { type: 'McpToolCall', server: 'cockpit', tool: 'cockpit_update_experiment', arguments: { target: 'lb', experiment: 'speed' } }),
    item('2026-11-01T17:19:00Z', { type: 'McpToolCall', server: 'cockpit', tool: 'cockpit_add_experiment', arguments: { target: 'lb', title: 'new arm' } }),
    item('2026-11-01T17:20:00Z', { type: 'McpToolCall', server: 'other', tool: 'x_add_experiment', arguments: { title: 'nope' } }),
  ];
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'cmuxj-')), 't.jsonl');
  fs.writeFileSync(file, rows.map((r) => JSON.stringify(r)).join('\n') + '\n');
  const st = scanTranscript(file, undefined);
  assert.deepEqual(st.subs.map((s) => [s.jobId, clusterOfSub(s, RULES)]), [['3827449', 'CSCS'], ['111222', 'Jed']]);
  assert.equal(st.subs[0]!.at, Date.parse('2026-11-01T17:13:22Z') / 1000);
  assert.deepEqual(st.refs.map((r) => [r.target, r.experiment]), [['lb', 'speed'], ['lb', 'new arm']]);
});

test('a background sbatch: ids are read from its output file as it grows', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'cmuxj-'));
  const out = path.join(dir, 'b1.output');
  fs.writeFileSync(out, 'waiting for READY\n');
  const use = { type: 'tool_use', id: 'u1', name: 'Bash', input: { run_in_background: true,
    command: `until ssh jed 'test -f READY'; do sleep 60; done; ssh jed 'sbatch next.sbatch'` } };
  const result = { type: 'tool_result', tool_use_id: 'u1', content: `Command running in background with ID: b1. Output is being written to: ${out}. You will be notified when it completes.` };
  const file = path.join(dir, 't.jsonl');
  fs.writeFileSync(file, [
    { type: 'assistant', timestamp: '2026-11-15T08:49:30Z', message: { content: [use] } },
    { type: 'user', timestamp: '2026-11-15T08:49:31Z', message: { content: [result] } },
  ].map((r) => JSON.stringify(r)).join('\n') + '\n');
  let st = scanTranscript(file, undefined);
  assert.deepEqual(st.subs, []);
  fs.appendFileSync(out, 'Submitted batch job 41343824\n');
  st = scanTranscript(file, st);
  assert.deepEqual(st.subs.map((x) => [x.jobId, clusterOfSub(x, RULES)]), [['41343824', 'Jed']]);
  fs.rmSync(out);
  st = scanTranscript(file, st);
  assert.deepEqual([st.subs.length, st.background.length], [1, 0], 'a purged task file keeps what it gave');
  const moved = { ...result, content: `Command was moved to the background (ID: b2) so that a message that arrived while it was running can reach you; it was not interrupted. Output is being written to: ${out}. You will be notified.` };
  fs.writeFileSync(out, 'Submitted batch job 219467\n');
  fs.writeFileSync(file, [
    { type: 'assistant', timestamp: '2026-11-15T03:25:52Z', message: { content: [use] } },
    { type: 'user', timestamp: '2026-11-15T03:27:00Z', message: { content: [moved] } },
  ].map((r) => JSON.stringify(r)).join('\n') + '\n');
  assert.deepEqual(scanTranscript(file, undefined).subs.map((x) => x.jobId), ['219467']);
});

test('an ssh command kept in a shell array', () => {
  const cmd = `SSH=(ssh -o BatchMode=yes -i ~/.ssh/k alice@10.0.40.5); perl -e 'alarm shift; exec @ARGV' 90 $SSH 'cd x; sbatch a.sbatch'`;
  assert.equal(runsSbatch(cmd), true);
  assert.deepEqual(sbatchTarget(cmd).ssh, ['ssh', '-o', 'BatchMode=yes', '-i', '~/.ssh/k', 'alice@10.0.40.5']);
  assert.deepEqual(sbatchTarget(`H=(ssh lyra); "\${H[@]}" 'sbatch a'`).ssh, ['ssh', 'lyra']);
});

test('the cluster is where sbatch runs, not where a sed or grep mentions it', () => {
  const cmd = `sed -i '' 's|arr=$(sbatch --parsable --array=0-7 x.sbatch)|arr=$(sbatch --parsable --array=0-7 --time=0:40:00 x.sbatch)|' jobs/submit.sh && ` +
    `git archive HEAD | ssh -o BatchMode=yes -o HostKeyAlias=jed.hpc.epfl.ch -i ~/.ssh/k alice@10.0.40.5 "cd code && tar -x && sbatch --parsable --export=ALL,SMOKE=1 jobs/x.sbatch; ls" 2>&1 | grep -v SCITAS`;
  const t = sbatchTarget(cmd);
  assert.deepEqual(t.ssh, ['ssh', '-o', 'BatchMode=yes', '-o', 'HostKeyAlias=jed.hpc.epfl.ch', '-i', '~/.ssh/k', 'alice@10.0.40.5']);
  assert.equal(clusterOfSub({ jobId: '1', at: 0, cmd, name: 'x', ssh: t.ssh, wrapper: null, target: t.target }, RULES), 'Jed');
  assert.equal(runsSbatch(cmd), true);
  assert.equal(runsSbatch(`sed -i 's|$(sbatch --parsable a.sbatch)|$(sbatch b.sbatch)|' run.sh && grep -n sbatch run.sh`), false, 'only edits a script');
  assert.equal(runsSbatch(`S=/tmp/s; tar cf - a.sbatch | $S/cscs.sh 'cd x && jid=$(sbatch --parsable a.sbatch); echo "j=$jid"'`), true);
  // A hard timeout in front of ssh (perl is also a text tool, as in `perl -pi -e 's/sbatch/…/'`).
  const timed = `perl -e 'alarm shift; exec @ARGV' 90 ssh -i ~/.ssh/k -o BatchMode=yes alice@lyra.hpc.epfl.ch 'cd x && sbatch a.sbatch && sbatch b.sbatch' < /dev/null`;
  assert.equal(runsSbatch(timed), true);
  assert.deepEqual(sbatchTarget(timed).ssh, ['ssh', '-i', '~/.ssh/k', '-o', 'BatchMode=yes', 'alice@lyra.hpc.epfl.ch']);
  assert.equal(runsSbatch(`timeout 60 ssh jed 'sbatch a.sbatch'`), true);
  assert.equal(runsSbatch(`perl -pi -e 's|ssh jed sbatch|ssh lyra sbatch|' run.sh`), false);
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

test('ETA lines: what an agent may write, and what is not one', () => {
  const at = new Date(2026, 11, 16, 15, 0).getTime() / 1000; // a Wednesday
  const on = (d: number, h: number, m: number) => new Date(2026, 11, d, h, m).getTime() / 1000;
  const one = (line: string) => etasIn(line, at)['4208449'];
  assert.deepEqual(one('ETA 4208449: ~25 min run, done ~16:40 (last run)'), { at, run: 1500, done: on(16, 16, 40) });
  assert.deepEqual(one('Submitted.\n\n- `ETA 4208449: ~1 h 20 min run, done ~16:40 (provisional)`\nMore.'), { at, run: 4800, done: on(16, 16, 40) });
  assert.deepEqual(one('**ETA 4208449:** 20–30 min run'), { at, run: 1800 }, 'of a range, the later end');
  assert.deepEqual(one('ETA job 4208449: 1.5h run'), { at, run: 5400 });
  assert.deepEqual(one('ETA 4208449: done ~02:10'), { at, done: on(17, 2, 10) }, 'past midnight');
  assert.deepEqual(one('ETA 4208449: done 14:55'), { at, done: on(16, 14, 55) }, 'just before it was said');
  assert.deepEqual(one('ETA 4208449: ~2 days run, done ~Fri 15:00'), { at, run: 172800, done: on(18, 15, 0) });
  assert.deepEqual(one('ETA 4208449: done ~24 Dec 09:00'), { at, done: on(24, 9, 0) });
  assert.deepEqual(one('ETA 4208449: done ~2 Jan 09:00')!.done, new Date(2027, 0, 2, 9, 0).getTime() / 1000);
  assert.deepEqual(Object.keys(etasIn('ETA 4208449, 4208450 and 4208451: 10 min run', at)), ['4208449', '4208450', '4208451']);
  for (const no of ['ETA <job id>: ~25 min run', 'ETA 4208449: unknown', 'The ETA 4208449: 5 min run', 'ETA is 25 min for 4208449', 'ETA 4208449: waits on a 12:00 slot'])
    assert.equal(one(no), undefined, no);
  assert.equal(saidEnd({ at: 100, run: 600, done: 900 }, 200), 800, 'said before it started: only the run time holds');
  assert.equal(saidEnd({ at: 300, run: 600, done: 900 }, 200), 900);
});

test('ETA lines: joined units, a basis naming other times, and many ids with no colon', () => {
  const at = new Date(2026, 11, 16, 15, 0).getTime() / 1000;
  assert.equal(etasIn('ETA 4208449: ~1h20m run', at)['4208449']!.run, 4800);
  assert.equal(etasIn('ETA 4208449: 1d2h run', at)['4208449']!.run, 93600);
  assert.deepEqual(etasIn('ETA 4208449: done ~16:40 (prev run 3 h total)', at)['4208449'], { at, done: new Date(2026, 11, 16, 16, 40).getTime() / 1000 });
  const ids = Array.from({ length: 60 }, (_, i) => 4208449 + i);
  const t0 = performance.now();
  assert.deepEqual(etasIn(`ETA ${ids.join(', ')} — all ~25 min run`, at), {});
  assert.deepEqual(etasIn(`ETA ${ids.join('')}9 ~25 min run`, at), {});
  assert.ok(performance.now() - t0 < 100, 'no backtracking blow-up');
  assert.equal(Object.keys(etasIn(`ETA ${ids.join(', ')}: ~25 min run`, at)).length, 60);
});

test('ETAs are read from what the agent wrote, in Claude and Codex transcripts', () => {
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'cmuxj-')), 't.jsonl');
  const text = (t: string) => [{ type: 'text', text: t }];
  const rows = [
    { type: 'assistant', timestamp: '2026-12-16T12:00:00Z', message: { content: text('ETA 1111: 10 min run') } },
    { type: 'assistant', timestamp: '2026-12-16T12:05:00Z', message: { content: text('Slower.\nETA 1111: 20 min run') } },
    { type: 'user', timestamp: '2026-12-16T12:06:00Z', message: { content: text('ETA 2222: 10 min run') } },
    { type: 'response_item', timestamp: '2026-12-16T12:07:00Z', payload: { type: 'message', role: 'assistant', content: [{ type: 'output_text', text: 'ETA 3333: 30 min run' }] } },
    { type: 'response_item', timestamp: '2026-12-16T12:08:00Z', payload: { type: 'message', role: 'user', content: [{ type: 'input_text', text: 'ETA 4444: 30 min run' }] } },
  ];
  fs.writeFileSync(file, rows.map((r) => JSON.stringify(r)).join('\n') + '\n');
  const { etas } = scanTranscript(file, undefined);
  assert.deepEqual(Object.entries(etas!).map(([id, e]) => [id, e.run]), [['1111', 1200], ['3333', 1800]]);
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
  const subs = Object.keys(jobs).map((jobId) => ({ jobId, at: NOW - 9000, cmd: 'ssh kuma sbatch', name: 'x', ssh: null, wrapper: null, target: 'ssh kuma' }));
  const panel = assemble({
    now: NOW, span: 8, before: 12, after: 24, recent: 6, track: 240, rules: RULES, board: null, colors: {}, notices: [],
    threads: [
      { workspaceId: 'W', title: 't', surfaceId: null, refs: [], subs, etas: { 5004: { at: NOW - 900, run: 4000 }, 5006: { at: NOW - 60, run: 900 }, 5009: { at: NOW - 60, done: NOW + 99999 } } },
      { workspaceId: 'W2', title: 'checks on it', surfaceId: null, refs: [], subs: [], etas: { 5004: { at: NOW - 60, done: NOW + 1000 } } },
    ],
    polls: { Kuma: { at: NOW, okAt: NOW, error: null, jobs } },
  });
  const of = (id: string) => {
    const j = panel.threads[0]!.jobs.find((x) => x.jobId === id)!;
    return [j.basis, j.state === 'queued' ? j.duration : j.end - NOW, j.saidAt === null ? null : j.saidAt - NOW];
  };
  assert.equal(pastRun(jobs['5003']!, Object.values(jobs)), 1300);
  assert.deepEqual(of('5003'), ['past', 700, null]);
  assert.deepEqual(of('5004'), ['estimate', 1000, -60], 'the latest word, from another thread');
  assert.deepEqual(of('5005'), ['past', 1300, null]);
  assert.deepEqual(of('5006'), ['estimate', 900, -60]);
  assert.deepEqual(of('5007'), ['limit', 6600, null], 'no past runs');
  assert.deepEqual(of('5008'), ['limit', 4200, null], 'it outlasted the past runs');
  assert.deepEqual(of('5009'), ['limit', 6600, null], 'never past the limit');
  assert.deepEqual(of('5010'), ['limit', 6600, null], 'jobs nobody named are not alike');
});

test('an ETA names no cluster: the thread\'s own job of that id, else the only one', () => {
  const job = (id: string) => ({ id, name: 'x', state: 'running' as const, raw: 'RUNNING', submit: NOW - 600, start: NOW - 600, end: null, limit: 7200, reason: '', tasks: 1, tasksDone: 0, gpus: 1 });
  const sub = (cmd: string) => ({ jobId: '4208449', at: NOW - 600, cmd, name: 'x', ssh: null, wrapper: null, target: cmd });
  const said = { 4208449: { at: NOW - 60, done: NOW + 1000 } };
  const run = (threads: Parameters<typeof assemble>[0]['threads']) => assemble({
    now: NOW, span: 8, before: 12, after: 24, recent: 6, track: 240, rules: RULES, board: null, colors: {}, notices: [], threads,
    polls: { Kuma: { at: NOW, okAt: NOW, error: null, jobs: { 4208449: job('4208449') } }, Lyra: { at: NOW, okAt: NOW, error: null, jobs: { 4208449: job('4208449') } } },
  }).threads.flatMap((t) => t.jobs.map((j) => `${j.cluster}:${j.saidAt !== null}`));
  const kuma = { workspaceId: 'A', title: 'a', surfaceId: null, refs: [], subs: [sub('ssh kuma')] };
  const lyra = { workspaceId: 'B', title: 'b', surfaceId: null, refs: [], subs: [sub('ssh lyra')] };
  assert.deepEqual(run([{ ...kuma, etas: said }, lyra]), ['Kuma:true', 'Lyra:false']);
  assert.deepEqual(run([kuma, lyra, { workspaceId: 'C', title: 'c', surfaceId: null, refs: [], subs: [], etas: said }]), ['Kuma:false', 'Lyra:false'], 'two jobs of that id: neither');
  assert.deepEqual(run([kuma, { workspaceId: 'C', title: 'c', surfaceId: null, refs: [], subs: [], etas: said }]), ['Kuma:true'], 'checked on from another thread');
});

test('a run\'s ETA stops where its allocation\'s time limit ends it', () => {
  const b = parseBoard({ ideas: [{ id: 'i', slug: 'i', title: 'I', experiments: [
    { id: 'r', title: 'the run', status: 'running', runningSince: (NOW - 3600) * 1000, timings: { estimateMin: 240 }, system: { provider: 'CSCS clariden', notes: 'job 3722338' } },
  ] }] }, 'https://c');
  const jobs = { '3722338': { id: '3722338', name: 'x', state: 'running' as const, raw: 'RUNNING', submit: NOW - 3 * 3600, start: NOW - 3 * 3600, end: null, limit: 4 * 3600, reason: '', tasks: 1, tasksDone: 0, gpus: 1 } };
  const panel = assemble({
    now: NOW, span: 8, before: 12, after: 24, recent: 6, track: 240, rules: RULES, board: b, colors: {}, notices: [],
    threads: [{ workspaceId: 'W', title: 't', surfaceId: null, refs: [{ target: 'I', experiment: 'the run', at: NOW - 100 }], etas: { 3722338: { at: NOW - 60, done: NOW + 7200 } },
      subs: [{ jobId: '3722338', at: NOW - 3 * 3600, cmd: 'cscs.sh sbatch', name: 'x', ssh: null, wrapper: null, target: 'cscs' }] }],
    polls: { CSCS: { at: NOW, okAt: NOW, error: null, jobs } },
  });
  const r = panel.threads[0]!.jobs.find((j) => j.key === 'cockpit:r')!;
  assert.deepEqual([r.end - NOW, r.basis], [3600, 'limit']);
});

test('a run the board says is running, with no job, past its end and silent for a day, is listed, not drawn', () => {
  const b = parseBoard({ ideas: [{ id: 'i', slug: 'i', title: 'I', experiments: [
    { id: 'old', title: 'Old one', status: 'running', runningSince: (NOW - 3 * 86400) * 1000, timings: { estimateMin: 90 }, system: { provider: 'CSCS clariden' }, progress: { pct: 0.9, updatedAt: (NOW - 2 * 86400) * 1000 } },
    { id: 'quiet', title: 'Quiet but young', status: 'running', runningSince: (NOW - 3 * 3600) * 1000, timings: { estimateMin: 90 }, system: { provider: 'CSCS clariden' } },
    { id: 'long', title: 'Long one', status: 'running', runningSince: (NOW - 3 * 86400) * 1000, timings: { estimateMin: 6000 }, system: { provider: 'CSCS clariden' } },
  ] }] }, 'https://c');
  const panel = assemble({
    now: NOW, span: 8, before: 12, after: 24, recent: 6, track: 240, rules: RULES, board: b, colors: {}, notices: [], polls: {},
    threads: [{ workspaceId: 'W', title: 't', surfaceId: null, subs: [], refs: ['Old one', 'Quiet but young', 'Long one'].map((e) => ({ target: 'I', experiment: e, at: NOW - 100 })) }],
  });
  assert.deepEqual(panel.threads[0]!.jobs.map((j) => j.name).sort(), ['Long one', 'Quiet but young']);
  const day = new Date((NOW - 2 * 86400) * 1000).toLocaleDateString('en-GB', { day: 'numeric', month: 'short' });
  assert.deepEqual(panel.notices, [{ cluster: 'cockpit', level: 'info', text: `"Old one" is marked running, no news since ${day}` }]);
});

test('a job and its one cockpit run share the ETA; progress measured since outranks it', () => {
  const b = (updatedAt: number) => parseBoard({ ideas: [{ id: 'i', slug: 'i', title: 'I', experiments: [
    { id: 'r', title: 'the run', status: 'running', runningSince: (NOW - 7200) * 1000, timings: { estimateMin: 240 }, system: { provider: 'CSCS clariden', notes: 'job 3722338' }, progress: { pct: 0.5, updatedAt: updatedAt * 1000 } },
  ] }] }, 'https://c');
  const jobs = { '3722338': { id: '3722338', name: 'x', state: 'running' as const, raw: 'RUNNING', submit: NOW - 7200, start: NOW - 7200, end: null, limit: 86400, reason: '', tasks: 1, tasksDone: 0, gpus: 1 } };
  const ends = (updatedAt: number) => assemble({
    now: NOW, span: 8, before: 12, after: 24, recent: 6, track: 240, rules: RULES, board: b(updatedAt), colors: {}, notices: [],
    threads: [{ workspaceId: 'W', title: 't', surfaceId: null, refs: [{ target: 'I', experiment: 'the run', at: NOW - 100 }], etas: { 3722338: { at: NOW - 1800, done: NOW + 500 } },
      subs: [{ jobId: '3722338', at: NOW - 7200, cmd: 'cscs.sh sbatch', name: 'x', ssh: null, wrapper: null, target: 'cscs' }] }],
    polls: { CSCS: { at: NOW, okAt: NOW, error: null, jobs } },
  }).threads[0]!.jobs.map((j) => [j.key.split(':')[0], j.saidAt !== null]);
  assert.ok(ends(NOW - 3600).length && ends(NOW - 3600).every(([, said]) => said));
  assert.ok(ends(NOW).every(([, said]) => !said));
});

test('the ETA hook speaks up after a submission only', () => {
  const hook = (e: object) => spawnSync('sh', [path.join(import.meta.dirname, '../scripts/eta-hook.sh')], { input: JSON.stringify(e), encoding: 'utf8' });
  const bash = (command: string, stdout: string, more = {}) => ({ hook_event_name: 'PostToolUse', tool_name: 'Bash', tool_input: { command }, tool_response: { stdout, stderr: '' }, ...more });
  const said = hook(bash(`ssh jed "cd x && sbatch a.sbatch"`, 'Submitted batch job 4208449\n'));
  const out = JSON.parse(said.stdout).hookSpecificOutput;
  assert.equal(out.hookEventName, 'PostToolUse');
  assert.match(out.additionalContext, /ETA 4208449: ~25 min run/);
  for (const e of [bash('ls', 'x'), bash('grep -rn sbatch .', 'Submitted batch job 4208449'), bash('sbatch a.sh', 'sbatch: error: no'), bash('sbatch a.sh', 'Submitted batch job 4208449', { agent_id: 'a1' })]) {
    const r = hook(e);
    assert.deepEqual([r.status, r.stdout], [0, '']);
  }
  const bad = spawnSync('sh', [path.join(import.meta.dirname, '../scripts/eta-hook.sh')], { input: 'sbatch not json', encoding: 'utf8' });
  assert.deepEqual([bad.status, bad.stdout], [0, '']);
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

test('a submission whose command failed afterwards still counts, by its "Submitted batch job" line only', () => {
  assert.deepEqual(jobIdsIn(`sbatch --parsable a.sbatch; tail x.out`, 'Submitted batch job 41343824\ntail: x.out: No such file', true), ['41343824']);
  assert.deepEqual(jobIdsIn(`sbatch --parsable a.sbatch; tail x.out`, '41343825\ntail: x.out: No such file', true), []);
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
  assert.equal(cfg.trustWrappers, false);
});

test('cockpit: a missing token is a notice, not a crash', async () => {
  const r = await fetchBoard({ url: 'https://cockpit.example', tokenFile: path.join(os.tmpdir(), 'no-such-token-file') });
  assert.ok('error' in r && /token/.test(r.error));
});

test('ssh options after the host, and combined flags, stay in the prefix with the host last', () => {
  assert.deepEqual(
    sshPrefix(`ssh alice@10.0.56.10 -i ~/.ssh/k -o HostKeyAlias=lyra.hpc.epfl.ch 'sbatch a.sbatch'`),
    ['ssh', '-i', '~/.ssh/k', '-o', 'HostKeyAlias=lyra.hpc.epfl.ch', 'alice@10.0.56.10']
  );
  assert.deepEqual(sshPrefix(`ssh -qi ~/.ssh/k host 'sbatch a.sbatch'`), ['ssh', '-qi', '~/.ssh/k', 'host']);
  assert.deepEqual(sshPrefix(`ssh host sbatch -p debug a.sbatch`), ['ssh', 'host']);
});

test('a wrapper is the script that ran sbatch, and names the cluster when nothing else does', () => {
  const bodies: Record<string, string> = { '/u/bin/push.sh': 'rsync -e ssh . x:', '/u/bin/remote.sh': 'ssh box "$@"' };
  const cmd = `/u/bin/push.sh && /u/bin/remote.sh 'cd x && sbatch a.slurm'`;
  const wrapper = wrapperOf(sbatchTarget(cmd).target, (p) => bodies[p] ?? null);
  assert.equal(wrapper, '/u/bin/remote.sh');
  const sub = { jobId: '1', at: 0, cmd: `scp d.tar jed: && ${cmd}`, name: 'a', ssh: null, wrapper, via: 'ssh box "$@"', target: sbatchTarget(cmd).target };
  assert.equal(clusterOfSub(sub, RULES), 'remote');
  assert.equal(clusterOfSub({ ...sub, wrapper: '/t/cs.sh', via: 'exec ssh -i k me@clariden.alps.cscs.ch "$@"' }, RULES), 'CSCS', "the wrapper's ssh line names the cluster");
  assert.equal(clusterOfSub({ ...sub, cmd: `/t/cs.sh 'sbatch a' # clariden`, wrapper: '/t/cs.sh', via: undefined }, RULES), 'CSCS', 'an old record reads the command first');
});

test('a job says what it is for and names the terminal of the agent that submitted it', () => {
  const rows = [
    { type: 'assistant', timestamp: '2026-10-21T15:03:00Z', message: { content: [{ type: 'tool_use', id: 't1', name: 'Bash', input: { command: "ssh clariden 'sbatch x.sbatch'", description: 'Submit the profile job' } }] } },
    { type: 'user', timestamp: '2026-10-21T15:03:29Z', message: { content: [{ type: 'tool_result', tool_use_id: 't1', content: 'Submitted batch job 3713994' }] } },
  ];
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'cmuxj-')), 't.jsonl');
  fs.writeFileSync(file, rows.map((r) => JSON.stringify(r)).join('\n') + '\n');
  const [sub] = scanTranscript(file, undefined).subs;
  assert.equal(sub!.description, 'Submit the profile job');

  const b = parseBoard({ ideas: [{ id: 'i', title: 'Idea', experiments: [
    { id: 'a', title: 'A long title', shortTitle: 'A', status: 'finished' },
    { id: 'b', title: 'B', status: 'finished', description: 'Repeats **[[exp:a]]**\non `two` nodes', system: { notes: 'job 4242' } },
  ] }] }, 'https://cockpit.example');
  assert.deepEqual(b.all.map((r) => r.description), ['A long title', 'Repeats A on two nodes']);

  const panel = assemble({
    now: sub!.at + 60, span: 8, before: 12, after: 24, recent: 6, track: 240, rules: RULES, board: b, colors: {}, notices: [], polls: {},
    threads: [{ workspaceId: 'W', title: 't', surfaceId: 'S2', refs: [], subs: [{ ...sub!, surfaceId: 'S1' }, { ...sub!, jobId: '4242' }] }],
  });
  assert.deepEqual(panel.threads[0]!.jobs.map((j) => [j.jobId, j.description, j.surfaceId]),
    [['3713994', 'Submit the profile job', 'S1'], ['4242', 'Repeats A on two nodes', null]], 'a cockpit run that names the job describes it');
});

test('ids echoed after a label, in the shape of the echo', () => {
  const cmd = `T=170 cscs.sh "cd \\$R2; grep -v '^$' logs/o-abscheck5-4209176.out; C=\\$(sbatch --parsable a.sbatch); `
    + `J=\\$(ARMS=x TASKO=' ' sbatch --parsable --dependency=afterok:\\$C b.sbatch); echo check \\$C job \\$J; squeue -u me"`;
  const out = 'job 4209176 nid006794 16:21:18 code=fc0b339\ncheck 4209337 job 4209339\nJOBID NAME\n4209075 nabla-s43v PENDING';
  assert.deepEqual(jobIdsIn(cmd, out), ['4209337', '4209339']);
  assert.deepEqual(jobIdsIn('A=$(sbatch --parsable x.sh); echo "$A"', '4100001\n'), ['4100001']);
  assert.deepEqual(jobIdsIn('A=$(sbatch --parsable x.sh); B=$(sbatch --parsable y.sh); echo $A $B', '4100001 4100002\n'), ['4100001', '4100002']);
  // Not an echo of an sbatch variable: nothing.
  assert.deepEqual(jobIdsIn('N=$(nproc); sbatch --parsable x.sh >/dev/null; echo cores $N', 'cores 288\n'), []);
});

test('a long result saved to a file is read from the file', () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cj-root-'));
  const file = path.join(root, 'projects', 'p', 's', 'tool-results', 'b1.txt');
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.writeFileSync(file, 'tar: Ignoring unknown extended header keyword\n'.repeat(1000) + '4209357\nJOBID NAME\n');
  const shown = `<persisted-output>\nOutput too large (51.7KB). Full output saved to: ${file}\n\nPreview (first 2KB):\ntar: Ignoring`;
  assert.deepEqual(jobIdsIn('sbatch --parsable --job-name=o-isaacref x.sbatch', fullOutput(shown, root)), ['4209357']);
  // Elsewhere than under the root, or gone: the preview as it is.
  assert.equal(fullOutput(shown, path.join(root, 'other')), shown);
  fs.rmSync(file);
  assert.equal(fullOutput(shown, root), shown);
});

test('ETA lines with id ranges and what they are in brackets before the colon', () => {
  const at = Date.parse('2026-12-16T15:43:00Z') / 1000;
  const said = etasIn('ETA 296147, 296150–296154 (uniform limit, limits plus feed-forward): ~120 min run, queued\n'
    + 'ETA 296015-296017 (remaining seeds): ~2 h run, done ~18:00 (measured)', at);
  assert.deepEqual(Object.keys(said).sort(), ['296015', '296016', '296017', '296147', '296150', '296151', '296152', '296153', '296154']);
  assert.equal(said['296152']!.run, 7200);
  assert.equal(said['296016']!.done, new Date(2026, 11, 16, 18, 0).getTime() / 1000);
  // A range of different lengths, or too long, is its two ends only.
  assert.deepEqual(Object.keys(etasIn('ETA 4100–410000: ~5 min run', at)).sort(), ['4100', '410000']);
  const slow = 'ETA ' + Array.from({ length: 60 }, (_, i) => `${300000 + i}–${300100 + i}`).join(', ') + ' and no colon';
  const t0 = performance.now();
  etasIn(slow, at);
  assert.ok(performance.now() - t0 < 100);
});

test('a script of the thread that submits, called directly, by a variable, or in $( )', () => {
  const files: Record<string, string> = {
    '/w/damping/lyra/train.sh': '#!/bin/bash\n# no sbatch here\n$(dirname $0)/sub.sh $N normal 02:15:00 "$C"\n',
    '/w/damping/lyra/sub.sh': 'K="ssh -i k me@lyra.hpc.epfl.ch"\nprintf %s "$4" | $K "sbatch --parsable --job-name=$1 job.sbatch" | grep -E "^[0-9]+$"\n',
    '/w/damping/lyra/ly.sh': 'ssh me@lyra.hpc.epfl.ch "$@"\n',
  };
  const read = (p: string) => files[p] ?? null;
  const direct = submitterOf('for s in 0 1 2; do\n damping/lyra/train.sh learned $s "a|b"\ndone', '/w', read)!;
  assert.equal(direct.script, '/w/damping/lyra/train.sh');
  assert.match(direct.body, /lyra\.hpc\.epfl\.ch/);
  assert.deepEqual(jobIdsIn('damping/lyra/train.sh learned 0\n' + direct.body, '296138\n296139\n', false, direct.names), ['296138', '296139']);
  const cmd = 'cd /w; T=damping/lyra/train2g.sh; for s in 0 1; do echo "fit $s $($T fit $s "$CAP|$GAIN")"; done';
  files['/w/damping/lyra/train2g.sh'] = files['/w/damping/lyra/train.sh']!;
  const byVar = submitterOf(cmd, undefined, read)!;
  assert.deepEqual(byVar.names, ['$T']);
  assert.deepEqual(jobIdsIn(`${cmd}\n${byVar.body}`, 'fit 0 296015\nfit 1 296019\n123456 other\n', false, byVar.names), ['296015', '296019']);
  // Read, checked or run without submitting: not a submission.
  assert.equal(submitterOf('cat damping/lyra/train.sh; bash -n damping/lyra/sub.sh', '/w', read), null);
  assert.equal(submitterOf('damping/lyra/ly.sh "squeue -u me"', '/w', read), null);
  assert.equal(submitterOf('damping/lyra/train.sh learned 0', undefined, read), null);
});

test('an echo with escaped quotes inside a quoted remote command', () => {
  const cmd = 'cscs.sh "cd x; echo \\"start\\"; J=\\$(sbatch --parsable a.sbatch | tail -1); echo \\"job \\$J\\"; squeue -j \\$J" 2>&1 | grep -v X';
  assert.deepEqual(jobIdsIn(cmd, 'start\njob 283912\nPENDING 0:00\n'), ['283912']);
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
  assert.equal(scriptOf(r.get('4209337')!.line), 'abscheck5.sbatch');
});

test('attribution: dependency, the command running at submit time, then the same script and folder', () => {
  const job = (id: string, submit: number, line: string, name = 'j', wd = '/s/run'): RosterJob => ({ id, name, submit, state: 'running', end: null, wd, line });
  const cmd = (start: number, end: number, text: string, description?: string) => ({ start, end, text, description });
  const rosters = {
    CSCS: {
      '1': job('1', 1000, 'sbatch --parsable a.sbatch'),
      '2': job('2', 1100, 'sbatch --parsable --dependency=afterok:1 b.sbatch'),
      '3': job('3', 2005, 'sbatch --parsable vs.sbatch grab', 'nabla-vs'),
      '4': job('4', 3000, 'sbatch --parsable c.sbatch'),
      '5': job('5', 3005, 'sbatch --parsable vs.sbatch grab2', 'nabla-vs'),
      '6': job('6', 5000, 'sbatch --parsable d.sbatch'),
      '7': job('7', 9e9, 'sbatch --parsable vs.sbatch late', 'nabla-vs'),
    },
    Lyra: { '9': job('9', 2006, 'sbatch toy.sbatch', 'toy-smoke') },
  };
  const threads = [
    { surfaceId: 'A', cmds: [cmd(2000, 2010, `cscs.sh "cd /s/run; sbatch --parsable vs.sbatch grab"`, 'Submit the grab run')] },
    { surfaceId: 'B', cmds: [cmd(2990, 3010, `cscs.sh "sbatch --parsable $1"`), cmd(4990, 5010, `cscs.sh "sbatch --parsable $1"`)] },
    { surfaceId: 'C', cmds: [cmd(2995, 3010, `cscs.sh "sbatch --parsable $S"`), cmd(4995, 5005, `cscs.sh "squeue; sbatch --parsable other.sbatch"`)] },
  ];
  const got = attribute(rosters, new Map([['CSCS#1', 1]]), threads, DEFAULT_CLUSTERS);
  const how = (k: string) => (got.get(k) ? `${got.get(k)!.thread} ${got.get(k)!.how}` : null);
  assert.equal(how('CSCS#2'), '1 dependency');
  assert.equal(how('CSCS#3'), '0 time');
  assert.equal(got.get('CSCS#3')!.description, 'Submit the grab run');
  assert.equal(how('CSCS#4'), null, 'two threads ran a bare sbatch then: no telling which');
  assert.equal(how('CSCS#5'), '0 script', 'same script and folder as job 3, a minute later');
  assert.equal(how('CSCS#6'), '1 time', 'the other thread sbatched another script by name');
  assert.equal(how('CSCS#7'), null, 'too long after the last of that script');
  assert.equal(how('Lyra#9'), null, 'a command that went to CSCS did not submit to Lyra');
});

test('commands that may reach a cluster are kept with when they ran; background ones are not', () => {
  const rows = [
    { type: 'assistant', timestamp: '2026-12-16T15:00:00Z', message: { content: [{ type: 'tool_use', id: 'a', name: 'Bash', input: { command: 'cscs.sh "squeue"', description: 'Check the queue' } }] } },
    { type: 'user', timestamp: '2026-12-16T15:00:20Z', message: { content: [{ type: 'tool_result', tool_use_id: 'a', content: 'JOBID' }] } },
    { type: 'assistant', timestamp: '2026-12-16T15:01:00Z', message: { content: [{ type: 'tool_use', id: 'b', name: 'Bash', input: { command: 'ls' } }] } },
    { type: 'user', timestamp: '2026-12-16T15:01:01Z', message: { content: [{ type: 'tool_result', tool_use_id: 'b', content: 'x' }] } },
    { type: 'assistant', timestamp: '2026-12-16T15:02:00Z', message: { content: [{ type: 'tool_use', id: 'c', name: 'Bash', input: { command: 'ssh h sleep 600', run_in_background: true } }] } },
    { type: 'assistant', timestamp: '2026-12-16T15:03:00Z', message: { content: [{ type: 'tool_use', id: 'd', name: 'Bash', input: { command: 'ssh h "until x; do sleep 9; done"' } }] } },
    { type: 'user', timestamp: '2026-12-16T15:03:05Z', message: { content: [{ type: 'tool_result', tool_use_id: 'd', content: 'Command was moved to the background (ID: z). Output is being written to: /tmp/z.output' }] } },
    { type: 'event_msg', timestamp: '2026-12-16T15:05:00Z', payload: { type: 'item_completed', item: { type: 'CommandExecution', command: ['/bin/zsh', '-lc', 'ssh lyra squeue'], duration: { secs: 30, nanos: 0 }, exit_code: 0, aggregated_output: '' } } },
  ];
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'cmuxj-')), 't.jsonl');
  fs.writeFileSync(file, rows.map((r) => JSON.stringify(r)).join('\n') + '\n');
  const st = scanTranscript(file, undefined);
  const t = (s: string) => Date.parse(s) / 1000;
  assert.deepEqual(st.cmds!.map((c) => [c.start, c.end, c.text, c.description]), [
    [t('2026-12-16T15:00:00Z'), t('2026-12-16T15:00:20Z'), 'cscs.sh "squeue"', 'Check the queue'],
    [t('2026-12-16T15:04:30Z'), t('2026-12-16T15:05:00Z'), 'ssh lyra squeue', undefined],
  ]);
  assert.deepEqual(Object.keys(st.running ?? {}), []);
});
