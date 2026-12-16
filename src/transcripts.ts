import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { etasIn, type SaidEta } from './eta.ts';

/* Incremental reader for Claude Code and Codex transcripts (JSONL). It keeps a byte offset per file
   and only parses lines that can matter, because a long thread's transcript runs to hundreds of MB. */

export interface Submission {
  jobId: string;
  /** Epoch seconds of the tool result that printed the id. */
  at: number;
  /** The command that ran sbatch (trimmed), for cluster matching. */
  cmd: string;
  name: string;
  /** What the agent said the command does (Claude Code's Bash `description`); Codex gives none. */
  description?: string;
  /** `ssh … host` argv prefix, when the command ran sbatch over a plain ssh. */
  ssh: string[] | null;
  /** A wrapper script that runs its argument remotely (e.g. cscs.sh), when one was used. */
  wrapper: string | null;
  /** The wrapper's own ssh lines, which name the cluster it goes to (`… me@clariden.alps.cscs.ch`). */
  via?: string | null;
  /** The words of the command that ran sbatch (`ssh … host`, a wrapper path), for cluster matching. */
  target: string;
  /** Found in a cluster's own list of your jobs, not printed in the transcript (src/roster.ts):
      its cluster, and what tied it to the thread. */
  cluster?: string;
  how?: 'time' | 'dependency' | 'script' | 'none';
}

export interface CockpitRef {
  target: string | null;
  experiment: string;
  at: number;
}

interface Pending {
  kind: 'sbatch';
  cmd: string;
  description?: string;
  /** The local script that submitted, when the command itself never says sbatch. */
  via?: Submitter;
}

export interface Submitter {
  script: string;
  /** The code (comments dropped) of it and of the scripts it calls, down to the one that runs sbatch. */
  body: string;
  /** How the command calls the scripts that submit (`damping/lyra/train.sh`, `$T`). */
  names: string[];
}

export interface TranscriptState {
  offset: number;
  size: number;
  pending: Record<string, Pending>;
  subs: Submission[];
  refs: CockpitRef[];
  /** sbatch commands run in the background: their ids land in an output file, not the transcript. */
  background: Background[];
  /** The latest ETA the agent gave each job, by job id (src/eta.ts). */
  etas?: Record<string, SaidEta>;
  /** Foreground commands that could reach a cluster, with when they ran: a job submitted while
      one ran is likely its thread's (src/attribute.ts). */
  cmds?: Cmd[];
  /** Such commands started and not yet answered, by tool call id. */
  running?: Record<string, Cmd>;
}

export interface Cmd {
  /** Epoch seconds: the call, and its answer. */
  start: number;
  end: number;
  text: string;
  description?: string;
}

interface Background {
  file: string;
  cmd: string;
  description?: string;
  via?: Submitter;
  at: number;
  /** Bytes of the file already read for ids. */
  size: number;
}

export const emptyTranscript = (): TranscriptState => ({ offset: 0, size: 0, pending: {}, subs: [], refs: [], background: [] });

const MAX_REFS = 400;
const MAX_ETAS = 400;
const MAX_SUBS = 400;
const MAX_BACKGROUND = 50;
const MAX_CMDS = 1500;
/** Commands are kept this long after they ended: a job is tied to one within minutes (the tie is kept). */
export const CMD_SECONDS = 86400;
const CMD_TEXT = 1000;
// A command that might submit to a cluster: over ssh, through a script, or sbatch itself.
const REACHES = /\bssh\b|\.sh\b|\bsbatch\b/;
const MAX_BACKGROUND_BYTES = 4 << 20;

type Block = {
  type?: string;
  id?: string;
  name?: string;
  input?: Record<string, unknown>;
  tool_use_id?: string;
  content?: unknown;
  is_error?: boolean;
};

type CodexItem = {
  type?: string;
  command?: string[];
  aggregated_output?: string;
  exit_code?: number;
  duration?: { secs?: number; nanos?: number };
  server?: string;
  tool?: string;
  arguments?: Record<string, unknown>;
};

function textOf(content: unknown): string {
  if (typeof content === 'string') return content;
  if (Array.isArray(content))
    return content.map((c) => (c && typeof c === 'object' && 'text' in c ? String((c as { text: unknown }).text) : '')).join('\n');
  return '';
}

/* POSIX-ish word splitting: quotes, backslashes, and the operators that start a new command. */
export function shellWords(s: string): string[] {
  const out: string[] = [];
  let cur = '';
  let has = false;
  let i = 0;
  const push = () => {
    if (has) out.push(cur);
    cur = '';
    has = false;
  };
  while (i < s.length) {
    const c = s[i]!;
    if (c === "'") {
      const j = s.indexOf("'", i + 1);
      cur += s.slice(i + 1, j < 0 ? s.length : j);
      has = true;
      i = j < 0 ? s.length : j + 1;
    } else if (c === '"') {
      i++;
      while (i < s.length && s[i] !== '"') {
        if (s[i] === '\\' && i + 1 < s.length) i++;
        cur += s[i];
        i++;
      }
      has = true;
      i++;
    } else if (c === '\\' && i + 1 < s.length) {
      cur += s[i + 1];
      has = true;
      i += 2;
    } else if (c === ' ' || c === '\t') {
      push();
      i++;
    } else if (c === '\n' || c === ';' || c === '|' || c === '&' || c === '(' || c === ')') {
      push();
      let op = c;
      if ((c === '&' || c === '|') && s[i + 1] === c) op += c;
      out.push(op === '\n' ? ';' : op);
      i += op.length;
    } else {
      cur += c;
      has = true;
      i++;
    }
  }
  push();
  return out;
}

const OPS = new Set([';', '|', '||', '&', '&&', '(', ')']);
// ssh options that take a value as the next word.
const SSH_ARG = new Set(['-b', '-c', '-D', '-E', '-e', '-F', '-I', '-i', '-J', '-L', '-l', '-m', '-O', '-o', '-p', '-Q', '-R', '-S', '-W', '-w', '-B']);

/* Simple `VAR=value` assignments at command position, so `$S/cscs.sh` resolves. */
function substitute(words: string[]): string[] {
  const vars: Record<string, string> = {};
  const arrays: Record<string, string[]> = {};
  const out: string[] = [];
  let atCmd = true;
  for (let i = 0; i < words.length; i++) {
    const w = words[i]!;
    if (OPS.has(w)) {
      atCmd = true;
      out.push(w);
      continue;
    }
    // An array, `SSH=(ssh -i k host)`, used as `$SSH` or `"${SSH[@]}"`.
    const arr = atCmd && words[i + 1] === '(' ? /^([A-Za-z_]\w*)=$/.exec(w) : null;
    const end = arr ? words.indexOf(')', i + 2) : -1;
    if (arr && end > 0) {
      arrays[arr[1]!] = words.slice(i + 2, end);
      i = end;
      continue;
    }
    const use = /^\$\{?([A-Za-z_]\w*)(?:\[@\])?\}?$/.exec(w);
    if (use && arrays[use[1]!]) {
      out.push(...arrays[use[1]!]!);
      atCmd = false;
      continue;
    }
    const sub = w.replace(/\$\{?([A-Za-z_][A-Za-z0-9_]*)\}?/g, (m, v: string) => vars[v] ?? m);
    const asg = atCmd ? /^([A-Za-z_][A-Za-z0-9_]*)=(.*)$/.exec(sub) : null;
    if (asg) vars[asg[1]!] = asg[2]!;
    else atCmd = false;
    out.push(sub);
  }
  return out;
}

/* An ssh option that takes the next word: `-i`, or a combined `-qi` whose last letter does. */
const takesArg = (opt: string) => /^-[A-Za-z]+$/.test(opt) && SSH_ARG.has('-' + opt.at(-1));

/* The `ssh [opts] host` prefix of the first ssh at command position, or null. Options after the
   host (`ssh me@h -i k -o X=y 'cmd'`, which ssh accepts) are kept too, moved before it, so the
   host is always the last word. */
export function sshPrefix(cmd: string): string[] | null {
  const words = substitute(shellWords(cmd));
  for (let i = 0; i < words.length; i++) {
    if (words[i] !== 'ssh' || (i > 0 && !OPS.has(words[i - 1]!) && !/^[A-Za-z_]\w*=/.test(words[i - 1]!))) continue;
    const opts: string[] = [];
    let host: string | null = null;
    for (let j = i + 1; j < words.length && !OPS.has(words[j]!); j++) {
      const w = words[j]!;
      if (w.startsWith('-')) {
        opts.push(w);
        if (takesArg(w) && j + 1 < words.length) opts.push(words[++j]!);
      } else if (host === null) host = w;
      else break; // the remote command
    }
    if (!host) return null;
    const prefix = ['ssh', ...opts, host];
    return prefix.some((w) => /[$`]/.test(w)) ? null : prefix;
  }
  return null;
}

/* A script at command position whose body runs its arguments over ssh. */
export function wrapperOf(cmd: string, exists: (p: string) => string | null = readSmall): string | null {
  const words = substitute(shellWords(cmd));
  for (let i = 0; i < words.length; i++) {
    const w = words[i]!;
    if (!w.endsWith('.sh') || !w.startsWith('/') || (i > 0 && !OPS.has(words[i - 1]!) && !/^(ba|z)?sh$/.test(words[i - 1]!))) continue;
    const body = exists(w);
    if (body && /\bssh\b/.test(body)) return w;
  }
  return null;
}

function readSmall(p: string): string | null {
  try {
    return fs.statSync(p).size < 20_000 ? fs.readFileSync(p, 'utf8') : null;
  } catch {
    return null;
  }
}

/* Drop heredoc bodies: a quote inside one would throw the word splitter off. */
export function stripHeredocs(cmd: string): string {
  return cmd.replace(/<<-?\s*(['"]?)([A-Za-z_][\w-]*)\1([^\n]*)\n[\s\S]*?\n\s*\2\s*(?=\n|$)/g, '<<$2$3');
}

// Commands whose arguments are text, not commands: `sed -i 's|$(sbatch …)|…|' x.sh` edits a script.
const TEXT_TOOLS = new Set(['sed', 'grep', 'egrep', 'fgrep', 'rg', 'ag', 'awk', 'perl', 'echo', 'printf', 'cat', 'tee', 'git',
  'jq', 'diff', 'head', 'tail', 'less', 'wc', 'cut', 'sort', 'tr', 'which', 'man']);

/* The word that runs sbatch: the bare word, or a quoted command handed to something that runs it
   (ssh, a wrapper script), not the text of a sed, grep or echo that mentions it. -1 if none. */
function sbatchAt(words: string[]): number {
  let head: string | null = null; // the first word of the current simple command
  for (let i = 0; i < words.length; i++) {
    const w = words[i]!;
    if (OPS.has(w)) {
      head = null;
      continue;
    }
    if (head === null && /^[A-Za-z_]\w*=/.test(w) && !/sbatch\b/.test(w)) continue;
    head ??= w;
    // A runner in front hands the rest to ssh: `timeout 90 ssh …`, `perl -e 'alarm …; exec @ARGV' 90 ssh …`.
    if (w === 'ssh') head = w;
    if (/(^|[\s;&|($])sbatch\b/.test(w) && !TEXT_TOOLS.has(head.split('/').pop()!)) return i;
  }
  return -1;
}

export const runsSbatch = (cmd: string): boolean => sbatchAt(substitute(shellWords(stripHeredocs(cmd)))) >= 0;

/* The command that ran sbatch: walk back from the word that runs it (the bare `sbatch`, or a
   quoted remote command containing it) to the start of its simple command. */
export function sbatchTarget(cmd: string): { target: string; ssh: string[] | null } {
  const words = substitute(shellWords(stripHeredocs(cmd)));
  const at = sbatchAt(words);
  if (at < 0) return { target: '', ssh: null };
  let start = at;
  while (start > 0 && !OPS.has(words[start - 1]!)) start--;
  const ssh = words.slice(start, at).indexOf('ssh');
  if (ssh > 0) start += ssh;
  const head = words.slice(start, at);
  if (head[0] === 'ssh') {
    const ssh = sshPrefix(head.map((w) => (/[\s'"]/.test(w) ? `'${w}'` : w)).join(' '));
    return { target: head.join(' '), ssh };
  }
  return { target: head.join(' '), ssh: null };
}

const ESCAPE = /[.*+?^${}()|[\]\\]/g;

// `$( … )`, one level of brackets inside; plain text never starts one, so a failed match is linear.
const SUBST = String.raw`\$\((?:[^()]|\([^()]*\))*\)`;
// An echo's words, read from where it starts; a quote with no partner on its line ends them.
const ECHO_ARGS = new RegExp(String.raw`(?:-[neE]+\s+)?((?:${SUBST}|"(?:${SUBST}|[^"\\$\n]|\\.|\$(?!\())*"|'[^'\n]*'|\\.|[^;&|\n<>"'()$\\]|\$(?!\())*)`, 'y');
const PART = new RegExp(String.raw`(${SUBST}|\\?\$\{?[A-Za-z_]\w*\}?)`);

/* Ids in lines shaped like an `echo` of what sbatch printed: a variable set from it
   (`C=$(sbatch …)`), or a `$( … )` that runs sbatch or a script that submits (`$($T fit 0)`). */
function echoedIds(cmd: string, result: string, submitters: string[] = []): string[] {
  const vars = new Set([...cmd.matchAll(/\b([A-Za-z_]\w*)=\\?\$\([^()]*?\bsbatch\b/g)].map((m) => m[1]!));
  const submits = (inner: string) => /\bsbatch\b/.test(inner) || submitters.some((n) => inner === n || inner.startsWith(`${n} `));
  if (!vars.size && !submitters.length && !/\$\([^)]*\bsbatch\b/.test(cmd)) return [];
  const shapes: RegExp[] = [];
  for (const at of cmd.matchAll(/\becho\s+/g)) {
    ECHO_ARGS.lastIndex = at.index + at[0].length;
    const e = ECHO_ARGS.exec(cmd);
    if (!e) continue;
    let re = '';
    let mine = false;
    for (const part of e[1]!.trim().split(PART)) {
      const v = /^\\?\$\{?([A-Za-z_]\w*)\}?$/.exec(part);
      const sub = !v && part.startsWith('$(') ? part.slice(2, -1).replace(/\\*["']/g, '').trim() : null;
      if (v ? vars.has(v[1]!) : sub !== null && submits(sub)) {
        re += '(\\d{3,})(?:;[\\w.-]+)?';
        mine = true;
      } else if (v || sub !== null) re += '\\S*';
      else re += part.replace(/\\*["']/g, '').replace(ESCAPE, '\\$&').replace(/\s+/g, '\\s+');
    }
    if (mine) shapes.push(new RegExp(`^\\s*${re}\\s*$`));
  }
  const ids: string[] = [];
  for (const line of result.split('\n')) if (line.length <= 300)
    for (const shape of shapes) ids.push(...(shape.exec(line)?.slice(1) ?? []));
  return ids;
}

/* Job ids a tool result reports for a command that ran sbatch. When the command as a whole failed
   (a `tail` or `grep` after the sbatch, a timeout), only sbatch's own "Submitted batch job N"
   counts, not the looser bare-number reading of --parsable output. */
export function jobIdsIn(cmd: string, result: string, failed = false, submitters: string[] = []): string[] {
  const ids = [...result.matchAll(/Submitted batch job (\d+)/g)].map((m) => m[1]!);
  if (!failed && /sbatch\b[^\n]*--parsable/.test(cmd)) {
    // A bare id per line, as --parsable prints it.
    for (const m of result.matchAll(/^\s*(\d{3,})(?:;[\w.-]+)?\s*$/gm)) ids.push(m[1]!);
    // `s=$(sbatch --parsable …); echo "smoke=$s"` prints `smoke=3769562`. Only labels the command
    // itself writes count, so a squeue listing or other numbers in the output do not.
    for (const m of result.matchAll(/(?:^|[\s,;(])([A-Za-z_][\w-]*)[=:](\d{3,})(?:;[\w.-]+)?(?=$|[\s,;)"'])/gm))
      if (cmd.includes(`${m[1]}=`) || cmd.includes(`${m[1]}:`)) ids.push(m[2]!);
    // `C=$(sbatch --parsable …); J=$(… sbatch …); echo check $C job $J` prints `check 4209337 job 4209339`:
    // a whole output line in the shape of an echo of variables set from sbatch.
    ids.push(...echoedIds(cmd, result, submitters));
  }
  return [...new Set(ids)].slice(0, 64);
}

/* What the sbatch was called: --job-name / -J, else the script's file name. */
export function jobNameOf(cmd: string): string {
  const seg = /sbatch\b([^;&|\n'"]*)/.exec(cmd)?.[1] ?? '';
  const named = /(?:--job-name[= ]|-J\s*)([\w.@%-]+)/.exec(seg);
  if (named) return named[1]!;
  const script = /([\w.@-]+)\.(?:sbatch|slurm|sh|job)\b/.exec(seg);
  return script ? script[1]! : 'sbatch job';
}

const sshLines = (body: string) => body.split('\n').filter((l) => /\bssh\b/.test(l)).join('\n').slice(0, 1000);

/* A script of the thread's own that submits (`damping/lyra/train.sh learned 0 …`, which calls
   `$(dirname $0)/sub.sh`, which runs sbatch over ssh), run by a command that never says sbatch:
   at command position, in `$( … )`, or through a variable (`T=…/train2g.sh; $($T fit 0)`).
   Relative paths are from the transcript's cwd, or from a `cd` that starts the command. */
const CALL = /(?:^|[;&|(\n]|\$\(|\b(?:do|then|else)\s)\s*(?:[A-Za-z_]\w*=(?:"[^"\n]*"|'[^'\n]*'|[^\s"';&|]*)\s+)*(?:(?:ba|z)?sh\s+)?(\$\{?[A-Za-z_]\w*\}?|[\w./~-]+\.sh)(?=[\s)"';&|]|$)/g;

export function submitterOf(cmd: string, cwd: string | undefined, read: (p: string) => string | null = readSmall): Submitter | null {
  const code = stripHeredocs(cmd);
  const cd = /^\s*cd\s+([^\s;&|]+)/.exec(code)?.[1]?.replace(/^~(?=\/)/, os.homedir());
  const dir = cd?.startsWith('/') ? cd : cd && cwd ? path.resolve(cwd, cd) : cwd;
  const vars = new Map([...code.matchAll(/(?:^|[\s;&|(])([A-Za-z_]\w*)=([\w./~-]+\.sh)(?=[\s;&|)]|$)/g)].map((m) => [m[1]!, m[2]!]));
  let script: string | null = null;
  const bodies: string[] = [];
  const names: string[] = [];
  for (const m of code.matchAll(CALL)) {
    const written = m[1]!;
    const w = written.startsWith('$') ? vars.get(written.replace(/^\$\{?|\}$/g, '')) : written;
    if (!w) continue;
    const file = w.startsWith('/') ? w : w.startsWith('~/') ? path.join(os.homedir(), w.slice(2)) : dir ? path.resolve(dir, w) : null;
    const body = file && submits(file, read, 2);
    if (!body) continue;
    script ??= file;
    if (!bodies.includes(body)) bodies.push(body);
    if (!names.includes(written)) names.push(written);
  }
  return script ? { script, body: bodies.join('\n').slice(0, 40_000), names } : null;
}

/* The code of a script that runs sbatch, or calls one beside it (`$(dirname "$0")/sub.sh`) that does. */
function submits(file: string, read: (p: string) => string | null, depth: number): string | null {
  const text = read(file);
  if (!text) return null;
  const code = text.split('\n').filter((l) => !/^\s*#/.test(l)).join('\n');
  if (/(^|[\s;&|($"'])sbatch\b/.test(code)) return code.slice(0, 20_000);
  if (!depth) return null;
  for (const m of code.matchAll(/(?:\$\(dirname\s+"?\$\{?0\}?"?\)|\$\{0%\/\*\}|\$\(dirname\s+"?\$\{?BASH_SOURCE(?:\[0\])?\}?"?\))\/([\w.-]+\.sh)\b|(?:^|[\s;&|(])(\/[\w./-]+\.sh)\b/gm)) {
    const inner = submits(m[1] ? path.join(path.dirname(file), m[1]) : m[2]!, read, depth - 1);
    if (inner) return `${code}\n${inner}`.slice(0, 20_000);
  }
  return null;
}

function noteSubmission(command: string, output: string, at: number, st: TranscriptState, failed = false, description?: string, by?: Submitter): void {
  if (by) {
    const ids = jobIdsIn(`${command}\n${by.body}`, output, failed, by.names);
    if (!ids.length) return;
    // The cluster comes from the scripts' ssh lines; the name from sacct.
    const sub = { at, cmd: stripHeredocs(command).slice(0, 600), name: path.basename(by.script, '.sh'), description, ssh: null, wrapper: by.script, via: sshLines(by.body) || null, target: '' };
    for (const jobId of ids) {
      st.subs = st.subs.filter((s) => s.jobId !== jobId);
      st.subs.push({ jobId, ...sub });
    }
    if (st.subs.length > MAX_SUBS) st.subs.splice(0, st.subs.length - MAX_SUBS);
    return;
  }
  const ids = jobIdsIn(command, output, failed);
  if (!ids.length) return;
  const { target, ssh } = sbatchTarget(command);
  // The script that ran the sbatch, not another one earlier in the command (a sync, a setup).
  const wrapper = ssh ? null : wrapperOf(target);
  const via = wrapper ? sshLines(readSmall(wrapper) ?? '') : null;
  const name = jobNameOf(command);
  const cmd = stripHeredocs(command).slice(0, 600);
  for (const jobId of ids) {
    st.subs = st.subs.filter((s) => s.jobId !== jobId);
    st.subs.push({ jobId, at, cmd, name, description, ssh, wrapper, via, target });
  }
  if (st.subs.length > MAX_SUBS) st.subs.splice(0, st.subs.length - MAX_SUBS);
}

function noteCockpit(tool: string, input: Record<string, unknown>, at: number, st: TranscriptState): void {
  const experiment = typeof input.experiment === 'string' ? input.experiment
    : tool.endsWith('add_experiment') && typeof input.title === 'string' ? input.title : null;
  if (!experiment) return;
  const target = typeof input.target === 'string' ? input.target : null;
  st.refs = st.refs.filter((r) => !(r.experiment === experiment && r.target === target));
  st.refs.push({ target, experiment, at });
  if (st.refs.length > MAX_REFS) st.refs.splice(0, st.refs.length - MAX_REFS);
}

function noteEtas(text: string, at: number, st: TranscriptState): void {
  const said = etasIn(text, at);
  if (!Object.keys(said).length) return;
  const all = Object.entries({ ...st.etas, ...said });
  if (all.length > MAX_ETAS) all.sort((a, b) => a[1].at - b[1].at).splice(0, all.length - MAX_ETAS);
  st.etas = Object.fromEntries(all);
}

/* A Codex row. Tool calls there are JavaScript, and a slow command's output arrives in a later
   call, so read the event Codex logs when a command or MCP call has finished. */
function handleCodex(item: CodexItem, at: number, st: TranscriptState): void {
  if (item.type === 'McpToolCall') {
    if (item.server === 'cockpit' && item.tool) noteCockpit(item.tool, item.arguments ?? {}, at, st);
    return;
  }
  if (item.type !== 'CommandExecution' || !Array.isArray(item.command)) return;
  // `/bin/zsh -lc "<the command>"`
  const c = item.command;
  const command = /^-l?c$/.test(c.at(-2) ?? '') ? c.at(-1)! : c.join(' ');
  if (runsSbatch(command)) noteSubmission(command, item.aggregated_output ?? '', at, st, item.exit_code !== 0);
  if (REACHES.test(command)) noteCmd(st, { start: at - Math.ceil((item.duration?.secs ?? 0) + (item.duration?.nanos ?? 0) / 1e9), end: at, text: stripHeredocs(command).slice(0, CMD_TEXT) });
}

function noteCmd(st: TranscriptState, c: Cmd): void {
  const cmds = (st.cmds ??= []);
  cmds.push(c);
  const old = c.end - CMD_SECONDS;
  let drop = 0;
  while (drop < cmds.length && cmds[drop]!.end < old) drop++;
  cmds.splice(0, Math.max(drop, cmds.length - MAX_CMDS));
}

function handle(line: string, st: TranscriptState): void {
  let row: { type?: string; timestamp?: string; cwd?: string; message?: { content?: unknown }; payload?: { type?: string; item?: CodexItem; role?: string; content?: unknown } };
  try {
    row = JSON.parse(line);
  } catch {
    return;
  }
  const at = Math.floor(Date.parse(row.timestamp ?? '') / 1000);
  if (row.type === 'event_msg' && row.payload?.type === 'item_completed' && row.payload.item && Number.isFinite(at))
    return handleCodex(row.payload.item, at, st);
  if (row.type === 'response_item' && row.payload?.type === 'message' && row.payload.role === 'assistant' && Number.isFinite(at))
    return noteEtas(textOf(row.payload.content), at, st);
  // Only the conversation itself: other rows (api-request-blob) replay old tool calls and
  // results with no time of their own, and would date an old submission now.
  if (row.type !== 'user' && row.type !== 'assistant') return;
  const content = row.message?.content;
  if (!Array.isArray(content) || !Number.isFinite(at)) return;
  if (row.type === 'assistant') noteEtas(textOf(content), at, st);
  for (const b of content as Block[]) {
    if (b.type === 'tool_use' && b.id && b.name) {
      const input = b.input ?? {};
      const description = typeof input.description === 'string' ? input.description.slice(0, 300) : undefined;
      if (b.name === 'Bash' && typeof input.command === 'string' && !input.run_in_background && REACHES.test(input.command))
        (st.running ??= {})[b.id] = { start: at, end: at, text: stripHeredocs(input.command).slice(0, CMD_TEXT), description };
      if (b.name === 'Bash' && typeof input.command === 'string' && /\bsbatch\b/.test(input.command) && runsSbatch(input.command))
        st.pending[b.id] = { kind: 'sbatch', cmd: input.command.slice(0, 50_000), description };
      else if (b.name === 'Bash' && typeof input.command === 'string' && input.command.includes('.sh')) {
        const via = submitterOf(input.command, row.cwd);
        if (via) st.pending[b.id] = { kind: 'sbatch', cmd: input.command.slice(0, 50_000), description, via };
      }
      else if (b.name.startsWith('mcp__cockpit__')) noteCockpit(b.name, input, at, st);
    } else if (b.type === 'tool_result' && b.tool_use_id && st.running?.[b.tool_use_id]) {
      const c = st.running[b.tool_use_id]!;
      delete st.running[b.tool_use_id];
      // Moved to the background: it ran on, nobody knows how long, so it is no evidence.
      if (!/^Command (?:running in|was moved to the) background\b/.test(textOf(b.content))) noteCmd(st, { ...c, end: at });
    }
    if (b.type === 'tool_result' && b.tool_use_id && st.pending[b.tool_use_id]) {
      const p = st.pending[b.tool_use_id]!;
      delete st.pending[b.tool_use_id];
      const text = fullOutput(textOf(b.content));
      if (b.is_error) {
        noteSubmission(p.cmd, text, at, st, true, p.description, p.via);
        continue;
      }
      // "Command running in background with ID: …" or "Command was moved to the background (ID: …) …".
      const bg = /^Command (?:running in|was moved to the) background\b[^\n]*?Output is being written to: (\S+\.output)\b/.exec(text);
      if (bg) {
        st.background.push({ file: bg[1]!, cmd: p.cmd, description: p.description, via: p.via, at, size: 0 });
        if (st.background.length > MAX_BACKGROUND) st.background.splice(0, st.background.length - MAX_BACKGROUND);
      } else noteSubmission(p.cmd, text, at, st, false, p.description, p.via);
    }
  }
}

/* A long result is saved to a file, and the transcript holds only "<persisted-output> … Full output
   saved to: <file>" and a preview. Read the file (Claude's own, under ~/.claude) when it is there. */
export function fullOutput(text: string, root = path.join(os.homedir(), '.claude')): string {
  const m = /^\s*<persisted-output>[^]*?Full output saved to: (\S+\.txt)\b/.exec(text);
  if (!m) return text;
  const file = path.resolve(m[1]!);
  if (!file.startsWith(path.resolve(root) + path.sep)) return text;
  try {
    if (fs.statSync(file).size > MAX_BACKGROUND_BYTES) return text;
    return fs.readFileSync(file, 'utf8');
  } catch {
    return text;
  }
}

const CODEX_COCKPIT = '"server":"cockpit"';
// On the raw JSON line, where a newline before ETA reads `\nETA`.
const ETA_LINE = /ETA\W[^\n]{0,20}\d{3}/;

function relevant(line: string, st: TranscriptState): boolean {
  if (line.includes('sbatch') || line.includes('mcp__cockpit__') || line.includes(CODEX_COCKPIT) || ETA_LINE.test(line)) return true;
  if ((line.includes('.sh') || line.includes('ssh')) && (line.includes('"tool_use"') || line.includes('CommandExecution'))) return true;
  if (!line.includes('tool_result')) return false;
  for (const id of Object.keys(st.pending)) if (line.includes(id)) return true;
  for (const id of Object.keys(st.running ?? {})) if (line.includes(id)) return true;
  return false;
}

/* Read what was appended since the last pass. A shrunk file (rewritten transcript) restarts. */
export function scanTranscript(file: string, prev: TranscriptState | undefined): TranscriptState {
  const st: TranscriptState = prev ? structuredClone(prev) : emptyTranscript();
  st.background ??= [];
  let fd: number;
  try {
    fd = fs.openSync(file, 'r');
  } catch {
    return st;
  }
  try {
    const size = fs.fstatSync(fd).size;
    if (size < st.offset) Object.assign(st, emptyTranscript());
    const chunk = Buffer.allocUnsafe(8 << 20);
    let carry = Buffer.alloc(0);
    let pos = st.offset;
    while (pos < size) {
      const n = fs.readSync(fd, chunk, 0, Math.min(chunk.length, size - pos), pos);
      if (n <= 0) break;
      pos += n;
      let buf = carry.length ? Buffer.concat([carry, chunk.subarray(0, n)]) : chunk.subarray(0, n);
      let start = 0;
      for (let nl = buf.indexOf(10, start); nl >= 0; nl = buf.indexOf(10, start)) {
        // Cheap byte-level prefilter before decoding: most lines are irrelevant.
        const slice = buf.subarray(start, nl);
        if (slice.includes('sbatch') || slice.includes('mcp__cockpit__') || slice.includes(CODEX_COCKPIT) || slice.includes('ETA') || ((slice.includes('.sh') || slice.includes('ssh')) && (slice.includes('"tool_use"') || slice.includes('CommandExecution'))) || ((Object.keys(st.pending).length || Object.keys(st.running ?? {}).length) && slice.includes('tool_result'))) {
          const line = slice.toString('utf8');
          if (relevant(line, st)) handle(line, st);
        }
        st.offset += nl - start + 1;
        start = nl + 1;
      }
      carry = Buffer.from(buf.subarray(start));
    }
    st.size = size;
  } finally {
    fs.closeSync(fd);
  }
  readBackground(st);
  // A call that never got its answer (interrupted, the session ended) stops counting after a day.
  const stale = Date.now() / 1000 - 86400;
  for (const [id, c] of Object.entries(st.running ?? {})) if (c.start < stale) delete st.running![id];
  return st;
}

/* Ids printed so far by background sbatch commands. A command can submit long after it started
   (`until … READY; do sleep 60; done; sbatch …`), so each file is read again whenever it grows,
   until it is gone (task files are temporary). */
function readBackground(st: TranscriptState): void {
  st.background = st.background.filter((b) => {
    let size: number;
    try {
      size = fs.statSync(b.file).size;
    } catch {
      return false;
    }
    if (size !== b.size && size <= MAX_BACKGROUND_BYTES) {
      noteSubmission(b.cmd, fs.readFileSync(b.file, 'utf8'), b.at, st, false, b.description, b.via);
      b.size = size;
    }
    return true;
  });
}
