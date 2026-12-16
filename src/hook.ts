import fs from 'node:fs';
import { fileURLToPath } from 'node:url';

/* Claude Code hook on Bash, through scripts/hook.sh, so threads go through cbatch, ccancel and
   ccontrol (src/cli.ts):
   - PreToolUse: a command that runs sbatch, scancel or a job-changing scontrol itself is refused,
     with the command to use instead.
   - PostToolUse: jobs a command submitted some other way (a script whose own sbatch the guard
     cannot see) are named back to the thread, to record with `ccontrol update`. */

const HEREDOC = /<<-?\s*(['"]?)(\w+)\1[^\n]*\n[\s\S]*?\n\s*\2\s*(?=\n|$)/g;
// Where a command word can start: the line's start, after an operator, a subshell, a shell keyword,
// a command that runs its arguments, `bash -c`, or an ssh host; then maybe a quote.
const AT_COMMAND = String.raw`(?:^|[;&|({\`\n]|\$\(|\b(?:then|do|else|exec|nohup|time|env|xargs|sudo|watch|timeout\s+\S+)\s|\s-c\s|\bssh\b[^;&|\n]*?\s)\s*['"]?\s*`;
const VERB = String.raw`(sbatch|scancel|scontrol\s+(?:update|hold|uhold|release|requeue\w*|suspend|resume|top))(?![\w.-])(?=\s+[^\s'"]|\s*$|\s*[;&|)'"\n])`;
const GUARDED = new RegExp(AT_COMMAND + VERB, 'g');

/** What a command runs that has to go through cbatch, ccancel or ccontrol, if anything ("sbatch", "scancel", …). */
export function bareSlurm(command: string): string | null {
  const text = command.replace(HEREDOC, '');
  for (const m of text.matchAll(GUARDED)) {
    // After the `--` of a cbatch on the same line (`cbatch … -- sbatch a.sbatch`): that is the point.
    const before = text.slice(0, m.index);
    if (/\bcbatch\s.*\s--\s/.test(before.slice(before.lastIndexOf('\n') + 1))) continue;
    return m[1]!.replace(/\s+/g, ' ');
  }
  return null;
}

export function denyReason(verb: string): string {
  const how = verb === 'sbatch'
    ? 'Submit with `cbatch --cluster C --desc "what it is for" --eta ETA [--dir DIR] [SBATCH OPTIONS] SCRIPT`, or wrap a local script that submits: `cbatch --cluster C --desc … --eta … -- ./submit.sh ARGS`.'
    : verb === 'scancel'
      ? 'Cancel with `ccancel [--cluster C] ID…`.'
      : `Run it with \`c${verb.slice(1)} …\` (scontrol on the cluster; add --cluster C if no recorded job has the id).`;
  return `Slurm jobs go through cbatch, ccancel and ccontrol, which record each job's thread, purpose and ETA for the jobs panel; a bare \`${verb}\` is not allowed. ${how} ETA: the run time ("25m", "1h20m") and/or the end on this Mac's clock ("16:40", "Thu 02:10"), from the closest finished run, not the time limit; a new one with \`ccontrol update ID --eta …\`. \`cqueue\` lists this thread's jobs, \`cqueue --clusters\` the cluster names, \`cbatch --help\` the rest.`;
}

interface HookInput {
  hook_event_name?: string;
  tool_name?: string;
  tool_input?: { command?: string };
  tool_response?: { stdout?: string; stderr?: string } | string;
}

export function respond(e: HookInput): object | null {
  if (e.tool_name && e.tool_name !== 'Bash') return null;
  const command = e.tool_input?.command ?? '';
  if (e.hook_event_name === 'PreToolUse') {
    const verb = bareSlurm(command);
    return verb ? { hookSpecificOutput: { hookEventName: 'PreToolUse', permissionDecision: 'deny', permissionDecisionReason: denyReason(verb) } } : null;
  }
  if (e.hook_event_name === 'PostToolUse') {
    if (/\b(?:cbatch|ccontrol)\s/.test(command)) return null;
    const r = e.tool_response;
    const out = typeof r === 'string' ? r : `${r?.stdout ?? ''}\n${r?.stderr ?? ''}`;
    const ids = [...out.matchAll(/Submitted batch job (\d+)/g)].map((m) => m[1]!);
    if (!ids.length) return null;
    const list = [...new Set(ids)].slice(0, 20).join(' ');
    return {
      hookSpecificOutput: {
        hookEventName: 'PostToolUse',
        additionalContext: `That command submitted Slurm job${ids.length > 1 ? 's' : ''} ${list} outside cbatch, so the jobs panel does not know ${ids.length > 1 ? 'them' : 'it'}. Record ${ids.length > 1 ? 'them' : 'it'} now: \`ccontrol update ${list} --cluster C --desc "what it is for" --eta ETA\`. Next time submit through \`cbatch --cluster C --desc … --eta … -- ./script …\`.`,
      },
    };
  }
  return null;
}

if (process.argv[1] && fileURLToPath(import.meta.url) === fs.realpathSync(process.argv[1])) {
  try {
    const out = respond(JSON.parse(fs.readFileSync(0, 'utf8')) as HookInput);
    if (out) console.log(JSON.stringify(out));
  } catch {
    // never fail a tool call
  }
}
