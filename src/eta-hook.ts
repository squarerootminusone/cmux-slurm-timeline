import fs from 'node:fs';
import { jobIdsIn, runsSbatch } from './transcripts.ts';

/* Claude Code's PostToolUse hook on Bash, through scripts/eta-hook.sh: right after a command
   submitted Slurm jobs, ask the thread for their ETA lines (src/eta.ts reads them). */

const e = JSON.parse(fs.readFileSync(0, 'utf8')) as {
  agent_id?: string;
  tool_input?: { command?: string };
  tool_response?: { stdout?: string } | string;
};
const command = e.tool_input?.command ?? '';
const out = typeof e.tool_response === 'string' ? e.tool_response : e.tool_response?.stdout ?? '';
// A subagent's replies are neither read by you nor by the panel.
const ids = e.agent_id || !runsSbatch(command) ? [] : jobIdsIn(command, out);
if (ids.length) {
  const now = new Date();
  const clock = `${now.toDateString().slice(0, 3)} ${String(now.getHours()).padStart(2, '0')}:${String(now.getMinutes()).padStart(2, '0')}`;
  const many = ids.length > 1;
  console.log(JSON.stringify({
    hookSpecificOutput: {
      hookEventName: 'PostToolUse',
      additionalContext:
        `Submitted Slurm job${many ? 's' : ''} ${ids.slice(0, 12).join(', ')}${ids.length > 12 ? ', …' : ''}. It is ${clock} now. ` +
        `In the reply that ends this turn (not in a note between tool calls, which is not kept word for word) give ${many ? 'each job' : 'it'} an ETA on a line of its own, exactly in this form (the jobs sidebar reads it): ` +
        `\`ETA ${ids[0]}: ~25 min run, done ~16:40 (basis)\`. ${many ? 'Jobs with the same ETA can share a line (`ETA 123, 124: …`). ' : ''}` +
        'Estimate from the closest finished run, not the time limit; say "provisional" in the basis if it is a guess. Give the line again, updated, whenever you check on the job.',
    },
  }));
}
