#!/bin/sh
# Claude Code hook for Bash, as PreToolUse and PostToolUse: refuses bare sbatch/scancel/scontrol
# (threads use cbatch, ccancel, ccontrol), and names jobs a command submitted some other way. Node starts only when
# the call mentions Slurm. Never fails a call.
payload=$(cat)
case "$payload" in *sbatch*|*scancel*|*scontrol*|*"Submitted batch job"*) ;; *) exit 0 ;; esac
PATH="$PATH:/opt/homebrew/bin:/usr/local/bin"
printf '%s' "$payload" | node "$(dirname "$0")/../src/hook.ts" 2>/dev/null
exit 0
