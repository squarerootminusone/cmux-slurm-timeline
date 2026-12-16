#!/bin/sh
# Claude Code PostToolUse hook for Bash: after an sbatch, reminds the thread to give the job's ETA.
# It runs after every Bash command, so node starts only when one mentions sbatch. Never fails a call.
payload=$(cat)
case "$payload" in *sbatch*) ;; *) exit 0 ;; esac
PATH="$PATH:/opt/homebrew/bin:/usr/local/bin"
printf '%s' "$payload" | node "$(dirname "$0")/../src/eta-hook.ts" 2>/dev/null
exit 0
