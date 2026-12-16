# see-slurm-cmux

See what slurm jobs your cmux is currently running.

<table>
  <tr>
    <td valign="middle"><img src="docs/panel.png" height="700"></td>
    <td valign="middle"><img src="docs/panel-jobs.jpg" height="700"></td>
    <td valign="middle"><img src="docs/panel-threads.png" height="700"></td>
  </tr>
</table>

Hover a job to see what it is for; click it to go to the Claude thread that submitted it.

## How it knows what you're running

- It lists your open cmux workspaces and reads their Claude Code and Codex transcripts.
- Each `sbatch` in a transcript gives a job id (`Submitted batch job N`, a `--parsable` id) and a
  cluster: the ssh host or wrapper script that ran it, matched against `clusters` in
  `~/.config/cmux-jobs/config.json`. Wrapper scripts are not run to poll unless `"trustWrappers": true`.
  A thread's own script that runs sbatch (`damping/lyra/train.sh …`) counts too, its cluster read from
  the script's ssh lines; so does a long result Claude Code saved to a file.
- Each cluster's own list of your jobs (`sacct`: submit time, folder, sbatch line) covers the rest. A job
  no transcript printed goes to the thread it waits on (`--dependency`), else the thread whose command
  was running when it was submitted and names it (its script or name) or runs sbatch, else the thread
  whose last job used the same script in the same folder ("probably", in its card). The rest, if live or
  recent, are under "Other jobs". Measured on a week of 1,181 jobs: none of the 482 hidden owners wrong.
- It asks each cluster about those ids over ssh with `sacct` and `squeue` (read-only). Jobs that
  wait on one of yours (`afterok:N`) join the same thread.
- A job's ETA is what its thread last said on a line of its own (`ETA 4208449: ~25 min run, done ~16:40`),
  else its cockpit run's, else how long earlier jobs with the same name (numbers aside) and limit ran, else its time
  limit. Ask for that line in your `CLAUDE.md` / `AGENTS.md`; `scripts/eta-hook.sh`, set as a Claude Code
  `PostToolUse` hook on `Bash`, reminds the thread after each submission.
- Node-hours come from all your jobs on the cluster (`sacct -u $USER`), not only the ones it found.
- Queues: `sbatch --test-only` (submits nothing) gives the wait for debug and normal, and your QOS
  caps (`sacctmgr`) give the `X/Y`.
- Jobs no open thread mentions are not shown.
- Every queue check is also appended to `~/.config/cmux-jobs/history/YYYY-MM.jsonl`: wait and use per lane,
  and per partition the nodes allocated/idle/other/total (`sinfo`) and everyone's running/pending jobs
  (`squeue`; blank where the cluster shows only yours). Failed checks are kept. `node src/history.ts` prints CSV.
