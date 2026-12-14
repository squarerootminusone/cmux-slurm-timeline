# see-slurm-cmux

Slurm jobs panel for the cmux sidebar.

```
scripts/install.sh
```

## How it knows what you're running

- It lists your open cmux workspaces and reads their Claude Code and Codex transcripts.
- Each `sbatch` in a transcript gives a job id (`Submitted batch job N`, a `--parsable` id) and a
  cluster: the ssh host or wrapper script that ran it, matched against `clusters` in
  `~/.config/cmux-jobs/config.json`.
- It asks each cluster about those ids over ssh with `sacct` and `squeue` (read-only). Jobs that
  wait on one of yours (`afterok:N`) join the same thread.
- Node-hours come from all your jobs on the cluster (`sacct -u $USER`), not only the ones it found.
- Queues: `sbatch --test-only` (submits nothing) gives the wait for debug and normal, and your QOS
  caps (`sacctmgr`) give the `X/Y`.
- Jobs no open thread mentions are not shown.
