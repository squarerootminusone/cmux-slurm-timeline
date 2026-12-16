# See SLURM in cmux

Shows all SLURM jobs your agents are running right there in cmux. 

<table>
  <tr>
    <td valign="middle"><img src="docs/panel.png" height="700"></td>
    <td valign="middle"><img src="docs/panel-jobs.jpg" height="700"></td>
    <td valign="middle"><img src="docs/panel-threads.png" height="700"></td>
  </tr>
</table>

Hover a job to see what it is for; click it to go to the Claude thread that submitted it.

## Setup

You need macOS with cmux, node 23.6 or newer, and Slurm clusters you can reach with
`ssh` without a password prompt (a key or the ssh agent).

1. Install:

   ```sh
   git clone https://github.com/squarerootminusone/cmux-slurm-timeline.git && cd cmux-slurm-timeline
   scripts/install.sh --hook
   ```

   This builds the panel, links `cbatch`, `cqueue`, `ccancel` and `ccontrol` into `~/.local/bin` (put it
   on your `PATH`), writes a starting `~/.config/cmux-jobs/config.json`, starts the poller under launchd
   (every 30 s) and shows the panel in cmux's right sidebar. `--hook` adds `scripts/hook.sh` to
   `~/.claude/settings.json` (the old file is kept as `settings.json.bak`). Leave `--hook` out to add it
   yourself. Run the script again after `git pull`; `scripts/install.sh --remove` undoes it all except
   your config and job records.

2. List your clusters in `~/.config/cmux-jobs/config.json`:

   ```json
   {
     "cockpit": null,
     "clusters": [
       { "name": "Lyra", "exec": ["ssh", "me@lyra.example.edu"] },
       { "name": "Big", "exec": ["ssh", "-i", "~/.ssh/id_big", "-J", "me@gate.example.org", "me@login.big.example.org"],
         "certFile": "~/.ssh/id_big-cert.pub" }
     ]
   }
   ```

   - `name` is what you pass to `--cluster` and what the panel shows.
   - `exec` is the command that runs something on the cluster: the Slurm command is added as its last
     argument. Shared ssh connections are added for you.
   - `certFile` (optional): an ssh certificate that expires; the panel warns before it does.
   - `queues: false` (optional) stops the queue-wait probes for that cluster (`sbatch --test-only`).

   Outside `clusters`, `track` is the timeline width in points (match it to your sidebar), and `cockpit`
   stays `null` unless you use a Cockpit research board.

   The poller reads the file on every pass, so changes show within 30 s. `cqueue --clusters` lists the
   clusters it knows, and `cqueue --all` the jobs recorded so far.

3. Tell your agents. The hook refuses a bare `sbatch` and names the command to use, but threads do better
   when told up front. Add this to `~/.claude/CLAUDE.md` (for Codex, `~/.codex/AGENTS.md`, which has no
   hook):

   ```markdown
   ## Slurm jobs and ETAs
   Submit, change and cancel Slurm jobs only with `cbatch`, `ccontrol` and `ccancel`: Slurm's own commands with a `c` in front (`cbatch --help`). They record each job's thread, purpose and ETA for the cmux jobs sidebar, which reads nothing else. Never run bare `sbatch`, `scancel` or job-changing `scontrol`.
   - Submit: `cbatch --cluster C --desc "what it is for" --eta ETA [SBATCH OPTIONS] SCRIPT`, or `cbatch --cluster C --desc … --eta … -- ./submit.sh …` for a script that submits. `cqueue` lists the thread's jobs; `cqueue --clusters` the cluster names.
   - Whenever you check on a job and its ETA has moved, run `ccontrol update <job id> --eta …`. A job submitted another way (a chain on the cluster) is recorded with `ccontrol update <job id> --cluster C --desc … --eta …`.
   - The ETA is the whole job's run time, start to end (`25m`, `1h20m`), and/or its end in local time on this Mac (`16:40`, `Thu 02:10`). Base it on the closest finished run, or on the measured rate once it is running, not on the time limit.
   ```

   Sessions that are already running read it only when they start again.

The poller's log is `~/Library/Logs/cmux-jobs.log`.
