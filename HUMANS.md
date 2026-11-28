# tshed tutorial

A walk from nothing to a small cluster running your jobs. `README.md` is the reference; this is the
guided tour. The command is `tshed`: a symlink to `tshed.py` somewhere on your `PATH`
(`ln -s $PWD/tshed.py ~/bin/tshed`).

## 0. What you need

- This machine (the **server**) can `ssh` to each **host** without a password prompt.
- Every machine has Python ≥ 3.12 and zstd: built into Python 3.14+, otherwise the `zstd` package
  (`apt install zstd` / `pacman -S zstd`) or `pip install pyzstd`.
- `mosh` is optional; it is only used to attach to logs and shells.

## 1. Install the hosts

```sh
tshed install gpu1=me@gpu1.lan gpu2=me@gpu2.lan
```

```
Host          Result  Ver   Python   Zstd       Cores  Boot          Notes
gpu1          ✓ ok    0.2   3.13.1   binary        32  systemd
gpu2          ✓ ok    0.2   3.14.2   stdlib        16  cron          no mosh-server: attach/shell use ssh
```

That checked each host (ssh, Python, zstd), copied one file to `~/.tinyshed/`, started its agent and
arranged for it to start at boot (crontab `@reboot`, or a systemd user unit where there is no cron).
The Notes column tells you what a host is missing. `DEST` can list alternatives tried in order:
`gpu1=gpu1.local,gpu1` means LAN first, then the tailscale name.

`tshed install` with no hosts upgrades every registered host; `tshed install gpu1` upgrades one.
Running jobs are never disturbed, and options you leave out keep their installed value:

- `--cores 0-23` — only let jobs use these cores (`all` to reset).
- `--home me@server.lan` — let hosts push events back to the server (section 7; `none` to disable).
- `--no-boot` — don't start the agent at boot.

`tshed uninstall gpu1` stops the agent and removes the boot entry but keeps the host's data;
`--purge` deletes it too. It refuses while the host has unfinished jobs unless you pass `--force`,
and `--purge` always refuses while a job is running or paused there.

Check on them:

```sh
tshed hosts
```

```
Host          State    Load  CPU%    Cores    Mem free   Used/Res    Disk free  GPU                      Run  Que    Seen    Freq  Notes
gpu1          ✓ up      0.4    6%    32/32    118/125G   2.0/8.0G    412~ 3.5t  97% 40/48G | 0% 1.1/48G    1    0      0s  3.1GHz  412W
gpu2          ✓ up      1.2   12%    16/16      57/62G   1.5/4.0G      88~ 12t  88% 9.1/12G :0             1    0      0s  3.2GHz  gpu 239W
```

`Load` is the machine-wide 1-minute load average; `CPU%` is the busy percentage of the cores
tshed owns (`-` until two polls have happened). `Used/Res` is the live RAM of running jobs over
their combined `-m` limits; `Mem free` is the whole machine's available/total; `Freq` is the mean
clock of those cores (on Apple Silicon the top clock of its fastest cores: macOS hides the live one). `Disk free` is free GB on the host's home and `/tmp`; red under 2 GB, which
also fires `OnCriticalDisk`. `GPU` is NVIDIA utilization and memory used/total per GPU (`88% 9.1/12G :0`;
several are separated by `|`). Notes shows watts: CPU plus GPUs, or `gpu 239W` when the CPU's RAPL counters
are root-only (README, Power, has the one-time fix). A Mac laptop on battery says so there:
`battery 70%, 1hr 3min, 12W` (charge, macOS's estimate of the time left, draw). A red `CPU%` (>100%) or `Used/Res` (used over reserved) means a limit was
breached — it should not happen, since the watchdog kills jobs that pass their `-m` limit, and the
reason appears in Notes, which also carries the host's power draw in watts where the OS reports one.

Turn on tab completion (commands, flags, host names, and job ids described by their command):

```sh
tshed completion fish > ~/.config/fish/completions/tshed.fish
eval "$(tshed completion zsh)"      # in ~/.zshrc, after compinit
eval "$(tshed completion bash)"     # in ~/.bashrc
```

## 2. Your first job

```sh
tshed submit -n hello -H gpu1 -- 'echo hello from $(hostname); sleep 20; echo bye'
# 3f9a1c2e queued gpu1
tshed ls
tshed show 3f9          # state, limits, exit code, times, end of the log
tshed show hello        # a job's name works wherever an id does
tshed logs 3f9          # ids can be shortened to any unique prefix
tshed wait 3f9          # blocks until it finishes; exit code tells you how it went
```

While it runs, `ls` shows the job's own `CPU%` (the busy share of the cores it was given, so a
`-c 2` job using one core reads 50%), for a GPU job `GPU%` (how busy its GPU is, as a share of what it
claimed: 20% busy on `-g 0.25` reads 80%, and above 100% it is using more than it claimed) and `Mem` (live
RAM over its `-m` limit, like `0.3/3.2G`). On Apple Silicon Macs every job shows `GPU%`, with or without `-g`
(without it, as a share of the whole GPU), read from the GPU driver per process without root; `-g` works there
too, the Mac's GPU being GPU 0.

`-n` names the job (required; up to 18 characters, no spaces; `ls` shows the first 12).

Everything after `--` runs on the host through `bash -c`, in your home directory, with stdout and
stderr captured to `~/.tinyshed/logs/ID.log` on that host. The environment is a plain non-login
shell: if you need conda or modules, write `bash -lc '…'`, or use `-C dir` and `-e KEY=value`.

## 3. Limits, priorities, retries

```sh
tshed submit -n train -H gpu1 -p 10 -c 8 -m 32G -g 1 -t 12h -r 2 -C ~/proj -- python train.py
```

| flag | effect |
|---|---|
| `-p 10` | priority; higher runs first, FIFO among equals |
| `-c 8` | reserves 8 cores and pins the job to them with `taskset` |
| `-m 32G` | reserves 32 GB of the host's RAM, and kills the job if its whole process tree exceeds 32 GB RSS → `oom` |
| `-g 1` | reserves one GPU for it alone (`CUDA_VISIBLE_DEVICES` is set); `-g 2` two, `-g 0.25` a quarter of one that others may share; `--vram 6G` reserves GPU memory per GPU |
| `-t 12h` | kills it after 12 hours → `timeout` |
| `-x 6h` | expected runtime: the timeout becomes 12h unless `-t` says otherwise, and you get an ETA |
| `--stall 15m` | kills it after 15 minutes without a progress checkpoint or any output → `stalled` (with `-x` and no `--stall`: a quarter of `-x`, at least 20 min) |
| `-r 2` | up to 2 retries with doubling backoff, by default only after `error` or `lost` |

A host starts jobs strictly in priority order as cores, RAM and GPUs free up. A big job at the head of
the queue is not overtaken by small ones on what it waits for, so it cannot starve: while it waits for
GPUs, no job behind it gets one. Jobs that need only cores may still use the cores it does not need.

Claims are usually generous, so after two minutes the host fits them to what the job really used, with
20% headroom: a job given 8 cores that keeps 1.5 busy drops to 2, one that claimed 32 GB and peaks at 4 GB
drops to 5 GB. Memory claims grow back if use grows. The `CPU`, `GPU` and `Mem` columns turn amber when a
claim was fitted; `--no-adjust` keeps the claims as submitted.

To give a job more (or less), running or not: `tshed claim ID -c 8 -m 32G` (`-g 0.5`, `--vram 12G` for
GPUs), or `G` in the dashboard, which opens its current claims to edit. A running job gets them at once if
the host has them free, and auto-fit is turned off for it so they stay. It keeps the GPUs it holds; only
the share and VRAM change.

Which cores a job gets follows the CPU's layout: its own physical cores (no other job on their second
thread) inside one L3 cache group (an AMD CCX) where it fits. GPU jobs get the fastest cores, CPU-only jobs
on a GPU box the slowest, so GPU feeders are not starved.

By default a job gets one thread on each of as many physical cores as it asks for. A host can pair them instead:
press `L` in the dashboard, Enter (the selected job's host is filled in), and from then on a job gets both threads
of a core before the next, staying in one L3 group. A 16-CPU job on the 9955HX then runs on `0-7,16-23` (one CCD)
instead of `0-15` (both CCDs). `L` again switches back. Running jobs move too, within about two seconds,
without restarting; `hosts` shows `SMT paired` while it is on.

Without `-H`, a job goes to the best box that has room, judged by benchmark scores:

```sh
tshed score --from ~/git/stdbench/bench-results   # CPU and GPU score per host, from clpeak runs
tshed score                                       # shows them and the order jobs try hosts in
```

Change your mind later, while the job is still waiting:

```sh
tshed edit train -p 50          # new priority
tshed edit train -H gpu2        # move it to another host (-H any: let the server choose)
tshed edit train --force        # start it now, ahead of the queue, even on busy cores
tshed cancel train
tshed cancel train -f           # its host is down: cancelled here now; it still hears it when back
```

A move only happens if the job has not started on its current host; otherwise nothing changes.

### Progress checkpoints

A job that hangs without crashing would otherwise sit there until its timeout. Have the script
report a checkpoint after each unit of work:

```sh
for f in data/*.csv; do
  ./crunch "$f"
  tshed progress "$((++i))/$(ls data/*.csv | wc -l)" "$f"
done
```

`tshed progress` exists on every host inside a job, and does nothing when the script runs outside
tshed. With `-x`, a job that goes a quarter of it (at least 20 min) without a checkpoint or any output is killed
as `stalled`; `--stall DUR` sets the limit instead. Output counts, so a command that prints as it works
needs no checkpoints. The dashboard's Progress column shows percent and ETA. If a job stops reporting but is still doing useful work, `tshed stall ID --off` disables the kill for that job alone without losing its limit; `tshed stall ID --on` restores it (within ~2 s, running jobs included). Details: README, Progress checkpoints.

To see throughput, also report a running total with `--count`. tshed shows it as a rate in the Rate column,
and the job detail adds the count and the average:

```sh
tshed progress "$step/$steps" --count "$tokens_so_far" --unit tok    # Rate: 12.4k tok/s
```

The rate covers the last minute of running time, and the average covers the whole run; time paused is left
out of both. Details: README, Throughput.

### Pause, search, history

```sh
tshed pause train        # SIGSTOP; its cores go to the next queued job (memory stays held)
tshed resume train       # continues as soon as cores are free, in priority order
tshed grep -i 'out of memory' --state error --since 2d   # search logs on every host
tshed stats train        # runs, failures, median/p90/max runtime: pick -x from this
```

Paused time counts against nothing: not the timeout, not the stall limit, not the run time. In `ls`
the Time column is the run time of the current attempt; waiting jobs show `(waiting time)` in brackets.

### Where is it stuck?

```sh
tshed where train        # process tree, the line each bash script is on, python stacks (with py-spy)
```

For bash scripts the line is exact at the top level. Inside a loop or function it is the block's last
line. Submit with `--trace-lines` to get the exact line, function and command of every bash process,
at about 0.1 ms per bash command. In the dashboard, `W` shows the same view for the selected job.

`lost` means the job's watchdog vanished — typically the host rebooted. With retries left the job
simply starts again.

### Shipping code and fetching results

Instead of keeping a checkout on every host in sync by hand:

```sh
cd ~/proj/train                       # a git repo; uncommitted edits are fine
tshed submit -n sweep -H gpu1 -x 3h --git --push ~/data/imgs:data --pull out:~/results/{name}/{id} -- python train.py
tshed wait sweep                      # ... done pulled out → /home/me/results/sweep/1a2b3c4d
```

`--git` runs the job on an exact snapshot of your working tree (uncommitted changes and new files
included, ignored files not), in its own checkout on the host, so you can keep editing while it runs.
`--push` copies extra files or folders next to it; `--pull` copies results back when the job ends,
into folders you name, with a `tshed-ID.json` that records what produced them. `tshed fetch ID`
copies them at any time, also from a running job; such a snapshot does not replace the final pull.

After the pull the job's work dir on the host is deleted (`--keep-work` keeps it), so pull everything
you want to keep. The code is never lost: `tshed checkout sweep --diff` shows the changes it ran with,
`tshed checkout sweep` rebuilds the whole tree. Details: README, Files.

### Pipelines: --after

A job can wait for others to finish first:

```sh
tshed submit -n prep  -H gpu1 -- ./prepare.sh
tshed submit -n train -H gpu2 --after prep -- ./train.sh        # → held until prep is done
tshed submit -n report --after train,eval -- ./report.sh        # waits for both
```

It starts only once every parent ended `done`; if a parent fails for good or is cancelled, the job
is cancelled too (and so are the jobs waiting on it). `tshed ls` shows the pipeline as a tree:

```
▶ running   …  prep
◇ held      …  └─ train
◇ held      …     └─ report
```

Files don't follow the tree across hosts: `--pull` the parent's results and `--push` them into the child.

## 4. Let the server pick the host

Leave out `-H` and the job waits on the server until some host has enough idle cores:

```sh
tshed submit -n sim -c 16 -- ./simulate.sh        # → pending (waiting for a host)
```

This needs a server loop running — either the TUI or, headless:

```sh
tshed serve                                 # e.g. in tmux, or as a service
```

Pinned jobs (`-H`) don't need it.

## 5. The dashboard

```sh
tshed
```

Arrow keys or the mouse wheel move, a click selects (click again to open), typing lowercase filters
(`Esc` or `Ctrl-U` clears), capitals act:

| key | action |
|---|---|
| `Enter` / `→` | job detail with a scrollable, live log (`Esc` / `←` back) |
| `N` | new job (same flags as `submit`) |
| `S` | sub-job: a new job `--after` the selected job, or after every marked one (`X`); type `NAME -- CMD` and any other `submit` flags |
| `K` / `E` / `P` | cancel / rerun / change priority |
| `F` / `M` | force-start now / move to another host (waiting jobs) |
| `T` | next color theme (saved; `tshed theme` lists them) |
| `B` / `D` | more / less contrast: darker darks, lighter lights (saved; `tshed theme --contrast N`) |
| `A` | follow the log on the host (mosh) |
| `O` | shell on the host (mosh) |
| `H` / `R` | hide finished / refresh |
| `W` | where the selected running job is: processes, script lines (`W` again: back to the log) |
| `X` | mark / unmark the selected job (and move down); ctrl- or alt-click also toggles |
| `Ctrl-A` / `U` | mark every job shown / clear all marks |
| `E` with marks | rerun every marked job: Enter keeps each one's host, or type `any` or a host name |
| `K` / `P` with marks | cancel every marked job / set the priority of every marked waiting job |
| `Z` | pause a running job / resume a paused one (with marks: all of them) |
| `Y` | copy the marked jobs' commands (or the selected one's) to the clipboard, one per line |
| `Esc` / `Q` | `Esc` clears the filter, then the marks, then quits; `Q` quits at once |

To rerun every failure of last night on another host: type `error` to filter, `Ctrl-A`, `E`, `gpu2`,
`Enter`.

While it is open the TUI is also a server loop, like `tshed serve`.

For a quick look without opening it, `tshed overview` prints the hosts table and the active-jobs
table in one screen (equivalent to `hosts | head -30; echo ---LS; ls | head -30`). `-n N` caps
each table at N lines (30 by default), and `-a` includes finished jobs.

Colors follow your terminal by default. `tshed theme` shows every theme as a sample row: built-in
catppuccin, dracula, gruvbox, nord, tokyo-night, solarized and friends, plus every installed btop
theme (`btop:NAME`). Pick one with `tshed theme tokyo-night`. For the look of ratatui's own demos (tailwind
palette, header bar, striped rows) pick `tailwind-blue`, `-emerald`, `-indigo` or `-red`.

Happy with a theme except for one or two colors? Override individual roles on top of any theme:
`tshed scheme err=ff00ff warn=bright_yellow sel=303050` (saved in `~/.tinyshed/scheme`; they survive
`T` in the dashboard). `tshed scheme` lists every role with a sample, `tshed scheme err=default`
undoes one, `--clear` undoes all, and `TINYSHED_SCHEME='err=ff0000'` overrides per shell. There are
also whole-scheme presets: `tshed scheme pastel` applies one, `neon`, `solarized`, `hicon` and
`colorblind` are the others; `tshed scheme` shows them as sample rows and marks the active one.

## 6. Callbacks

Create `~/.tinyshed/hooks.py` on the server:

```python
import subprocess

def OnJobCompletion(ev):
    subprocess.run(["notify-send", "done: " + ev["data"]["cmd"]])

def OnJobError(ev):
    if ev["data"]["final"]:                      # False while retries remain
        print(ev["host"], ev["job"], ev["data"]["tail"][-500:])

def OnHostDown(ev):
    print("lost contact with", ev["host"], ev["data"]["err"])
```

Available: `OnJobQueued OnJobStart OnJobCompletion OnJobError OnJobTimeout OnJobOOM OnJobStalled OnJobLost
OnJobCancel OnJobProgress OnJobPaused OnJobResumed OnJobAdjusted OnJobReleased OnHostDown OnHostUp OnCriticalDisk OnEvent`. Anything a hook prints, and any traceback, lands in
`~/.tinyshed/hooks.log`. The same file on a *host* runs there, at the moment the event happens, even
when the server is unreachable. Server hooks run when the server learns of the event — so something
must be listening: `tshed serve`, the TUI, or phone-home.

## 7. Phone home

By default the server learns about events when it polls. To have hosts push them the moment they
happen, give them a way back:

```sh
tshed install gpu1=me@gpu1.lan gpu2=me@gpu2.lan --home me@server.lan
```

Each host needs an ssh key the server accepts. You can lock that key down to the one command it
needs: look at `home.cmd` in the host's `~/.tinyshed/config.json` and put it in the server's
`authorized_keys` as `command="…" ssh-ed25519 AAAA…`.

## 8. When the network goes away

Nothing special happens, on purpose. Each host keeps its own queue in `~/.tinyshed/host.db` and
carries on starting, timing out and retrying jobs. `tshed hosts` shows it as `down` with the ssh error (as of the last sync: `hosts` itself never
contacts hosts, `ls` and the dashboard do).
Jobs you submit meanwhile stay `pending` on the server. On reconnect, queued submissions are
delivered and the server replays everything it missed — your hooks fire then, each exactly once.

## 9. Where things live

| where | what |
|---|---|
| server `~/.tinyshed/server.db` | mirror of all jobs, hosts, ingested events |
| host `~/.tinyshed/host.db` | that host's queue and event log (the source of truth) |
| host `~/.tinyshed/config.json` | `name`, `cores`, `home`, optional `gpus`, `mem`, `slack`; edit with `tshed config --edit [--host NAME]` |
| host `~/.tinyshed/logs/ID.log` | live output; becomes `ID.log.zst` when the job is final |
| host `~/.tinyshed/agent.log` | agent and watchdog diagnostics |
| `~/.tinyshed/hooks.py`, `hooks.log` | callbacks and their output |

Nothing is ever deleted; payloads and finished logs are zstd-compressed.

## 10. Troubleshooting

- **Host shows `down`** — the error column is ssh's own message; try `ssh me@host true`.
- **Job stuck `pending`** — it has no `-H` and no `tshed serve`/TUI is running, or no host has enough
  idle cores, or its host is down.
- **Job stuck `queued`** — the host is busy, or a higher-priority job that doesn't fit yet is ahead.
- **`command not found` in the log** — non-login shell; use absolute paths or `bash -lc`.
- **Install fails with "zstd is required"** — install the `zstd` package on that host.
- **`A`/`O` used ssh instead of mosh** — the host has no `mosh-server`, or UDP 60000-61000 doesn't get
  through. ufw: `sudo ufw allow from 192.168.0.0/24 to any port 60000:61000 proto udp`.
- **"unable to open database file"** in an old dashboard — upgrade and restart it (fixed in 0.2).
- **Agent died** — any `tshed ls` restarts it; look at `agent.log` on the host for why.
