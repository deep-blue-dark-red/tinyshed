---
name: tshed
description: Run long jobs on the user's remote hosts with tshed - priority queue, expected runtime and 2x timeout, progress checkpoints with stall detection, memory limit, retries, captured logs; ships a git snapshot of local code (+ files) to the host and pulls results back into local folders. Use when asked to queue, schedule or run something remotely or on another machine, run a repo/script on a GPU or big host, monitor, pause, cancel, debug a stuck or failed job, search job logs, fetch results, estimate how long a job takes, or check which hosts have free cores/memory/GPUs.
---

# tshed

CLI: `tshed` (on PATH: a symlink to `tshed.py` of the tshed repo). Run it from this machine (the
server); it reaches hosts over ssh itself. Never run bare `tshed`, `tshed tui` or `tshed logs -f`:
those are interactive.

## Requirements for every job you enqueue

1. **A name**: `-n NAME`, 1-18 characters, no spaces, short and descriptive (`-n bert-ft-lr3`).
2. **The expected total runtime in seconds**: `-x SECONDS` (e.g. `-x 5400` for 1.5 h). Estimate it
   from earlier runs of the same name (`tshed stats NAME --json`: `median`, `p90`), a small trial run,
   or the input size. The timeout defaults to twice this; pass `-t` only with a reason.
3. **Progress markers in the script**: report a checkpoint after each unit of work of the main loop,
   as `DONE/TOTAL message` (or `PCT% message`): it gives the ETA. With `-x`, a job that goes a quarter
   of `-x` (at least 20 min) without a checkpoint or any output is killed as `stalled`.
   ```sh
   n=${#files[@]}; i=0
   for f in "${files[@]}"; do
     process "$f"
     tshed progress "$((++i))/$n" "$f"     # no-op outside tshed; ~0.1 s per call
   done
   # tight loops (many iterations per second): write the file directly, no python startup
   printf '%d/%d %s\n' "$i" "$n" "$f" > "$TINYSHED_PROGRESS"
   ```
   ```python
   import os
   def progress(done, total, msg=""):  # python jobs: same file, no-op outside tshed
       if p := os.environ.get("TINYSHED_PROGRESS"):
           with open(p, "w") as f: f.write(f"{done}/{total} {msg}\n")
   ```
   Throughput: add a cumulative counter, and tshed shows its rate (last 60 s of running time) and average,
   with paused time left out (`ls` Rate column; `ls --json`: `cnt`, `cnt_unit`, `rate`, `rate_avg` per second):
   ```sh
   tshed progress "$i/$n" --count "$tokens" --unit tok     # or --unit flop / sample; --count alone is fine
   printf '%s tok\n' "$tokens" > "$TINYSHED_COUNT"        # without python
   ```
   Never checkpoint (or print) from a background `while sleep` loop: that keeps a hung job alive. Output to
   stdout/stderr counts as a checkpoint too, so a command that prints as it goes needs no instrumenting.

## Template

```sh
cd ~/proj/train                                   # local git repo with the code (edits need not be committed)
tshed stats train-lr3 --json                      # earlier runtimes, if any -> pick -x
tshed ls >/dev/null; tshed hosts --json           # where is there room? (hosts shows the last sync; ls refreshes)
tshed submit -n train-lr3 -H gpu1 -c 8 -m 32G -x 5400 \
    --git --push ~/data/imgs:data --pull out:~/results/{name}/{id} \
    -- python train.py --lr 3e-4                  # prints: ID STATE HOST
tshed wait -t 10m ID                              # exit 0 done, 1 failed, 2 still running after -t
# done -> "ID done pulled out → /Users/…/results/train-lr3/ID"; read results there
```

Parse the ID as the first word of `submit` output. IDs may be unique prefixes, or a job name (an
unfinished job of that name wins).

## Code and results

- Code that lives in a local git repo: submit with `--git` from inside it; never assume the host has
  a checkout. The job runs on an exact snapshot (commits + uncommitted + untracked-not-ignored files),
  in its own checkout, in the subdirectory you submitted from. Ignored files (data, venvs) are not
  shipped: `--push` them. Untracked files over 100 MB in total stop the submit.
- Name every output you need with `--pull SRC:DEST` (SRC relative to the job's working directory,
  DEST a local folder; `{name} {id} {host} {state}`). Results are pulled when the job ends (also on
  failure, not on cancel), by `tshed wait` before it returns, and by `serve`/the dashboard. Each DEST
  gets `tshed-ID.json` (job, host, state, rc, command, times, git snapshot).
- **After the pull the job's work dir on the host is deleted.** Anything not in `--pull` is gone;
  use `--keep-work` only when someone must inspect the host afterwards.
- `tshed fetch ID [SRC...] [--to DIR]` copies results now, also from a running job (a snapshot; the
  final `--pull` still happens when it ends).
- What code did a job run? `tshed checkout ID --diff` (only its uncommitted changes) or
  `tshed checkout ID DIR` (the whole tree), from the server's snapshot store; never look on the host.
- With `-H`, a staging failure aborts the submit: nothing is queued; fix and resubmit.

## Commands

```sh
tshed hosts [--json]          # up/down, load, CPU%, idle cores, memory, job RAM used/reserved, GPUs (NVIDIA or Apple Silicon: -g works on Macs), freq
tshed submit -n NAME -x SECONDS [flags] -- CMD
tshed wait ID... [-t 2h]      # blocks; prints "ID STATE [pulled …]"; exit 0 all done, 1 any failed, 2 timeout
tshed show ID                 # state, limits, rc, times, progress + ETA, code/push/pull status, last 2 kB of output
tshed logs ID [-n BYTES]      # tail of stdout+stderr (default 20000 bytes)
tshed ls [-a] --json [--mine] # one JSON object per job (-a: finished too; --mine: yours only); see fields below
tshed owner [TEXT]            # your owner id (clau-PROJECT-SESSION); with TEXT: whose jobs, from where
tshed overview [-n N] [-a]    # one-screen snapshot: hosts + active jobs
tshed where ID [--json]       # running job: process tree, each bash script's line, python stacks (py-spy)
tshed grep PATTERN [ID...] [-i] [-l] [--name N] [--state error] [--since 2d] [-m N]   # search logs on all hosts
tshed stats [NAME...] [--since 30d] [--json]   # per name: runs, done, failed, median/p90/max runtime, latest -x
tshed fetch ID [SRC...] [--to DIR]
tshed checkout ID [DIR] | --diff [--stat]
tshed pause ID... / tshed resume ID...   # SIGSTOP + release cores / continue once cores are free
tshed stall ID... --off / --on            # disable/restore stall-kill, even on a running job
tshed cancel [-f] ID...        # -f: declare it cancelled now, without its (down) host; it still hears it when back
tshed prio ID N
tshed edit ID [-p N] [-H HOST|any] [--force]   # waiting jobs only: re-prioritise, move, start now
tshed claim ID [-c N] [-m MEM] [-g G] [--vram V]  # more/fewer cores, RAM, GPU share, VRAM; running jobs too; auto-fit off
tshed rebalance [HOST] [CANDIDATE...] [-n] [--json]   # move queued jobs off HOST to candidates to reduce completion time
tshed reallocate [HOST...] [--queued] [--down-after DUR] [-n] [--json]   # move waiting jobs off down hosts to live hosts
tshed config [--host HOST]    # show config.json (cores, name, home, gpus, mem, slack, smt=spread|pair; server defaults: auto_reallocate=true, down_after=600, reallocate_queued=true)
                              # smt=pair: jobs get both threads of a core first, in one L3 group (0-7,16-23 on the 9955HX); dashboard key L toggles it and re-pins running jobs live
tshed score                   # hosts' CPU/GPU scores: the order host-less jobs try them in
```

`ls --json` fields: `id name host state prio attempt rc cmd created started ended timeout expect
stall cpus mem_mb gpus vram_mb adjust cores gpu mem_claim peak_mb paused_s stage owner parents why`;
running jobs add `cpu_pct` (% of their `-c` cores), `gpu_pct` (GPU jobs: utilization in % of their GPU share; 80 = 20%
busy on `-g 0.25`, over 100 = using more than claimed; on Apple Silicon hosts every job, without `-g` in % of the
whole GPU) and `rss_mb`; `progress` (last checkpoint),
`beat`, `done` (0-1), `eta` (seconds left); `ran` (run time of this attempt, pauses excluded) or
`wait` (time waiting so far).

## submit flags

| flag | meaning |
|---|---|
| `-n NAME` | **required**: 1-18 characters, no spaces |
| `-x 5400` | **required**: expected runtime (seconds, or `s m h d`); `-t` defaults to 2 × this |
| `-H HOST` | pin to a host. Without it the server places the job on the best-scoring live host with room for it (`tshed score`: GPU score for `-g` jobs, CPU score otherwise), else the next, at the next sync (`wait`, `ls`, …); pin when the job needs a specific data location or machine |
| `-p N` | priority, higher first (default 0) |
| `-c N` | cores, pinned with taskset (default 1) |
| `-m 8G` | RAM to claim (the job waits until it is free) and RSS limit for the process tree → state `oom` |
| `-g N` · `--vram 6G` | GPUs to claim: a share of one (`0.25`, others may share the GPU) or a whole number (`1`, `2`); `--vram` per GPU (default: the same share of its memory). The job gets `CUDA_VISIBLE_DEVICES`. A queued job at the front that waits for GPUs keeps every job behind it off the GPUs |
| `--no-adjust` | keep claims as submitted. By default, after 2 min the host shrinks cores, RAM, GPU share and VRAM claims to peak use / 0.8 (memory claims grow back with use, up to the submitted amount; `-m` stays the kill limit) |
| `-t 12h` | runtime limit per attempt → state `timeout` |
| `--stall DUR` | killed as `stalled` after DUR without a checkpoint or any output, counted from start; `0` = off. Default with `-x`: a quarter of it, at least 20 min; without `-x`: none |
| `--after ID[,ID…]` | `held` until all these jobs ended `done`; a parent that fails for good or is cancelled cancels it (and its own dependents). Parents on other hosts are fine; their files are not shared |
| `-r N` | retries with doubling backoff; `--retry-on error,lost` (default) may add `timeout,oom,stalled` |
| `--git [PATH]` | run on a snapshot of the repo at PATH (default `.`), see Code and results |
| `--push SRC[:DEST]` | copy a local file/folder into the job's working directory first (repeatable) |
| `--pull SRC[:DEST]` | copy SRC into local folder DEST when the job ends (repeatable; default DEST `results/{name}/{id}`; `--pull-on STATES`) |
| `--keep-work` | keep the job's work dir on the host after it ends |
| `--trace-lines` | record every bash process's exact line, function and command for `tshed where` (~0.1 ms per bash command) |
| `-C DIR` | working directory on the host (default `~`; with `--git`/`--push`: relative to the repo root / work dir) |
| `-e K=V` | env var, repeatable |

CMD runs on the host as `bash -c` with a non-login environment: paths are the **host's** (with
`--git`, relative paths inside the repo work); use `bash -lc '…'` when conda/modules are needed.
Quote CMD as one argument if it contains shell syntax: `-- 'make 2>&1 | tail'`. Inside the job,
`tshed` on PATH is the host's own copy (for `tshed progress`), and `TINYSHED_JOB`, `TINYSHED_ATTEMPT`,
`TINYSHED_CORES`, `TINYSHED_PROGRESS`, `TINYSHED_COUNT` are set.

## States

`held` (`--after`: parents not all done) → `pending` (not on a host yet: unplaced, or being staged) → `queued` → `running` (⇄ `paused`) → `done` |
`error` | `timeout` | `oom` | `stalled` | `lost` | `cancelled`. `stalled` = no checkpoint or output within the
stall limit; `lost` = the watchdog died (e.g. host reboot). A host at capacity runs strictly by priority, so a
queued job may wait behind a larger one. In `ls`, a waiting job's Time is in brackets: `(5m 00s)`.

## When a job fails or looks stuck

1. `tshed show ID`: end state, rc, last checkpoint, staging/pull errors, end of the log.
2. Failed: `tshed logs ID` for more output; `tshed grep -i 'error|traceback' --name NAME --since 7d`
   to see whether earlier runs failed the same way; `tshed stats NAME` for the failure rate.
3. Running but no progress and a quiet log: `tshed where ID` before anything else. It shows which
   process runs, the line each bash script is on (`at FILE:N` = where the current command ends; inside a
   loop that is the loop's last line; `traced` lines, from `--trace-lines`, are exact) and python stacks
   when py-spy is on the host. Report it; do not cancel unless asked.
4. Code question ("what did it run?"): `tshed checkout ID --diff`.

## Rules

- The queue is shared with the user and other agents (`tshed ls` shows their jobs too). Every job
  records its owner, detected from your session (`clau-PROJECT-SESSION`): `tshed ls --mine` lists
  yours, the `owner` field in `--json` says whose a job is. Do not pass `--owner` unless asked. Do not
  cancel, pause, toggle the stall kill, re-prioritise or edit (`prio`/`edit`, including `--force`) jobs you did not submit,
  and do not `tshed install`/`uninstall`, `tshed config --edit`, or edit `~/.tinyshed/hooks.py`, unless asked.
- For jobs longer than a few minutes, do not block on `tshed wait` without `-t`; report the ID and
  stop, or wait with a timeout and check back. Results are pulled by whichever `wait` sees the job end.
- `tshed hosts` shows `down` + the ssh error for unreachable hosts, as of the last sync (`seen` in
  `--json`); it never contacts hosts itself, `tshed ls` does. Jobs already on a host keep
  running while it is unreachable; state and logs catch up on reconnect. `pause`/`resume`/`prio`/`stall` need
  the host reachable.
- No hosts listed → nothing is installed yet; ask the user which hosts to use.
