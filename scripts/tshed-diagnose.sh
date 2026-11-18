#!/usr/bin/env bash
# tshed-diagnose — deep dive into one anomaly tshed reports. Read-only.
# Made for a context-free agent: each mode prints findings, then SUGGESTIONs.
#
# Usage: tshed-diagnose.sh <mode> <target>
#   down  HOST   why is a host unreachable: ssh error, direct ssh probe, jobs stuck on it
#   job   ID     one job: show, log tail, python/proc state if running, error history of its name
#   name  NAME   a job name: stats, recent runs and failures, matching errors across hosts
#   host  HOST   load, memory, disk, battery, warnings, running jobs with CPU%/RSS
set -uo pipefail
if [ -x ./tshed.py ]; then ts() { ./tshed.py "$@"; }
elif command -v tshed >/dev/null; then ts() { tshed "$@"; }
else echo "tshed-diagnose: tshed not found" >&2; exit 2; fi
command -v jq >/dev/null || { echo "tshed-diagnose: jq not found" >&2; exit 2; }
case ${1-} in -h|--help) sed -n '2,9p' "$0"; exit 0 ;; esac
[ $# -eq 2 ] || { sed -n '2,9p' "$0" >&2; exit 2; }
mode=$1; target=$2
H2() { echo; echo "== $* =="; }

hostline() { ts hosts --json 2>/dev/null | jq -c "select(.name==\"$1\")"; }

case $mode in
down)
  h=$(hostline "$target")
  [ -n "$h" ] || { echo "no host named $target"; exit 1; }
  echo "== host $target =="
  jq -r '"up: \(.up)  seen: \((.seen|floor)|todate)  agent: \(.agent // "?")  dest: \(.dest)"' <<<"$h"
  jq -r '"last error: \(.err // "none")"' <<<"$h"
  dest=$(jq -r .dest <<<"$h")
  H2 "direct ssh probe (bypasses tshed)"
  if ssh -o ConnectTimeout=5 -o BatchMode=yes "$dest" 'echo alive; uptime; df -h / ~ 2>/dev/null | tail -2' 2>&1; then
    echo "SUGGESTION: host answers ssh — tshed agent likely dead, not the machine."
    echo "SUGGESTION: restart the agent: ssh $dest 'nohup ~/.tinyshed/tinyshed.py serve &' or tshed install $target"
  else
    echo "SUGGESTION: ssh also fails — machine/network down. Jobs on it keep running;"
    echo "  their state catches up on reconnect. Running jobs there:"
  fi
  ts ls -a --json 2>/dev/null | jq -r --arg h "$target" 'select(.host==$h and (.state=="running" or .state=="queued" or .state=="pending")) | "\(.id) \(.name) \(.state) owner:\(.owner)"'
  ;;
job)
  H2 "tshed show $target"
  ts show "$target" 2>&1
  state=$(ts ls -a --json 2>/dev/null | jq -r --arg i "$target" 'select(.id==$i or (.id|startswith($i)) or .name==$i) | .state' | head -1)
  [ "$state" = running ] && { H2 "where (process tree / stacks)"; ts where "$target" 2>&1; }
  name=$(ts ls -a --json 2>/dev/null | jq -r --arg i "$target" 'select(.id==$i or (.id|startswith($i)) or .name==$i) | .name' | head -1)
  if [ -n "$name" ] && [ "$name" != null ]; then
    H2 "stats $name"; ts stats "$name" 2>&1
    H2 "matching errors (last 7d)"; ts grep -i 'error|traceback|exception' --name "$name" --since 7d -m 5 2>&1 | head -40
  fi
  echo "SUGGESTION: if rc!=0 with a clear error in the log, fix and resubmit; if paused/stalled, see 'where' above."
  ;;
name)
  H2 "stats $target"; ts stats "$target" 2>&1
  H2 "recent runs"; ts ls -a --json 2>/dev/null | jq -r --arg n "$target" 'select(.name==$n) | "\(.id) \(.state) rc:\(.rc // "-") ran:\((.ran // 0)|floor)s attempt:\(.attempt) \(.cmd)"' | head -15
  H2 "matching errors (last 7d)"; ts grep -i 'error|traceback|exception' --name "$target" --since 7d -m 5 2>&1 | head -40
  ;;
host)
  h=$(hostline "$target")
  [ -n "$h" ] || { echo "no host named $target"; exit 1; }
  echo "== host $target =="
  jq -r '"up:\(.up) cores:\(.cores) free:\(.free) load:\(.load|floor) cpu%:\(.cpu_pct) mem_avail:\(.mem_avail_mb|floor)/\(.mem_total_mb|floor)MB disk_free:\(.disk_free_gb)GB"' <<<"$h"
  jq -r '"battery: \(.battery // {"on_battery":false}|tostring)  warnings: \(.warnings)"' <<<"$h"
  H2 "running jobs on $target"
  ts ls -a --json 2>/dev/null | jq -r --arg h "$target" 'select(.host==$h and .state=="running") | "\(.id) \(.name) cpu%:\(.cpu_pct // "-") rss:\(.rss_mb // "-")MB prog:\(.progress // "-") eta:\((.eta // 0)|floor)s"'
  echo "SUGGESTION: load >> cores or mem_avail low -> pause least-priority jobs or move queued ones (tshed-act.sh)."
  ;;
*) sed -n '2,9p' "$0" >&2; exit 2 ;;
esac
