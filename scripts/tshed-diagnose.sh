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

hostline() { ts hosts --json 2>/dev/null | jq -c --arg n "$1" 'select(.name==$n)'; }

probe_dest() {  # probe_dest <dest> <sh-script>
  local dest=$1 script=$2 part out=""
  case $dest in
    local|local:*)
      local dir=${dest#local:}; [ "$dest" = local ] && dir=${TINYSHED_HOME:-$HOME/.tinyshed}
      (cd "$dir" 2>/dev/null && printf '%s\n' "$script" | sh -s) 2>&1
      ;;
    *)
      IFS=, read -ra parts <<<"$dest"
      for part in "${parts[@]}"; do
        out=$(printf '%s\n' "$script" | ssh -o ConnectTimeout=5 -o BatchMode=yes "$part" sh -s 2>&1) && { printf '%s\n' "$out"; return 0; }
      done
      printf '%s\n' "$out"; return 1
      ;;
  esac
}

case $mode in
down)
  h=$(hostline "$target")
  [ -n "$h" ] || { echo "no host named $target"; exit 1; }
  echo "== host $target =="
  jq -r '"up: \(.up)  seen: \(if (.seen // 0) > 0 then ((.seen|floor)|todate) else "never" end)  agent: \(.agent // "?")  dest: \(.dest)"' <<<"$h"
  jq -r '"last error: \(.err // "none")"' <<<"$h"
  dest=$(jq -r .dest <<<"$h")
  H2 "direct ssh probe (bypasses tshed)"
  if probe_dest "$dest" 'echo alive; uptime; df -h / ~ 2>/dev/null | tail -2'; then
    echo "SUGGESTION: host answers ssh — tshed agent likely dead, not the machine."
    echo "SUGGESTION: restart the agent: tshed install $target (or ssh ${dest%%,*} 'sh -c \"~/.tinyshed/tinyshed.py agent -d\"')"
  else
    echo "SUGGESTION: ssh also fails — machine/network down. Jobs on it keep running;"
    echo "  their state catches up on reconnect. Running jobs there:"
  fi
  ts ls -a --json 2>/dev/null | jq -r --arg h "$target" 'select(.host==$h and (.state=="running" or .state=="queued" or .state=="pending")) | "\(.id) \(.name) \(.state) owner:\(.owner)"'
  ;;
job)
  H2 "tshed show $target"
  ts show "$target" 2>&1
  jobs=$(ts ls -a --json 2>/dev/null)
  match=$(jq -sc --arg i "$target" '
    ([.[] | select(.id == $i)]) as $exact |
    if ($exact | length) > 0 then $exact[0]
    else
      ([.[] | select(.name == $i)]) as $named |
      if ($named | length) > 0 then
        ([ $named[] | select(.state | IN("done","cancelled","error","timeout","oom","stalled","lost") | not) ][0] // $named[0])
      else ([.[] | select(.id | startswith($i))][0] // null) end
    end
  ' <<<"$jobs")
  state=$(jq -r '.state // empty' <<<"$match")
  [ "$state" = running ] && { H2 "where (process tree / stacks)"; ts where "$target" 2>&1; }
  name=$(jq -r '.name // empty' <<<"$match")
  if [ -n "$name" ]; then
    H2 "stats $name"; ts stats "$name" 2>&1
    H2 "matching errors (last 7d)"; { ts grep -i 'error|traceback|exception' --name "$name" --since 7d -m 5 2>&1 || true; } | { head -40; cat >/dev/null; }
  fi
  echo "SUGGESTION: if rc!=0 with a clear error in the log, fix and resubmit; if paused/stalled, see 'where' above."
  ;;
name)
  H2 "stats $target"; ts stats "$target" 2>&1
  H2 "recent runs"; ts ls -a --json 2>/dev/null | jq -r --arg n "$target" 'select(.name==$n) | "\(.id) \(.state) rc:\(.rc // "-") ran:\((.ran // 0)|floor)s attempt:\(.attempt) \(.cmd)"' | { head -15; cat >/dev/null; }
  H2 "matching errors (last 7d)"; { ts grep -i 'error|traceback|exception' --name "$target" --since 7d -m 5 2>&1 || true; } | { head -40; cat >/dev/null; }
  ;;
host)
  h=$(hostline "$target")
  [ -n "$h" ] || { echo "no host named $target"; exit 1; }
  echo "== host $target =="
  jq -r '"up:\(.up) cores:\(.cores // "-") free:\(.free // "-") load:\(if .load != null then (.load|floor) else "-" end) cpu%:\(.cpu_pct // "-") mem_avail:\(if .mem_avail_mb != null then (.mem_avail_mb|floor) else "-" end)/\(if .mem_total_mb != null then (.mem_total_mb|floor) else "-" end)MB disk_free:\(.disk_free_gb // "-")GB"' <<<"$h"
  jq -r '"battery: \(.battery // {"on_battery":false}|tostring)  warnings: \(.warnings // [])"' <<<"$h"
  H2 "running jobs on $target"
  ts ls -a --json 2>/dev/null | jq -r --arg h "$target" 'select(.host==$h and .state=="running") | "\(.id) \(.name) cpu%:\(.cpu_pct // "-") rss:\(.rss_mb // "-")MB prog:\(.progress // "-") eta:\(if .eta != null then "\(.eta|floor)s" else "-" end)"'
  echo "SUGGESTION: load >> cores or mem_avail low -> pause least-priority jobs or move queued ones (scripts/tshed-act.sh)."
  ;;
*) sed -n '2,9p' "$0" >&2; exit 2 ;;
esac
