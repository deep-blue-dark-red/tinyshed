#!/usr/bin/env bash
# tshed-check — one-shot health verdict for the tshed fleet. Refreshes host state
# (via ls), then prints OK lines and ALERT lines with a ready next command.
# Made for a context-free cron agent: run this first; only read ALERTs.
#
# Usage: tshed-check.sh [--since 1h] [--stale 15m] [--disk 10] [--batt-min 60] [--quiet-ok]
#
# Checks: hosts down/stale, host battery low, host disk low, host warnings,
# recent bad job states (error/oom/stalled/timeout/lost), high failure rate per
# name, running jobs near timeout with little progress, jobs waiting >6h.
# Exit 0 = healthy, 1 = alerts, 2 = could not run.
set -uo pipefail
if [ -x ./tshed.py ]; then ts() { ./tshed.py "$@"; }
elif command -v tshed >/dev/null; then ts() { tshed "$@"; }
else echo "tshed-check: tshed not found (run from the repo, or install the symlink)" >&2; exit 2; fi
command -v jq >/dev/null || { echo "tshed-check: jq not found" >&2; exit 2; }
die() { echo "tshed-check: $*" >&2; exit 2; }

SINCE=1h; STALE=15m; DISK_GB=10; BATT_MIN=60; QUIET=0
while [ $# -gt 0 ]; do
  case $1 in
    --since) SINCE=$2; shift 2 ;;
    --stale) STALE=$2; shift 2 ;;
    --disk) DISK_GB=$2; shift 2 ;;
    --batt-min) BATT_MIN=$2; shift 2 ;;
    --quiet-ok) QUIET=1; shift ;;
    -h|--help) sed -n '2,13p' "$0"; exit 0 ;;
    *) die "unknown option: $1" ;;
  esac
done
secs() { python3 -c "import sys
v=sys.argv[1].strip(); u=(v[-1] if v[-1].isalpha() else 's'); n=float(v.rstrip('smhd'))
print(int(n*{'s':1,'m':60,'h':3600,'d':86400}[u]))" "$1"; }
now=$(date +%s); alerts=0
ALERT() { printf 'ALERT %s %s\n' "$1" "$2"; alerts=$((alerts+1)); }

ts ls -a >/dev/null 2>&1 || die "tshed ls failed (TINYSHED_HOME=${TINYSHED_HOME:-~/.tinyshed})"
hosts=$(ts hosts --json 2>/dev/null) || die "tshed hosts failed"
jobs=$(ts ls -a --json 2>/dev/null) || die "tshed ls failed"

up=0
while IFS= read -r h; do
  name=$(jq -r .name <<<"$h"); isup=$(jq -r .up <<<"$h")
  err=$(jq -r '.err // empty' <<<"$h"); age=$(( now - $(jq -r '.seen|floor' <<<"$h") ))
  nrun=$(jq -src --arg h "$name" 'map(select(.host==$h and .state=="running"))|length' <<<"$jobs")
  if [ "$isup" != true ] || [ -n "$err" ]; then
    [ "$isup" = true ] && up=$((up+1))
    ALERT "host-down" "$name unreachable (${age}s ago): $err — $nrun running job(s) affected -> tshed-diagnose.sh down $name"
  elif [ "$age" -gt "$(secs "$STALE")" ]; then
    up=$((up+1)); ALERT "host-stale" "$name last seen ${age}s ago (>$STALE) but marked up -> scripts/tshed-probe.sh $name"
  else
    up=$((up+1))
  fi
  bat=$(jq -c 'select(.battery.on_battery) | .battery' <<<"$h")
  if [ -n "$bat" ]; then
    eta=$(jq -r '.eta_min // 999999 | floor' <<<"$bat"); pct=$(jq -r '.pct // 100 | floor' <<<"$bat")
    if [ "$eta" -lt "$BATT_MIN" ] || [ "$pct" -lt 25 ]; then
      ALERT "host-battery" "$name on battery ${pct}% (~${eta}min left), $nrun running job(s) -> scripts/tshed-act.sh pause-host $name --all"
    fi
  fi
  dgb=$(jq -r '.disk_free_gb // 999999 | floor' <<<"$h")
  [ "$dgb" -lt "$DISK_GB" ] && ALERT "host-disk" "$name only ${dgb}GB free (<${DISK_GB}GB) -> scripts/tshed-probe.sh $name"
  while IFS= read -r w; do [ -n "$w" ] && ALERT "host-warning" "$name: $w"; done \
    < <(jq -r '.warnings[]? // empty' <<<"$h")
done < <(jq -c . <<<"$hosts")

since_s=$(secs "$SINCE")
while IFS= read -r j; do
  ALERT "job-bad" "$(jq -r '"\(.id) \(.name) on \(.host) -> \(.state) (rc:\(.rc)): \(.cmd) — diagnose: scripts/tshed-diagnose.sh job \(.id)"' <<<"$j")"
done < <(jq -c --argjson since "$since_s" --argjson now "$now" \
  'select((.ended // 0) > $now - $since and (.state|IN("error","oom","stalled","timeout","lost")))' <<<"$jobs")

while IFS=$'\t' read -r name runs failed; do
  ALERT "fail-rate" "$name failed $failed/$runs runs in $SINCE -> scripts/tshed-diagnose.sh name $name"
done < <(ts stats --json --since "$SINCE" 2>/dev/null | jq -r 'select(.runs>=3 and .fail_pct>=50) | [.name,.runs,.failed] | @tsv')

while IFS= read -r j; do
  id=$(jq -r .id <<<"$j")
  ran=$(jq -r '.ran // 0 | floor' <<<"$j"); tmo=$(jq -r '.timeout // 0 | floor' <<<"$j")
  pct=$(jq -r '(.done // 0)*100 | floor' <<<"$j")
  if [ "$tmo" -gt 0 ] && [ "$ran" -gt $(( tmo * 70 / 100 )) ] && [ "$pct" -lt 50 ]; then
    ALERT "job-slow" "$id $(jq -r .name <<<"$j"): ran ${ran}s of timeout ${tmo}s, only ${pct}% done -> scripts/tshed-diagnose.sh job $id"
  fi
done < <(jq -c 'select(.state=="running")' <<<"$jobs")

while IFS= read -r j; do
  id=$(jq -r .id <<<"$j"); waited=$(( now - $(jq -r '.created|floor' <<<"$j") ))
  [ "$waited" -gt 21600 ] && ALERT "job-waiting" "$id $(jq -r .name <<<"$j") waiting ${waited}s -> scripts/tshed-diagnose.sh job $id"
done < <(jq -c 'select(.state=="pending" or .state=="queued")' <<<"$jobs")

if [ "$alerts" -eq 0 ]; then
  [ "$QUIET" = 0 ] && echo "OK: $up hosts up, $(jq -sc 'map(select(.state=="running"))|length' <<<"$jobs") running, $(jq -sc 'map(select(.state=="pending" or .state=="queued"))|length' <<<"$jobs") waiting; no alerts in last $SINCE"
  exit 0
fi
echo "---- $alerts alert(s)"
exit 1
