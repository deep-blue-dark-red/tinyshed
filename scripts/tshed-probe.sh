#!/usr/bin/env bash
# tshed-probe — reach a tshed host directly over ssh (bypassing tshed) and report
# why it is misbehaving: reachability, load, memory, disk, battery, agent alive.
# Read-only on the host. Works when `tshed hosts` shows it stale or down.
#
# Usage: tshed-probe.sh HOST... [--ssh SECS]
# Output: one section per host, each line "key: value"; ends with SUGGESTIONs.
set -uo pipefail
if [ -x ./tshed.py ]; then ts() { ./tshed.py "$@"; }
elif command -v tshed >/dev/null; then ts() { tshed "$@"; }
else echo "tshed-probe: tshed not found" >&2; exit 2; fi
command -v jq >/dev/null || { echo "tshed-probe: jq not found" >&2; exit 2; }
[ $# -ge 1 ] || { sed -n '2,8p' "$0"; exit 0; }

TMO=8; hosts=()
while [ $# -gt 0 ]; do
  case $1 in
    --ssh) [ $# -ge 2 ] || { echo "tshed-probe: --ssh needs a value" >&2; exit 2; }; TMO=$2; shift 2 ;;
    -h|--help) sed -n '2,8p' "$0"; exit 0 ;;
    -*) echo "tshed-probe: unknown option: $1" >&2; exit 2 ;;
    *) hosts+=("$1"); shift ;;
  esac
done
[ "${#hosts[@]}" -gt 0 ] || { sed -n '2,8p' "$0" >&2; exit 2; }

# dest may be a comma-separated alias list (host.local,alias) — try each part
probe() {  # probe <dest> <script> -> runs the script on the host via sh -s (fish-safe, no argv self-match)
  local part out=""
  case $1 in
    local|local:*)
      local dir=${1#local:}; [ "$1" = local ] && dir=${TINYSHED_HOME:-$HOME/.tinyshed}
      (cd "$dir" && printf '%s\n' "$2" | sh -s)
      ;;
    *)
      IFS=, read -ra parts <<<"$1"
      for part in "${parts[@]}"; do
        out=$(printf '%s\n' "$2" | ssh -o ConnectTimeout="$TMO" -o BatchMode=yes "$part" sh -s 2>&1) && { printf '%s\n' "$out"; return 0; }
      done
      printf '%s\n' "$out"; return 1 ;;
  esac
}

rc=0
for h in "${hosts[@]}"; do
  dest=$(ts hosts --json 2>/dev/null | jq -r --arg n "$h" 'select(.name==$n) | .dest' | head -1)
  if [ -z "$dest" ] || [ "$dest" = null ]; then
    case $h in
      *@*|local|local:*) dest=$h ;;
      *) echo "== $h (unknown dest) =="; echo "not registered in tshed; pass user@host or local:DIR manually"; rc=1; continue ;;
    esac
  fi
  echo "== $h ($dest) =="
  if ! out=$(probe "$dest" '
    echo "uptime: $(uptime 2>/dev/null)"
    echo "disk: $(df -h . 2>/dev/null | tail -1)"
    echo "mem-linux: $(free -m 2>/dev/null | sed -n 2p)"
    echo "mem-mac: $(vm_stat 2>/dev/null | head -2 | tail -1)"
    pmset -g batt 2>/dev/null | tail -1 | sed "s/^/battery-mac: /"
    cat /sys/class/power_supply/BAT*/capacity /sys/class/power_supply/BAT*/status 2>/dev/null | tr "\n" " " | sed "s/^/battery-linux: /"; echo
    pgrep -f "tinyshed\.py[[:space:]]+agent" >/dev/null 2>&1 && echo "agent: running" || echo "agent: NOT RUNNING"
  ' 2>&1); then
    echo "probe failed: $(head -1 <<<"$out")"
    [ "${dest#local:}" != "$dest" ] || [ "$dest" = local ] || echo "SUGGESTION: machine/network down or ssh key missing — jobs on it keep running."
    rc=1; continue
  fi
  echo "$out"
  grep -q "agent: NOT RUNNING" <<<"$out" && \
    echo "SUGGESTION: agent dead but machine up: tshed install $h (reinstalls + restarts the agent)"
  grep -qiE "^battery-(mac|linux):.*discharg" <<<"$out" && \
    echo "SUGGESTION: on battery and draining: scripts/tshed-act.sh --all pause-host $h"
done
exit $rc
