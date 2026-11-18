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
    --ssh) TMO=$2; shift 2 ;;
    -h|--help) sed -n '2,8p' "$0"; exit 0 ;;
    *) hosts+=("$1"); shift ;;
  esac
done
rc=0
for h in "${hosts[@]}"; do
  dest=$(ts hosts --json 2>/dev/null | jq -r --arg n "$h" 'select(.name==$n) | .dest' | head -1)
  echo "== $h (${dest:-unknown dest}) =="
  if [ -z "$dest" ] || [ "$dest" = null ]; then echo "not registered in tshed; pass user@host manually"; rc=1; continue; fi
  # dest may be a comma-separated alias list (host.local,alias) — try each part
  probe() {  # probe <dest> -> runs the script on the host
    local part out
    case $1 in
      local:*) cd "${1#local:}" && sh -c "$2" ;;
      *)
        IFS=, read -ra parts <<<"$1"
        for part in "${parts[@]}"; do
          out=$(printf '%s' "$2" | ssh -o ConnectTimeout=$TMO -o BatchMode=yes "$part" sh -s 2>&1) && { printf '%s\n' "$out"; return 0; }
        done
        printf '%s\n' "$out"; return 1 ;;
    esac
  }
  if ! out=$(probe "$dest" '
    echo "uptime: $(uptime 2>/dev/null)"
    echo "disk: $(df -h . 2>/dev/null | tail -1)"
    echo "mem-linux: $(free -m 2>/dev/null | sed -n 2p)"
    echo "mem-mac: $(vm_stat 2>/dev/null | head -2 | tail -1)"
    pmset -g batt 2>/dev/null | tail -1 | sed "s/^/battery-mac: /"
    cat /sys/class/power_supply/BAT*/capacity /sys/class/power_supply/BAT*/status 2>/dev/null | tr "\n" " " | sed "s/^/battery-linux: /"; echo
    pgrep -fl "tinyshed.*(agent|serve)" >/dev/null 2>&1 && echo "agent: running" || echo "agent: NOT RUNNING"
  ' 2>&1); then
    echo "probe failed: $(head -1 <<<"$out")"
    [ "${dest#local:}" != "$dest" ] || echo "SUGGESTION: machine/network down or ssh key missing — jobs on it keep running."
    rc=1; continue
  fi
  echo "$out"
  grep -q "agent: NOT RUNNING" <<<"$out" && \
    echo "SUGGESTION: agent dead but machine up: tshed install $h (reinstalls + restarts the agent)"
  grep -qE "([0-9]{2}%|9[0-9]%).*Discharg" <<<"$out" && \
    echo "SUGGESTION: on battery and draining: scripts/tshed-act.sh pause-host $h --all"
done
exit $rc
