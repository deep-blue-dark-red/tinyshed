#!/usr/bin/env bash
# tshed-act — safe interventions on the tshed fleet. Every mutation prints the
# tshed command it runs, is logged to $TINYSHED_HOME/tshed-act.log, and refuses to
# touch jobs owned by others unless --all is given. --dry prints without doing.
#
# Usage: tshed-act.sh [--dry] [--all] <action> <args...>
#   pause-host HOST   pause every running job on HOST (cores return to the queue)
#   resume-host HOST  resume paused jobs on HOST
#   move ID HOST      re-pin a waiting job to another host (tshed edit -H)
#   force ID          start a waiting job now (tshed edit --force)
#   prio ID N         change a waiting job's priority
#   cancel ID         cancel a job
#   resubmit ID       queue a fresh copy of an ended job (same name/cores/mem/cmd)
#
# --all also touches jobs owned by others (default: only your own, plus a note
# about what was skipped). Exit 0 done, 1 nothing to do / refused, 2 usage.
set -uo pipefail
if [ -x ./tshed.py ]; then ts() { ./tshed.py "$@"; }
elif command -v tshed >/dev/null; then ts() { tshed "$@"; }
else echo "tshed-act: tshed not found" >&2; exit 2; fi
command -v jq >/dev/null || { echo "tshed-act: jq not found" >&2; exit 2; }

DRY=0; ALL=0
while [ $# -gt 0 ]; do
  case $1 in
    --dry) DRY=1; shift ;;
    --all) ALL=1; shift ;;
    -h|--help) sed -n '2,16p' "$0"; exit 0 ;;
    *) break ;;
  esac
done
[ $# -ge 2 ] || { sed -n '2,16p' "$0" >&2; exit 2; }
action=$1; arg2=${2-}; arg3=${3-}
me=$(ts owner 2>/dev/null | head -1)
LOG=${TINYSHED_HOME:-$HOME/.tinyshed}/tshed-act.log

act() {  # act <why> <tshed args...>
  local why=$1; shift
  echo "RUN: tshed $*"
  if [ "$DRY" = 1 ]; then echo "  (dry run)"; return 0; fi
  local out rc
  out=$(ts "$@" 2>&1); rc=$?
  [ -n "$out" ] && echo "$out"
  echo "$(date +%FT%T) owner=$me why=$why rc=$rc: tshed $*" >>"$LOG"
  return "$rc"
}
# run over a job list filtered by owner; returns number of jobs acted on
each_job() {  # each_job <jsonl> <why> <tshed-args-template with {} for id>
  local jsonl=$1 why=$2 tmpl=$3 n=0 skipped=0
  while IFS= read -r j; do
    [ -z "$j" ] && continue
    id=$(jq -r .id <<<"$j"); owner=$(jq -r '.owner // "?"' <<<"$j")
    if [ "$ALL" != 1 ] && [ "$owner" != "$me" ]; then
      echo "SKIP $id (owner $owner, not you; use --all)"; skipped=$((skipped+1)); continue
    fi
    act "$why" ${tmpl//\{\}/$id}; n=$((n+1))
  done < <(jq -c . <<<"$jsonl")
  [ "$skipped" -gt 0 ] && echo "NOTE: $skipped foreign job(s) skipped"
  [ "$n" -gt 0 ]
}

case $action in
pause-host|resume-host)
  verb=$([ "$action" = pause-host ] && echo pause || echo resume)
  state=$([ "$action" = pause-host ] && echo running || echo paused)
  jobs=$(ts ls -a --json 2>/dev/null | jq -c --arg h "$arg2" --arg s "$state" 'select(.host==$h and .state==$s)')
  [ -n "$jobs" ] || { echo "nothing to do: no $state jobs on $arg2"; exit 1; }
  each_job "$jobs" "$action $arg2" "$verb {}"
  [ "$action" = pause-host ] && echo "NEXT: when safe again -> tshed-act.sh resume-host $arg2 --all"
  ;;
move)
  [ -n "$arg3" ] || { echo "move needs ID HOST" >&2; exit 2; }
  act "move $arg2 -> $arg3" edit "$arg2" -H "$arg3"
  ;;
force) act "force-start $arg2" edit "$arg2" --force ;;
prio)
  [ -n "$arg3" ] || { echo "prio needs ID N" >&2; exit 2; }
  act "prio $arg2 -> $arg3" prio "$arg2" "$arg3"
  ;;
cancel)
  j=$(ts ls -a --json 2>/dev/null | jq -c --arg i "$arg2" 'select(.id==$i or (.id|startswith($i)) or .name==$i)' | head -1)
  [ -n "$j" ] || { echo "no job $arg2"; exit 1; }
  each_job "$j" "cancel $arg2" "cancel {}"
  ;;
resubmit)
  j=$(ts ls -a --json 2>/dev/null | jq -c --arg i "$arg2" 'select(.id==$i or (.id|startswith($i)) or .name==$i)' | head -1)
  [ -n "$j" ] || { echo "no job $arg2"; exit 1; }
  IFS=$'\t' read -r id name cpus mem expect cmd <<<"$(jq -r '[.id,.name,.cpus,(.mem_mb//0),(.expect//60),.cmd]|@tsv' <<<"$j")"
  flags=(-n "$name" -c "$cpus" -x "${expect%.*}s")
  [ "${mem%.*}" -gt 0 ] 2>/dev/null && flags+=(-m "${mem%.*}M")
  echo "resubmitting $id as: tshed submit ${flags[*]} -- $cmd"
  if [ "$DRY" = 1 ]; then echo "  (dry run)"; exit 0; fi
  ts submit "${flags[@]}" -- "$cmd" \
    && echo "$(date +%FT%T) owner=$me resubmit $id -> new job ok" >>"$LOG" \
    || { echo "$(date +%FT%T) owner=$me resubmit $id FAILED" >>"$LOG"; exit 1; }
  ;;
*) sed -n '2,16p' "$0" >&2; exit 2 ;;
esac
