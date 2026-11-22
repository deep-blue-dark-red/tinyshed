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

DRY=0; ALL=0; pos=()
while [ $# -gt 0 ]; do
  case $1 in
    --dry) DRY=1; shift ;;
    --all) ALL=1; shift ;;
    -h|--help) sed -n '2,16p' "$0"; exit 0 ;;
    --) shift; while [ $# -gt 0 ]; do pos+=("$1"); shift; done ;;
    -*) echo "tshed-act: unknown option: $1" >&2; exit 2 ;;
    *) pos+=("$1"); shift ;;
  esac
done
[ "${#pos[@]}" -ge 2 ] || { sed -n '2,16p' "$0" >&2; exit 2; }
action=${pos[0]}; arg2=${pos[1]}; arg3=${pos[2]-}
me=$(ts owner 2>/dev/null | head -1)
LOG=${TINYSHED_HOME:-$HOME/.tinyshed}/tshed-act.log

act() {  # act <why> <tshed args...>
  local why=$1; shift
  echo "RUN: tshed $*"
  if [ "$DRY" = 1 ]; then echo "  (dry run)"; return 0; fi
  local out rc
  out=$(ts "$@" 2>&1); rc=$?
  [ -n "$out" ] && echo "$out"
  mkdir -p "$(dirname "$LOG")" 2>/dev/null
  echo "$(date +%FT%T) owner=$me why=$why rc=$rc: tshed $*" >>"$LOG" 2>/dev/null || true
  return "$rc"
}

find_job() {  # find_job <ref> -> one JSON job object, matching tshed's resolve precedence
  local ref=$1 all matches
  all=$(ts ls -a --json 2>/dev/null) || return 1
  matches=$(jq -sc --arg i "$ref" '
    ([.[] | select(.id == $i)]) as $exact |
    if ($exact | length) > 0 then $exact
    else
      ([.[] | select(.name == $i)]) as $named |
      if ($named | length) > 0 then
        ([ $named[] | select(.state | IN("done","cancelled","error","timeout","oom","stalled","lost") | not) ]) as $active |
        if ($active | length) > 0 then $active else $named end
      else
        [.[] | select(.id | startswith($i))]
      end
    end
  ' <<<"$all")
  local count
  count=$(jq -r 'length' <<<"$matches")
  if [ "$count" -eq 0 ]; then
    echo "no job $ref" >&2; return 1
  elif [ "$count" -gt 1 ]; then
    echo "ambiguous job $ref ($(jq -r 'map(.id)|join(" ")' <<<"$matches")); use an id" >&2; return 1
  fi
  jq -c '.[0]' <<<"$matches"
}

check_owner() {  # check_owner <job json>
  local id owner
  id=$(jq -r .id <<<"$1"); owner=$(jq -r '.owner // "?"' <<<"$1")
  if [ "$ALL" != 1 ] && [ "$owner" != "$me" ]; then
    echo "SKIP $id (owner $owner, not you; use --all)"
    return 1
  fi
  return 0
}

# run over a job list filtered by owner; returns 0 iff >=1 job succeeded and none failed
each_job() {  # each_job <jsonl> <why> <tshed args... with {} for id>
  local jsonl=$1 why=$2; shift 2
  local n=0 skipped=0 fail=0 id arg args
  while IFS= read -r j; do
    [ -z "$j" ] && continue
    id=$(jq -r .id <<<"$j")
    if ! check_owner "$j"; then
      skipped=$((skipped+1)); continue
    fi
    args=()
    for arg in "$@"; do
      if [ "$arg" = "{}" ]; then args+=("$id"); else args+=("$arg"); fi
    done
    if act "$why" "${args[@]}"; then n=$((n+1)); else fail=$((fail+1)); fi
  done < <(jq -c . <<<"$jsonl")
  [ "$skipped" -gt 0 ] && echo "NOTE: $skipped foreign job(s) skipped"
  [ "$n" -gt 0 ] && [ "$fail" -eq 0 ]
}

case $action in
pause-host|resume-host)
  verb=$([ "$action" = pause-host ] && echo pause || echo resume)
  state=$([ "$action" = pause-host ] && echo running || echo paused)
  jobs=$(ts ls -a --json 2>/dev/null | jq -c --arg h "$arg2" --arg s "$state" 'select(.host==$h and .state==$s)')
  [ -n "$jobs" ] || { echo "nothing to do: no $state jobs on $arg2"; exit 1; }
  each_job "$jobs" "$action $arg2" "$verb" "{}"
  rc=$?
  [ "$rc" -eq 0 ] && [ "$action" = pause-host ] && echo "NEXT: when safe again -> scripts/tshed-act.sh --all resume-host $arg2"
  exit "$rc"
  ;;
move)
  [ -n "$arg3" ] || { echo "move needs ID HOST" >&2; exit 2; }
  j=$(find_job "$arg2") || exit 1
  check_owner "$j" || exit 1
  id=$(jq -r .id <<<"$j")
  act "move $id -> $arg3" edit "$id" -H "$arg3"
  ;;
force)
  j=$(find_job "$arg2") || exit 1
  check_owner "$j" || exit 1
  id=$(jq -r .id <<<"$j")
  act "force-start $id" edit "$id" --force
  ;;
prio)
  [ -n "$arg3" ] || { echo "prio needs ID N" >&2; exit 2; }
  j=$(find_job "$arg2") || exit 1
  check_owner "$j" || exit 1
  id=$(jq -r .id <<<"$j")
  act "prio $id -> $arg3" prio "$id" "$arg3"
  ;;
cancel)
  j=$(find_job "$arg2") || exit 1
  each_job "$j" "cancel $arg2" cancel "{}"
  ;;
resubmit)
  j=$(find_job "$arg2") || exit 1
  check_owner "$j" || exit 1
  id=$(jq -r .id <<<"$j")
  name=$(jq -r '.name // "job"' <<<"$j")
  host=$(jq -r '.host // empty' <<<"$j")
  prio=$(jq -r '.prio // 0' <<<"$j")
  cpus=$(jq -r '.cpus // 1' <<<"$j")
  mem=$(jq -r '(.mem_mb // 0) | floor' <<<"$j")
  gpus=$(jq -r '.gpus // 0' <<<"$j")
  vram=$(jq -r '(.vram_mb // 0) | floor' <<<"$j")
  expect=$(jq -r '(.expect // 0) | floor' <<<"$j")
  timeout=$(jq -r '(.timeout // 0) | floor' <<<"$j")
  stall=$(jq -r 'if .stall == null then "" else (.stall | floor | tostring) end' <<<"$j")
  adjust=$(jq -r 'if .adjust == 0 then 0 else 1 end' <<<"$j")
  cmd=$(jq -r .cmd <<<"$j")
  flags=(-n "$name" -c "$cpus")
  [ -n "$host" ] && flags+=(-H "$host")
  [ "$prio" != 0 ] && flags+=(-p "$prio")
  [ "$mem" -gt 0 ] 2>/dev/null && flags+=(-m "${mem}M")
  [ "$gpus" != 0 ] && [ "$gpus" != "0.0" ] && flags+=(-g "$gpus")
  [ "$vram" -gt 0 ] 2>/dev/null && flags+=(--vram "${vram}M")
  [ "$expect" -gt 0 ] 2>/dev/null && flags+=(-x "${expect}s")
  [ "$timeout" -gt 0 ] 2>/dev/null && flags+=(-t "${timeout}s")
  [ -n "$stall" ] && flags+=(--stall "${stall}s")
  [ "$adjust" = 0 ] && flags+=(--no-adjust)
  echo "resubmitting $id as: tshed submit ${flags[*]} -- $cmd"
  if [ "$DRY" = 1 ]; then echo "  (dry run)"; exit 0; fi
  mkdir -p "$(dirname "$LOG")" 2>/dev/null
  if ts submit "${flags[@]}" -- "$cmd"; then
    echo "$(date +%FT%T) owner=$me resubmit $id -> new job ok" >>"$LOG" 2>/dev/null || true
  else
    echo "$(date +%FT%T) owner=$me resubmit $id FAILED" >>"$LOG" 2>/dev/null || true
    exit 1
  fi
  ;;
*) sed -n '2,16p' "$0" >&2; exit 2 ;;
esac
