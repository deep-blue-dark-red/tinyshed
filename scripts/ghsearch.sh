#!/usr/bin/env bash
# ghsearch — GitHub search for agents. Wraps the authenticated `gh` CLI (gh api /
# gh search) and prints compact, token-cheap output.
#
# Usage: ghsearch.sh <command> QUERY... [options]
#
# Commands:
#   repos QUERY [-N K]              Find repositories. Prints "owner/name ★stars – desc".
#   code  QUERY [-r R] [-l L] [-N K]
#                                   Search code (legacy index: default branch, files
#                                   <384KB, no forks; 0 results can mean "not indexed",
#                                   try a rarer identifier). Prints "repo/path: fragment".
#                                   -r OWNER/REPO scopes to one repo, -l to a language.
#   issues QUERY [-r R] [-N K]      Search issues: "title [state] url".
#   prs    QUERY [-r R] [-N K]      Search pull requests: "title [state] url".
#   readme OWNER/REPO [-n LINES]    Print the repo README (default first 80 lines).
#   file   OWNER/REPO PATH [-n LINES]
#                                   Print a raw file from the default branch.
#
# Options: -N K result limit (searches, default 5); -n LINES head limit (default 80);
#          -r OWNER/REPO scope; -l LANGUAGE scope (code only).
# Rate limits: search API allows 10 code-searches/min; on 403 rate-limit the tool
# sleeps 45s and retries once. Exit 1 on real errors.
set -euo pipefail

die() { echo "ghsearch: $*" >&2; exit 1; }
usage() { sed -n '2,24p' "$0"; }
[ $# -ge 1 ] || { usage; exit 1; }
cmd=$1; shift
case $cmd in -h|--help|repos|code|issues|prs|readme|file) ;; *) die "unknown command: $cmd (repos|code|issues|prs|readme|file)" ;; esac
[ "$cmd" = "-h" ] && { usage; exit 0; }
[ "$cmd" = "--help" ] && { usage; exit 0; }
command -v gh >/dev/null || die "gh CLI not found (brew install gh; gh auth login)"

N=5; HEAD=80; REPO=; LANG=; pos=()
while [ $# -gt 0 ]; do
  case $1 in
    --) shift; while [ $# -gt 0 ]; do pos+=("$1"); shift; done ;;
    -N) [ $# -ge 2 ] || die "-N needs a value"; N=$2; shift 2 ;;
    -n) [ $# -ge 2 ] || die "-n needs a value"; HEAD=$2; shift 2 ;;
    -r) [ $# -ge 2 ] || die "-r needs a value"; REPO=$2; shift 2 ;;
    -l) [ $# -ge 2 ] || die "-l needs a value"; LANG=$2; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    -*) die "unknown option: $1" ;;
    *) pos+=("$1"); shift ;;
  esac
done
[ "${#pos[@]}" -ge 1 ] || { usage >&2; die "$cmd needs an argument"; }
if [ "$cmd" = "file" ]; then
  [ "${#pos[@]}" -ge 2 ] || die "file needs OWNER/REPO and PATH"
  QUERY=${pos[0]}; ARG2=${pos[1]}
elif [ "$cmd" = "readme" ]; then
  QUERY=${pos[0]}; ARG2=
else
  QUERY="${pos[*]}"; ARG2=
fi

# Retry once on API rate limit.
run() {
  local out
  if out=$("$@" 2>&1); then printf '%s\n' "$out"; return 0; fi
  if grep -qi 'rate limit' <<<"$out"; then
    echo "ghsearch: rate-limited, sleeping 45s ..." >&2
    sleep 45
    out=$("$@" 2>&1) || { printf '%s\n' "$out" >&2; return 1; }
    printf '%s\n' "$out"
  else
    printf '%s\n' "$out" >&2; return 1
  fi
}

case $cmd in
  repos)
    run gh search repos --limit "$N" --json fullName,stargazersCount,description \
      --jq 'if length==0 then "(0 results)" else .[] | "\(.fullName) ★\(.stargazersCount) – \(.description // "")" end' \
      -- "$QUERY"
    ;;
  code)
    ARGS=(gh search code --limit "$N" --json repository,path,textMatches)
    [ -n "$LANG" ] && ARGS+=(--language "$LANG")
    [ -n "$REPO" ] && ARGS+=(--repo "$REPO")
    run "${ARGS[@]}" --jq '
      if length==0 then "(0 results — legacy code search misses unindexed repos/files; try a rarer identifier or clone the repo)"
      else .[] | "\(.repository.nameWithOwner)/\(.path): \(.textMatches[0].fragment // "" | gsub("\\s+"; " ") | .[0:140])" end' \
      -- "$QUERY"
    ;;
  issues|prs)
    ARGS=(gh search "$cmd" --limit "$N" --json title,state,url)
    [ -n "$REPO" ] && ARGS+=(--repo "$REPO")
    run "${ARGS[@]}" --jq 'if length==0 then "(0 results)" else .[] | "\(.title) [\(.state)] \(.url)" end' \
      -- "$QUERY"
    ;;
  readme)
    run gh api "repos/$QUERY/readme" -H "Accept: application/vnd.github.raw" | { head -n "$HEAD"; cat >/dev/null; }
    ;;
  file)
    run gh api "repos/$QUERY/contents/$ARG2" -H "Accept: application/vnd.github.raw" | { head -n "$HEAD"; cat >/dev/null; }
    ;;
esac
