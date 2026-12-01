#!/usr/bin/env bash
# Prints the changelog of a release as Markdown: one item per pull request
# merged since the previous v* tag, and one item for every pull request
# labeled `dependencies`.
#
# Usage: changelog.sh [<rev>]   (default: HEAD)
#
# The script reads the first-parent history of <rev>, so <rev> must sit on
# main or on a merge into main. Both squash merges and merge commits end
# their subject with "(#<number>)", and the script takes the pull request
# number from that suffix. Needs the full history and tags, and `gh`
# authenticated for this repository.
set -euo pipefail

rev=${1:-HEAD}
REPO=${GITHUB_REPOSITORY:-$(gh repo view --json nameWithOwner --jq .nameWithOwner)}

prev=$(git describe --tags --abbrev=0 --match 'v*' "$rev^" 2>/dev/null || true)
range=$rev
[[ -n $prev ]] && range=$prev..$rev

subjects=$(git log --first-parent --format=%s "$range")
items=()
deps=()
while read -r subject; do
  [[ -z $subject ]] && continue
  if [[ ! $subject =~ \(#([0-9]+)\)$ ]]; then
    echo "changelog.sh: no pull request number in '$subject'" >&2
    continue
  fi
  n=${BASH_REMATCH[1]}
  pr=$(gh api "repos/$REPO/pulls/$n" \
    --jq '[.title, .user.login, ([.labels[].name] | index("dependencies") != null)] | @tsv')
  IFS=$'\t' read -r title author is_dep <<< "$pr"
  if [[ $is_dep == true ]]; then
    deps+=("#$n")
  else
    items+=("- $title by @$author in #$n")
  fi
done <<< "$subjects"

echo '## Changes'
echo
if [[ -n $prev ]]; then
  echo "Since $prev:"
  echo
fi
if [[ -z $subjects ]]; then
  echo '- No pull requests merged.'
fi
for item in "${items[@]}"; do
  echo "$item"
done
if (( ${#deps[@]} > 0 )); then
  list=$(IFS=,; echo "${deps[*]}")
  echo "- Dependency updates in ${list//,/, }"
fi
