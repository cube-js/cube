#!/usr/bin/env bash
#
# Prints the review rule and architecture decision files that apply to a PR, one
# line each, for the prompt of `.claude/commands/cube-review.md`.
#
# Usage: resolve-review-rules.sh <pr-number>
#
# Files are resolved next to this script, so CI runs the base commit's copy
# against the base commit's rules. When the changed files can't be listed, every
# rule file is printed: reading too many rules beats skipping the right one.

set -euo pipefail

pr="${1:?usage: resolve-review-rules.sh <pr-number>}"
repo="${GITHUB_REPOSITORY:-cube-js/cube}"
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

# Not `gh pr diff`: it fails on a PR with a very large diff. A rename counts
# under both names. The endpoint stops at 3000 files without saying so.
changed="$(gh api --paginate "repos/$repo/pulls/$pr/files?per_page=100" \
  --jq '.[] | .filename, (.previous_filename // empty)' || true)"
if [ -z "$changed" ] || [ "$(wc -l <<< "$changed")" -ge 3000 ]; then
  echo "Could not list every changed file of PR #$pr; selecting all rule files." >&2
  changed=""
fi

# Rule files of one directory: cross-cutting.md, then what the manifest selects.
resolve() {
  local dir="$1" glob file path
  [ -f "$root/$dir/cross-cutting.md" ] && echo "$dir/cross-cutting.md"
  while IFS=$'\t' read -r glob file; do
    case "$glob" in ''|'#'*) continue ;; esac
    if [ -z "$changed" ]; then
      echo "$dir/$file"
      continue
    fi
    while IFS= read -r path; do
      # shellcheck disable=SC2053 # the glob has to stay unquoted to match
      if [[ $path == $glob ]]; then
        echo "$dir/$file"
        break
      fi
    done <<< "$changed"
  done < <(cat "$root/$dir/manifest.txt" 2>/dev/null || true)
}

# Without an owner line a file holds no decision, and the pass has nothing to do.
with_decisions() {
  local file
  while IFS= read -r file; do
    if grep -q '^\*\*Owner:\*\* @' "$root/$file"; then echo "$file"; fi
  done
}

join_unique() {
  awk '!seen[$0]++' | paste -sd ' ' -
}

rules="$(resolve .github/review-rules | join_unique)"
decisions="$(resolve .github/architecture-rules | with_decisions | join_unique)"

echo "Review rule files: ${rules:-none}"
echo "Architecture decision files: ${decisions:-none}"
