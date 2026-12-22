#!/usr/bin/env bash
# make docs-check: every number in README.md's results table must appear in the file it links to.
set -euo pipefail

fail=0
checked=0
table=$(sed -n '/^## Results/,/^## /p' README.md | grep '^| ')
while IFS=$'\t' read -r text path; do
  [[ -f $path ]] || { echo "missing file: $path"; fail=1; continue; }
  for n in $(grep -oE '[0-9]+(\.[0-9]+)?' <<<"$text"); do
    checked=$((checked + 1))
    grep -qF -- "$n" "$path" || { echo "$n not in $path"; fail=1; }
  done
done < <(grep -oE '\[[^]]*\]\([^)]*\)' <<<"$table" | sed -E 's/^\[([^]]*)\]\(([^)]*)\)$/\1\t\2/')
echo "docs-check: $checked numbers checked"
exit $fail
