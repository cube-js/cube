#!/usr/bin/env bash
# Runs resolve-review-rules.sh from a scratch tree against a stub `gh`.

set -euo pipefail

script="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/resolve-review-rules.sh"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
failed=0

mkdir -p "$tmp/bin" "$tmp/.github/actions" "$tmp/.github/review-rules" "$tmp/.github/architecture-rules"
cp "$script" "$tmp/.github/actions/"

cat > "$tmp/bin/gh" <<'STUB'
#!/usr/bin/env bash
[ -n "${STUB_FAIL:-}" ] && exit 1
while [ $# -gt 0 ]; do
  if [ "$1" = --jq ]; then jq -r "$2" <<< "$STUB_FILES"; fi
  shift
done
STUB
chmod +x "$tmp/bin/gh"

rules="$tmp/.github/review-rules"
decisions="$tmp/.github/architecture-rules"
touch "$rules/cross-cutting.md" "$rules/rust.md" "$rules/ci.md" "$decisions/cross-cutting.md"
printf '# comment\n\nrust/*\trust.md\n*Dockerfile*\tci.md\n.github/*\tci.md\n' > "$rules/manifest.txt"
printf '### D\n\n**Owner:** @someone\n' > "$decisions/rust.md"
printf 'rust/*\trust.md\n' > "$decisions/manifest.txt"

check() {
  local label="$1" files="$2" want_rules="$3" want_decisions="$4" want got
  want="Review rule files: $want_rules"$'\n'"Architecture decision files: $want_decisions"
  got="$(PATH="$tmp/bin:$PATH" STUB_FILES="$files" "$tmp/.github/actions/resolve-review-rules.sh" 1 2>/dev/null)"
  if [ "$got" != "$want" ]; then
    printf 'FAIL: %s\n--- want\n%s\n--- got\n%s\n' "$label" "$want" "$got"
    failed=1
  fi
}

r=.github/review-rules
a=.github/architecture-rules

check "no scoped rule, and a decision file without decisions" \
  '[{"filename":"README.md"}]' "$r/cross-cutting.md" none
check "a glob crosses directories" \
  '[{"filename":"rust/a/b/c.rs"}]' "$r/cross-cutting.md $r/rust.md" "$a/rust.md"
check "one path selects several files, each once" \
  '[{"filename":"rust/x/Dockerfile"},{"filename":".github/a.yml"}]' \
  "$r/cross-cutting.md $r/rust.md $r/ci.md" "$a/rust.md"
check "a file renamed out of a scope still selects it" \
  '[{"filename":"a.rs","previous_filename":"rust/a.rs"}]' "$r/cross-cutting.md $r/rust.md" "$a/rust.md"
STUB_FAIL=1 check "a failed listing selects everything" \
  '[]' "$r/cross-cutting.md $r/rust.md $r/ci.md" "$a/rust.md"
check "a truncated listing selects everything" \
  "$(jq -nc '[range(3000) | {filename: "docs/\(.)"}]')" "$r/cross-cutting.md $r/rust.md $r/ci.md" "$a/rust.md"

[ "$failed" -eq 0 ] && echo "All checks passed."
exit "$failed"
