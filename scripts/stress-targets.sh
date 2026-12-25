#!/usr/bin/env bash
# Resolves which Maven modules/test classes should run under 1-CPU stress and whether to run
# an extended SqlStateMachineRandomTest soak for changes relative to <base-ref>.
#
# Output format (key=value, compatible with $GITHUB_OUTPUT):
#   modules=varde-core,varde-junit
#   classes=ClockRewindLeaseTest,VardeTesterTest
#   run_random_soak=true|false
#
# Usage:
#   scripts/stress-targets.sh <base-ref> [--include-working-tree]
set -euo pipefail

base_ref="${1:-origin/main}"
include_working_tree=false
if [ "${2:-}" = "--include-working-tree" ]; then
  include_working_tree=true
fi

cd "$(dirname "$0")/.."

changed=""
if git rev-parse --verify --quiet "$base_ref" >/dev/null; then
  changed="$(git diff --name-only --diff-filter=AM "$base_ref...HEAD" || true)"
fi
if [ "$include_working_tree" = "true" ]; then
  wt="$(git diff --name-only --diff-filter=AM HEAD || true)"
  untracked="$(git ls-files --others --exclude-standard || true)"
  changed="$(printf '%s\n%s\n%s\n' "$changed" "$wt" "$untracked" | sed '/^$/d' | sort -u)"
fi

test_files="$(printf '%s\n' "$changed" \
  | grep -E '^(varde-[a-z-]+/)?varde-[a-z-]+/src/test/java/.+Test\.java$' \
  | grep -v -e '^varde-bench/' -e '/SqlStateMachineRandomTest\.java$' || true)" # that one gets a soak instead, and has no timing

modules_list="$(printf '%s\n' "$test_files" | sed -n 's#/src/test/java/.*##p' | sed '/^$/d')"
classes_list="$(printf '%s\n' "$test_files" | sed -n 's#.*/\([^/]*\)\.java$#\1#p')"

add_module() {
  modules_list="$(printf '%s\n%s\n' "$modules_list" "$1")"
}

add_class() {
  classes_list="$(printf '%s\n%s\n' "$classes_list" "$1")"
}

# Changes in production code can expose races in existing harness tests even when no test file changed.
if printf '%s\n' "$changed" | grep -qE '^varde-(core|junit)/src/main/'; then
  add_module "varde-junit"
  add_class "VardeTesterTest"
  add_class "ManualProcessingTest"
  add_class "ClockRewindLeaseTest"
  add_class "ClaimHoldRaceTest"
fi

if printf '%s\n' "$changed" | grep -qE '^varde-(spring-boot-starter|junit)/src/main/'; then
  add_module "varde-spring-boot-starter"
  add_class "VardeTestEmbeddedPostgresTest"
  add_class "VardeTestManualProcessingTest"
fi

run_random_soak="false"
if printf '%s\n' "$changed" | grep -qE '^(varde-core/src/main/|varde-junit/src/test/java/.*/SqlStateMachineRandomTest\.java$)'; then
  run_random_soak="true"
fi

modules="$(printf '%s\n' "$modules_list" | sed '/^$/d' | sort -u | paste -sd, -)"
classes="$(printf '%s\n' "$classes_list" | sed '/^$/d' | sort -u | paste -sd, -)"

echo "modules=$modules"
echo "classes=$classes"
echo "run_random_soak=$run_random_soak"
