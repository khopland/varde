#!/usr/bin/env bash
# Repeats tests under CPU starvation to surface timing-dependent failures before CI does.
#
#   scripts/flake-hunt.sh [runs] [modules] [test-filter]
#   scripts/flake-hunt.sh 10 varde-junit 'VardeTesterTest,AdminBulkSelectorTest'
#
# Uses the `stress` Maven profile (JVM sized for one CPU). On Linux with taskset, the whole
# Maven process tree, including the forked test JVM and embedded Postgres, is pinned to one core.
# Elsewhere (macOS), set FLAKE_HUNT_HOGS=N to keep N busy-loop processes running alongside the
# tests, e.g. FLAKE_HUNT_HOGS=$(sysctl -n hw.ncpu) to make every core contended.
set -euo pipefail

runs="${1:-5}"
modules="${2:-varde-core,varde-junit}"
filter="${3:-}"

cd "$(dirname "$0")/.."

pin=()
if command -v taskset >/dev/null 2>&1; then
  pin=(taskset -c 0)
fi

args=(-B -ntp -Pstress -pl "$modules" test)
if [ -n "$filter" ]; then
  args+=("-Dtest=$filter" "-Dsurefire.failIfNoSpecifiedTests=false")
fi

# Install sibling modules once (into the shared local repository) so each iteration only runs tests
mvn -B -ntp -q -pl "$modules" -am install -DskipTests

hogs=()
stop_hogs() {
  for pid in ${hogs[@]+"${hogs[@]}"}; do kill "$pid" 2>/dev/null || true; done
}
trap stop_hogs EXIT
for _ in $(seq 1 "${FLAKE_HUNT_HOGS:-0}"); do
  (while :; do :; done) &
  hogs+=("$!")
done

passed=0
failed=0
for i in $(seq 1 "$runs"); do
  echo "=== flake-hunt iteration $i/$runs ${pin[*]:+(pinned: ${pin[*]})} hogs=${#hogs[@]}"
  if ${pin[@]+"${pin[@]}"} mvn "${args[@]}"; then
    passed=$((passed + 1))
  else
    failed=$((failed + 1))
    mkdir -p "target/flake-hunt/run-$i"
    grep -rlE "FAILURE|<<< ERROR" --include='*.txt' . 2>/dev/null | grep surefire-reports \
      | xargs -I{} cp {} "target/flake-hunt/run-$i/" || true
  fi
done

echo "flake-hunt: $passed passed, $failed failed (reports in target/flake-hunt/)"
[ "$failed" -eq 0 ]
