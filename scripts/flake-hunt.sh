#!/usr/bin/env bash
# Repeats tests under CPU starvation to surface timing-dependent failures before CI does.
#
#   scripts/flake-hunt.sh [--fail-fast] [--fast-compile] [runs] [modules] [test-filter]
#   scripts/flake-hunt.sh 10 varde-junit 'VardeTesterTest,AdminBulkSelectorTest'
#
# Uses the `stress` Maven profile (JVM sized for one CPU). On Linux with taskset, the whole
# Maven process tree, including the forked test JVM and embedded Postgres, is pinned to one core.
# Elsewhere (macOS), set FLAKE_HUNT_HOGS=N to keep N busy-loop processes running alongside the
# tests, e.g. FLAKE_HUNT_HOGS=$(sysctl -n hw.ncpu) to make every core contended.
set -euo pipefail

fail_fast="${FLAKE_HUNT_FAIL_FAST:-false}"
fast_compile="${FLAKE_HUNT_FAST_COMPILE:-false}"
while [ $# -gt 0 ]; do
  case "$1" in
    --fail-fast)
      fail_fast=true
      shift
      ;;
    --fast-compile)
      fast_compile=true
      shift
      ;;
    --)
      shift
      break
      ;;
    *)
      break
      ;;
  esac
done

runs="${1:-5}"
modules="${2:-varde-core,varde-junit}"
filter="${3:-}"

cd "$(dirname "$0")/.."

pin=()
if command -v taskset >/dev/null 2>&1; then
  pin=(taskset -c 0)
fi

args=(-B -ntp -Pstress -pl "$modules" surefire:test)
if [ -n "$filter" ]; then
  args+=("-Dtest=$filter" "-Dsurefire.failIfNoSpecifiedTests=false")
fi

# Compile tests and install sibling modules once in parallel so each iteration only invokes Surefire
compile_args=(-B -ntp -T 1C -q -pl "$modules" -am test-compile install -DskipTests)
if [ "$fast_compile" = "true" ]; then
  compile_args+=(-Pfast-compile)
fi
mvn "${compile_args[@]}"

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
    if [ "$fail_fast" = "true" ]; then
      echo "flake-hunt: stopping early on failure (--fail-fast)"
      break
    fi
  fi
done

echo "flake-hunt: $passed passed, $failed failed (reports in target/flake-hunt/)"
[ "$failed" -eq 0 ]
