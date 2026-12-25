#!/usr/bin/env bash
# Repeats tests under CPU starvation to surface timing-dependent failures before CI does.
#
#   scripts/flake-hunt.sh [--fail-fast] [--fast-compile] [--no-stress] [--no-random-order] [--jdbc-jitter-ms N] [--lanes N] [--summary-file PATH] [runs] [modules] [test-filter]
#   scripts/flake-hunt.sh 10 varde-junit 'VardeTesterTest,AdminBulkSelectorTest'
#
# By default, each iteration randomizes JUnit test class and method execution order with a logged seed
# (replayable via -Djunit.jupiter.execution.order.random.seed=<seed>), and uses the `stress` Maven profile
# (JVM sized for one CPU) unless --no-stress is passed. Pass --jdbc-jitter-ms N to also inject seeded
# [0, N] ms latency before JDBC executions and commits. On Linux with taskset, the whole Maven process tree,
# including the forked test JVM and embedded Postgres, is pinned to one core. Elsewhere (macOS), set
# FLAKE_HUNT_HOGS=N to keep N busy-loop processes running alongside the tests, e.g. FLAKE_HUNT_HOGS=$(sysctl -n hw.ncpu).
#
# --lanes N shares the runs among N lanes that work at the same time, each on a core of its own. A test filter is split as
# well, so that a class that takes long doesn't hold up the others.
set -euo pipefail

fail_fast="${FLAKE_HUNT_FAIL_FAST:-false}"
fast_compile="${FLAKE_HUNT_FAST_COMPILE:-false}"
stress=true
random_order="${FLAKE_HUNT_RANDOM_ORDER:-true}"
jdbc_jitter_ms="${FLAKE_HUNT_JDBC_JITTER_MS:-0}"
lanes=1
summary_file=""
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
    --no-stress)
      stress=false
      shift
      ;;
    --no-random-order)
      random_order=false
      shift
      ;;
    --jdbc-jitter-ms)
      jdbc_jitter_ms="$2"
      shift 2
      ;;
    --lanes)
      lanes="$2"
      shift 2
      ;;
    --summary-file)
      summary_file="$2"
      shift 2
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
args=(-B -ntp)
if [ "$stress" = "true" ]; then
  args+=(-Pstress)
  if command -v taskset >/dev/null 2>&1; then
    pin=(taskset -c) # and the lane's core
  fi
fi
args+=(-pl "$modules" surefire:test)

# The classes of the filter, dealt out to parts that a lane takes one at a time. Every part starts Maven, a JVM and Postgres
# again, so there are only enough to keep all lanes busy
parts=()
if [ -n "$filter" ] && [ "$lanes" -gt 1 ]; then
  in_parts=$((2 * lanes / runs))
  if [ "$in_parts" -lt 2 ]; then in_parts=2; fi
  while IFS= read -r part; do
    parts+=("$part")
  done < <(tr ',' '\n' <<< "$filter" | awk -v n="$in_parts" \
    '{ k = NR % n; part[k] = part[k] (part[k] ? "," : "") $0 } END { for (k in part) print part[k] }')
else
  parts=("$filter")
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
for ((n = 0; n < ${FLAKE_HUNT_HOGS:-0}; n++)); do # seq 1 0 counts down on macOS
  (while :; do :; done) &
  hogs+=("$!")
done

if [ -n "$summary_file" ]; then
  {
    echo "## Flake Hunt Summary"
    echo ""
    echo "- Modules: \`$modules\`"
    echo "- Filter: \`${filter:-<all>}\`"
    echo "- Iterations requested: \`$runs\`"
    echo "- Stress (one CPU core): \`$stress\`"
    echo "- Random test order: \`$random_order\`"
    echo "- JDBC jitter (ms): \`$jdbc_jitter_ms\`"
    echo ""
    echo "| Run | Result | Duration |"
    echo "| --- | --- | --- |"
  } >> "$summary_file"
fi

rm -rf target/flake-hunt
mkdir -p target/flake-hunt/taken

# run <iteration> <part> <core>: one part of the filter, once
run() {
  local i=$1 part=$2 core=$3 name="$1" reports result=PASS begin=$SECONDS
  local seed=$(( $(date +%s) * 1000 + i * 31 + part ))
  if [ "${#parts[@]}" -gt 1 ]; then name="$i.$((part + 1))"; fi
  reports="target/flake-hunt/run-$name"
  local command=(${pin[@]+"${pin[@]}" "$core"} mvn "${args[@]}")
  if [ "$random_order" = "true" ]; then
    command+=(
      '-Djunit.jupiter.testmethod.order.default=org.junit.jupiter.api.MethodOrderer$Random'
      '-Djunit.jupiter.testclass.order.default=org.junit.jupiter.api.ClassOrderer$Random'
      "-Djunit.jupiter.execution.order.random.seed=$seed"
    )
  fi
  if [ "$jdbc_jitter_ms" -gt 0 ] 2>/dev/null; then
    command+=("-Dvarde.test.jdbcJitterMs=$jdbc_jitter_ms" "-Dvarde.test.jdbcJitterSeed=$seed")
  fi
  if [ -n "${parts[$part]}" ]; then
    command+=("-Dtest=${parts[$part]}" "-Dsurefire.failIfNoSpecifiedTests=false")
  fi
  echo "=== flake-hunt iteration $name of $runs seed=$seed jitter=${jdbc_jitter_ms}ms ${pin[*]:+(pinned: ${pin[*]} $core)} hogs=${#hogs[@]}"
  if [ "$lanes" -gt 1 ]; then
    # Its own directories, because other lanes test the same modules, and Surefire deletes its temporary one when it is
    # done: another lane's JVM may be about to start from there
    command+=("-Dvarde.test.reports=\${project.build.directory}/flake-hunt-$name" "-DtempDir=surefire-$name")
    mkdir -p "$reports"
    "${command[@]}" > "$reports/maven.log" 2>&1 || result=FAIL
    if [ "$result" = FAIL ]; then cat "$reports/maven.log"; fi
  else
    "${command[@]}" || result=FAIL
  fi
  echo "=== flake-hunt iteration $name: $result in $((SECONDS - begin)) s"
  if [ -n "$summary_file" ]; then
    echo "| $name | $result | $((SECONDS - begin))s |" >> "$summary_file"
  fi
  echo "$name" >> "target/flake-hunt/$result"
  if [ "$result" = FAIL ]; then
    mkdir -p "$reports"
    grep -rlE "FAILURE|<<< ERROR" --include='*.txt' . 2>/dev/null \
      | grep -E "$(if [ "$lanes" -gt 1 ]; then echo "/target/flake-hunt-$name/"; else echo surefire-reports; fi)" \
      | xargs -I{} cp {} "$reports/" || true
  fi
}

# Takes what no other lane has taken, until nothing is left
lane() {
  local core=$1 i part
  for ((i = 1; i <= runs; i++)); do
    for part in "${!parts[@]}"; do
      if [ "$fail_fast" = "true" ] && [ -e target/flake-hunt/FAIL ]; then return; fi
      # Bash creates the file only if there is none. The mkdir of Ubuntu 26.04 may tell two lanes that they made a directory
      if (set -C; : > "target/flake-hunt/taken/$i.$part") 2>/dev/null; then run "$i" "$part" "$core"; fi
    done
  done
}

lane_pids=()
for ((core = 1; core < lanes; core++)); do
  lane "$core" &
  lane_pids+=("$!")
done
lane 0
for pid in ${lane_pids[@]+"${lane_pids[@]}"}; do wait "$pid"; done

count() { if [ -e "target/flake-hunt/$1" ]; then wc -l < "target/flake-hunt/$1" | tr -d ' '; else echo 0; fi; }
passed=$(count PASS)
failed=$(count FAIL)
if [ "$fail_fast" = "true" ] && [ "$failed" -gt 0 ]; then echo "flake-hunt: stopped early on failure (--fail-fast)"; fi

if [ -n "$summary_file" ]; then
  {
    echo ""
    echo "**Total:** $passed passed, $failed failed."
  } >> "$summary_file"
fi

echo "flake-hunt: $passed passed, $failed failed (reports in target/flake-hunt/)"
[ "$failed" -eq 0 ] && [ "$passed" -gt 0 ]
