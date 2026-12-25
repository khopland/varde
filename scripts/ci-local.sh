#!/usr/bin/env bash
# Runs the full local equivalent of GitHub Actions CI before pushing:
#   1. Every check of the compiler, and the tests of all modules at once (scripts/test-all.sh; one by one with --docker).
#      Tests run with -XX:ActiveProcessorCount=2 by default to match CI
#   2. The dashboard in a browser (not with --docker, which has none of the libraries that Chromium needs)
#   3. Standalone examples/* verification against the installed snapshot
#   4. 1-CPU stress repeats (scripts/flake-hunt.sh) on changed tests + affected harness tests
#   5. Extended SqlStateMachineRandomTest soak when varde-core/src/main or the random test changed
#
# Usage:
#   scripts/ci-local.sh [--base origin/main] [--runs 5] [--hogs 0] [--docker]
#
# Pass --docker to run all of the above inside a 2-CPU Linux JDK 25 container for exact
# Linux clock-precision (nanosecond Instant.now) and native Postgres parity.
set -euo pipefail

base_ref="origin/main"
runs="5"
hogs="${FLAKE_HUNT_HOGS:-0}"
random_seeds="count:25"
random_steps="2000"
use_docker=false

while [ $# -gt 0 ]; do
  case "$1" in
    --base)
      base_ref="$2"; shift 2 ;;
    --runs)
      runs="$2"; shift 2 ;;
    --hogs)
      hogs="$2"; shift 2 ;;
    --random-seeds)
      random_seeds="$2"; shift 2 ;;
    --random-steps)
      random_steps="$2"; shift 2 ;;
    --docker)
      use_docker=true; shift ;;
    -h|--help)
      sed -n '2,14p' "$0" | sed 's/^# \{0,1\}//'
      exit 0 ;;
    *)
      echo "Unknown argument: $1" >&2
      exit 2 ;;
  esac
done

repo_root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$repo_root"

if [ "$use_docker" = "true" ]; then
  if ! command -v docker >/dev/null 2>&1; then
    echo "docker is required for --docker mode" >&2
    exit 1
  fi
  echo "=== Running CI checks in 2-CPU Linux JDK 25 container ==="
  # Postgres does not run as root. The embedded one leaves root with `unshare`, which Docker's seccomp profile forbids.
  exec docker run --rm --init \
    --cpus=2 \
    --security-opt seccomp=unconfined \
    -v "$repo_root:/workspace" \
    -v "${HOME}/.m2:/root/.m2" \
    -w /workspace \
    maven:3.9-eclipse-temurin-25 \
    bash scripts/ci-local.sh --base "$base_ref" --runs "$runs" \
      --random-seeds "$random_seeds" --random-steps "$random_steps"
fi

if ! git rev-parse --verify --quiet "$base_ref" >/dev/null; then
  if git rev-parse --verify --quiet "main" >/dev/null; then
    base_ref="main"
  else
    base_ref="HEAD~1"
  fi
fi

echo "=== [1/5] Build, test, and install all modules (ActiveProcessorCount=2) ==="
if [ -f /.dockerenv ]; then
  mvn -B -ntp install
else
  mvn -B -ntp -T 1C install -DskipTests
  scripts/test-all.sh
  mvn -B -ntp -Pfast-compile -pl varde-bench surefire:test -Dvarde.test.forks=4
fi

echo "=== [2/5] Test the dashboard in a browser ==="
if [ -f /.dockerenv ]; then
  echo "Skipped (in a container)."
else
  mvn -B -ntp verify -Pbrowser -pl varde-ui -am
fi

echo "=== [3/5] Test standalone examples against installed snapshot ==="
scripts/test-examples.sh

modules=""
classes=""
run_random_soak="false"
while IFS='=' read -r k v; do
  case "$k" in
    modules) modules="$v" ;;
    classes) classes="$v" ;;
    run_random_soak) run_random_soak="$v" ;;
  esac
done < <(scripts/stress-targets.sh "$base_ref" --include-working-tree)

echo "=== [4/5] 1-CPU stress repeats (base=$base_ref, runs=$runs, hogs=$hogs) ==="
if [ -n "$classes" ] && [ "$runs" -gt 0 ]; then
  if [ -f /.dockerenv ]; then lanes=1; else lanes=4; fi
  echo "Stress modules: $modules"
  echo "Stress classes: $classes"
  FLAKE_HUNT_HOGS="$hogs" scripts/flake-hunt.sh --lanes "$lanes" "$runs" "$modules" "$classes"
else
  echo "No changed or affected test classes to stress-repeat."
fi

echo "=== [5/5] Extended SqlStateMachineRandomTest soak ==="
if [ "$run_random_soak" = "true" ]; then
  echo "Running SqlStateMachineRandomTest ($random_seeds, $random_steps steps)..."
  mvn -B -ntp -pl varde-junit test -Dtest=SqlStateMachineRandomTest \
    -Dsurefire.failIfNoSpecifiedTests=false \
    "-Dvarde.random.seeds=$random_seeds" "-Dvarde.random.steps=$random_steps"
else
  echo "Skipped (no varde-core/src/main or SqlStateMachineRandomTest changes)."
fi

echo "=== Local CI checks PASSED ==="
