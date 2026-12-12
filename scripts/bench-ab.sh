#!/usr/bin/env bash
# Compares the database cost of two builds of varde-core under the same harness: the `cost` mix by default, or
# any scenario whose summary has per-unit metrics (`--scenario=singular-sweep`).
#
#   scripts/bench-ab.sh [options] <base-ref> [<head-ref>]
#
# With one ref, B is this working tree (uncommitted changes included). The harness (varde-bench) always comes
# from this working tree; only the varde-core jar differs between A and B, so both sides run exactly the same
# workload. Runs alternate A B, B A, ... on one Postgres, then `compare` prints a table and, with --fail,
# exits 1 if any gated metric got worse (see Compare.java for the thresholds).
#
# Options:
#   --runs=N        runs per side (default 3; with 1 nothing is gated, as the noise is unknown)
#   --scenario=S    cost (default) or singular-sweep
#   --tasks=N       tasks in the cost mix, or measured tasks per sweep cell (default 20000)
#   --arg=X         pass X on to the harness, e.g. --arg=--sweep-active=64,10k (repeatable)
#   --out=DIR       where bundles and compare.md go (default target/bench-ab/<time>)
#   --fail          exit 1 on a regression
#   --markdown=F    also write the comparison to F (for $GITHUB_STEP_SUMMARY)
#
# Postgres: set BENCH_JDBC_URL (+ BENCH_USER, BENCH_PASSWORD) to use your own server, whose database name must
# contain "bench". Otherwise a postgres:17 container is started with pg_stat_statements and removed afterwards.
#
# Example: scripts/bench-ab.sh origin/main            # main vs your working tree
#          scripts/bench-ab.sh --runs=5 main main      # A/A: how noisy is this machine?
set -euo pipefail

runs=3
scenario=cost
tasks=20000
extra=()
out=""
fail=""
markdown=""
refs=()
for arg in "$@"; do
  case "$arg" in
    --runs=*) runs="${arg#*=}" ;;
    --tasks=*) tasks="${arg#*=}" ;;
    --scenario=*) scenario="${arg#*=}" ;;
    --arg=*) extra+=("${arg#*=}") ;;
    --out=*) out="${arg#*=}" ;;
    --fail) fail="--fail" ;;
    --markdown=*) markdown="${arg#*=}" ;;
    -h|--help) sed -n '2,25p' "$0"; exit 0 ;;
    --*) echo "unknown option: $arg" >&2; exit 2 ;;
    *) refs+=("$arg") ;;
  esac
done
if [[ ${#refs[@]} -lt 1 || ${#refs[@]} -gt 2 ]]; then
  echo "usage: $0 [--runs=N] [--tasks=N] [--fail] <base-ref> [<head-ref>]" >&2
  exit 2
fi

root=$(git rev-parse --show-toplevel)
cd "$root"
out=${out:-"$root/target/bench-ab/$(date -u +%Y%m%d-%H%M%S)"}
mkdir -p "$out"
work=$(mktemp -d "${TMPDIR:-/tmp}/varde-bench-ab.XXXXXX")
container=""
worktrees=()
# shellcheck disable=SC2329 # called by the EXIT trap
cleanup() {
  for wt in "${worktrees[@]+"${worktrees[@]}"}"; do
    git -C "$root" worktree remove --force "$wt" >/dev/null 2>&1 || true
  done
  if [[ -n "$container" ]]; then
    docker rm -f "$container" >/dev/null 2>&1 || true
  fi
  rm -rf "$work"
}
trap cleanup EXIT

mvn_quiet=(-B -ntp -q -DskipTests -Dmaven.javadoc.skip=true)

echo "==> Building the harness from this working tree"
mvn "${mvn_quiet[@]}" -pl varde-bench -am package
harness="$root/varde-bench/target"
# The harness goes on the classpath as target/classes, not varde-bench.jar: the jar's manifest Class-Path
# names lib/varde-core-*.jar, which would shadow the core jar under test on both sides.
classes="$harness/classes"
libs=$(find "$harness/lib" -name '*.jar' ! -name 'varde-core-*.jar' | sort | tr '\n' ':')

# Builds varde-core at a ref (or "WORKTREE") and sets $core to the path of its jar. Not called in $(...): the
# worktree must be registered in this shell for cleanup to remove it.
core=""
build_core() {
  local ref=$1 dir
  if [[ "$ref" == "WORKTREE" ]]; then
    core=$(find "$root/varde-core/target" -maxdepth 1 -name 'varde-core-*.jar' ! -name '*-sources.jar' ! -name '*-javadoc.jar' | head -1)
    return
  fi
  dir="$work/$(echo "$ref" | tr '/:' '__')"
  git -C "$root" worktree add --detach --quiet "$dir" "$ref"
  worktrees+=("$dir")
  (cd "$dir" && mvn "${mvn_quiet[@]}" -pl varde-core -am package) >&2
  core=$(find "$dir/varde-core/target" -maxdepth 1 -name 'varde-core-*.jar' ! -name '*-sources.jar' ! -name '*-javadoc.jar' | head -1)
}

ref_a=${refs[0]}
ref_b=${refs[1]:-WORKTREE}
label() { if [[ "$1" == "WORKTREE" ]]; then echo "working tree"; else echo "$1"; fi; }
commit() { if [[ "$1" == "WORKTREE" ]]; then git rev-parse HEAD; else git rev-parse "$1^{commit}"; fi; }

echo "==> Building varde-core for A ($(label "$ref_a")) and B ($(label "$ref_b"))"
build_core "$ref_a"; jar_a=$core
# Same ref twice (an A/A run) reuses the jar
if [[ "$ref_b" == "$ref_a" ]]; then jar_b=$jar_a; else build_core "$ref_b"; jar_b=$core; fi
cp "$jar_a" "$work/core-a.jar"
cp "$jar_b" "$work/core-b.jar"

if [[ -z "${BENCH_JDBC_URL:-}" ]]; then
  echo "==> Starting postgres:17 with pg_stat_statements"
  container="varde-bench-ab-$$"
  docker run -d --name "$container" -e POSTGRES_PASSWORD=bench -e POSTGRES_DB=varde_bench -p 127.0.0.1::5432 \
    postgres:17 -c shared_preload_libraries=pg_stat_statements -c wal_keep_size=1GB -c max_connections=200 \
    -c pg_stat_statements.max=10000 >/dev/null
  port=$(docker port "$container" 5432/tcp | head -1 | sed 's/.*://')
  for _ in $(seq 1 60); do
    if docker exec "$container" pg_isready -U postgres -d varde_bench >/dev/null 2>&1; then break; fi
    sleep 1
  done
  sleep 2
  BENCH_JDBC_URL="jdbc:postgresql://127.0.0.1:$port/varde_bench"
  BENCH_USER=postgres
  BENCH_PASSWORD=bench
fi

run_side() {
  local side=$1 i=$2 jar ref
  if [[ "$side" == a ]]; then jar="$work/core-a.jar"; ref=$ref_a; else jar="$work/core-b.jar"; ref=$ref_b; fi
  echo "==> Run $i, side $(echo "$side" | tr "[:lower:]" "[:upper:]") ($(label "$ref"))"
  VARDE_BENCH_CORE_LABEL="$(label "$ref")" VARDE_BENCH_GIT_COMMIT="$(commit "$ref")" \
    java -cp "$classes:$libs$jar" io.github.khopland.varde.bench.VardeBenchmark \
      --scenario="$scenario" --tasks="$tasks" --jdbc-url="$BENCH_JDBC_URL" --user="${BENCH_USER:-}" \
      --password="${BENCH_PASSWORD:-}" --out="$out/$side-$i" "${extra[@]+"${extra[@]}"}" >"$out/$side-$i.log" 2>&1 \
    || { echo "run failed, see $out/$side-$i.log" >&2; tail -30 "$out/$side-$i.log" >&2; exit 1; }
}

a_dirs=()
b_dirs=()
for i in $(seq 1 "$runs"); do
  # Alternate which side goes first, so drift over time lands on both sides
  if (( i % 2 == 1 )); then run_side a "$i"; run_side b "$i"; else run_side b "$i"; run_side a "$i"; fi
  a_dirs+=("$out/a-$i")
  b_dirs+=("$out/b-$i")
done

echo
md_args=(--markdown="$out/compare.md")
status=0
java -cp "$classes:$libs$work/core-b.jar" io.github.khopland.varde.bench.VardeBenchmark compare \
  --a="$(IFS=,; echo "${a_dirs[*]}")" --b="$(IFS=,; echo "${b_dirs[*]}")" \
  --label-a="$(label "$ref_a")" --label-b="$(label "$ref_b")" "${md_args[@]}" $fail || status=$?
if [[ -n "$markdown" ]]; then cp "$out/compare.md" "$markdown"; fi
echo
echo "Bundles and compare.md: $out"
exit $status
