#!/usr/bin/env bash
# Compares the database cost of two builds of varde-core and varde-workflow under the same harness: the `cost` mix
# by default, or any scenario whose summary has per-unit metrics (`--scenario=singular-sweep`, `--scenario=workflow`).
#
#   scripts/bench-ab.sh [options] <base-ref> [<head-ref>]
#
# With one ref, B is this working tree (uncommitted changes included). The harness (varde-bench) comes from this
# working tree, compiled against each side's jars, so both sides run exactly the same workload. When a
# breaking API change keeps it from compiling against a side, that side runs the harness of its own ref instead,
# with a warning: check that the two harnesses still describe the same workload. Runs alternate A B, B A, ... on one
# Postgres, then `compare` prints a table and, with --fail, exits 1 if any gated metric got worse (see Compare.java for
# the thresholds).
#
# Options:
#   --runs=N        runs per side (default 3; with 1 nothing is gated, as the noise is unknown)
#   --scenario=S    cost (default), singular-sweep or workflow
#   --tasks=N       tasks in the cost mix, measured tasks per sweep cell, or runs of the smallest workflow
#                   (default: 20000, or 4000 for workflow)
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
tasks=""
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
    -h|--help) sed -n '2,26p' "$0"; exit 0 ;;
    --*) echo "unknown option: $arg" >&2; exit 2 ;;
    *) refs+=("$arg") ;;
  esac
done
if [[ ${#refs[@]} -lt 1 || ${#refs[@]} -gt 2 ]]; then
  echo "usage: $0 [--runs=N] [--tasks=N] [--fail] <base-ref> [<head-ref>]" >&2
  exit 2
fi

if [[ -z "$tasks" ]]; then
  if [[ "$scenario" == workflow ]]; then tasks=4000; else tasks=20000; fi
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

# Error Prone and NullAway only check, they don't change the classes
mvn_quiet=(-B -ntp -q -T 1C -Pfast-compile -DskipTests -Dmaven.javadoc.skip=true)

ref_a=${refs[0]}
ref_b=${refs[1]:-WORKTREE}
label() { if [[ "$1" == "WORKTREE" ]]; then echo "working tree"; else echo "$1"; fi; }
commit() { if [[ "$1" == "WORKTREE" ]]; then git rev-parse HEAD; else git rev-parse "$1^{commit}"; fi; }

echo "==> Building A ($(label "$ref_a")), B ($(label "$ref_b")) and the harness from this working tree"
mvn "${mvn_quiet[@]}" -pl varde-bench -am package &
harness_build=$!
harness="$root/varde-bench/target"
# The harness goes on the classpath as target/classes, not varde-bench.jar: the jar's manifest Class-Path
# names lib/varde-core-*.jar, which would shadow the jars under test on both sides.
classes="$harness/classes"
# Every library of a harness except the jars under test: $1 is its lib directory
libs_in() {
  find "$1" -name '*.jar' ! -name 'varde-core-*.jar' ! -name 'varde-workflow-*.jar' | sort | tr '\n' ':'
}
# The main jar of module $2 built in tree $1
jar_in() {
  find "$1/$2/target" -maxdepth 1 -name "$2-*.jar" ! -name '*-sources.jar' ! -name '*-javadoc.jar' | head -1
}

# Builds varde-core and varde-workflow at a ref (or "WORKTREE"), copies the jars to $work/side-$1 and sets $side_dir to
# the source tree. Not called in $(...): the worktree must be registered in this shell for cleanup to remove it.
side_dir=""
build_side() {
  local side=$1 ref=$2 dir=$root
  if [[ "$ref" != "WORKTREE" ]]; then
    dir="$work/$(echo "$ref" | tr '/:' '__')"
    git -C "$root" worktree add --detach --quiet "$dir" "$ref"
    worktrees+=("$dir")
    (cd "$dir" && mvn "${mvn_quiet[@]}" -pl varde-workflow -am package) >&2
  fi
  side_dir=$dir
  mkdir -p "$work/side-$side"
  cp "$(jar_in "$dir" varde-core)" "$work/side-$side/varde-core.jar"
  cp "$(jar_in "$dir" varde-workflow)" "$work/side-$side/varde-workflow.jar"
}
jars_of() { echo "$work/side-$1/varde-core.jar:$work/side-$1/varde-workflow.jar"; }

# Sets $harness_cp to the harness classpath (without the jars under test) for side $1, built in $2.
harness_cp=""
warnings=()
build_harness() {
  local side=$1 dir=$2 out_classes="$work/harness-$1"
  harness_cp="$classes:$libs"
  if [[ "$dir" == "$root" ]]; then return; fi
  cp -R "$classes" "$out_classes"
  if find "$root/varde-bench/src/main/java" -name '*.java' -print0 \
    | xargs -0 javac -nowarn -proc:none -d "$out_classes" -cp "$(jars_of "$side"):$libs" >"$work/harness-$side.log" 2>&1; then
    harness_cp="$out_classes:$libs"
    return
  fi
  grep -m 3 'error:' "$work/harness-$side.log" >&2 || tail -3 "$work/harness-$side.log" >&2
  warnings+=("Side $(echo "$side" | tr "[:lower:]" "[:upper:]") ran its own harness, because this tree's harness does not compile against its API. The numbers compare only if both harnesses run the same workload.")
  echo "==> WARNING: ${warnings[${#warnings[@]}-1]}" >&2
  (cd "$dir" && mvn "${mvn_quiet[@]}" -pl varde-bench -am package) >&2
  harness_cp="$dir/varde-bench/target/classes:$(libs_in "$dir/varde-bench/target/lib")"
}

# The working tree's own jars come out of the harness build, so only another ref can be built beside it
if [[ "$ref_a" == "WORKTREE" ]]; then wait "$harness_build"; fi
build_side a "$ref_a"; dir_a=$side_dir
if [[ "$ref_a" != "WORKTREE" ]]; then wait "$harness_build"; fi
libs=$(libs_in "$harness/lib")
# Same ref twice (an A/A run) reuses the jars
if [[ "$ref_b" == "$ref_a" ]]; then cp -R "$work/side-a" "$work/side-b"; dir_b=$dir_a; else build_side b "$ref_b"; dir_b=$side_dir; fi
build_harness a "$dir_a"; harness_a=$harness_cp
if [[ "$dir_b" == "$dir_a" ]]; then harness_b=$harness_a; else build_harness b "$dir_b"; harness_b=$harness_cp; fi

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
  local side=$1 i=$2 ref harness
  if [[ "$side" == a ]]; then ref=$ref_a; harness=$harness_a; else ref=$ref_b; harness=$harness_b; fi
  echo "==> Run $i, side $(echo "$side" | tr "[:lower:]" "[:upper:]") ($(label "$ref"))"
  VARDE_BENCH_CORE_LABEL="$(label "$ref")" VARDE_BENCH_GIT_COMMIT="$(commit "$ref")" \
    java -cp "$harness$(jars_of "$side")" io.github.khopland.varde.bench.VardeBenchmark \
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
java -cp "$classes:$libs$(jar_in "$root" varde-core):$(jar_in "$root" varde-workflow)" io.github.khopland.varde.bench.VardeBenchmark compare \
  --a="$(IFS=,; echo "${a_dirs[*]}")" --b="$(IFS=,; echo "${b_dirs[*]}")" \
  --label-a="$(label "$ref_a")" --label-b="$(label "$ref_b")" "${md_args[@]}" $fail || status=$?
for warning in "${warnings[@]+"${warnings[@]}"}"; do
  printf '\n> **Note:** %s\n' "$warning" >>"$out/compare.md"
done
if [[ -n "$markdown" ]]; then cp "$out/compare.md" "$markdown"; fi
echo
echo "Bundles and compare.md: $out"
exit $status
