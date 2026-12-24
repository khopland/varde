#!/usr/bin/env bash
# Tests examples/* against the modules in ~/.m2, all at the same time, the way a project of its own would use them. Install
# the modules first. Logs are in target/test-examples.
set -euo pipefail
cd "$(dirname "$0")/.."

mvn="${VARDE_MVN:-mvn}"
logs="$PWD/target/test-examples"
rm -rf "$logs"
mkdir -p "$logs"
# The first two versions in pom.xml that these patterns find, because asking Maven takes seconds
version=$(sed -n 's/^  <version>\(.*\)<.*/\1/p' pom.xml | head -1)
postgres=$(sed -n 's/.*<embedded-postgres-binaries.version>\(.*\)<.*/\1/p' pom.xml | head -1)
echo "Varde $version, Postgres $postgres"

names=()
pids=()
# start <name> <command>
start() {
  local name=$1
  shift
  (
    begin=$SECONDS
    result=passed
    "$@" > "$logs/$name.log" 2>&1 || result=FAILED
    echo "$name $result in $((SECONDS - begin)) s"
    [ "$result" = passed ]
  ) &
  names+=("$name")
  pids+=("$!")
}

# The test kit has to bring its own Postgres to other projects, for each of the six platforms
# shellcheck disable=SC2329 # start calls it
postgres_of_the_kit() {
  "$mvn" -B -ntp dependency:tree -f examples/quickstart -Dvarde.version="$version" -Dincludes=io.zonky.test.postgres \
    | tee "$logs/tree.txt"
  test "$(grep -c "io.zonky.test.postgres:.*:$postgres:" "$logs/tree.txt")" -eq 6
}

for example in examples/*/; do
  [ -f "$example/pom.xml" ] || continue
  start "$(basename "$example")" "$mvn" -B -ntp verify -f "$example" -Dvarde.version="$version"
done
start postgres-of-the-kit postgres_of_the_kit

failed=0
for i in "${!pids[@]}"; do
  if ! wait "${pids[$i]}"; then
    failed=1
    echo "=== ${names[$i]}"
    cat "$logs/${names[$i]}.log"
  fi
done
exit "$failed"
