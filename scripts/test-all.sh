#!/usr/bin/env bash
# Compiles and tests every module but varde-bench, as many at once as four CPU cores can take.
#
#   scripts/test-all.sh [--postgres 18.7.0] [--sql-only] [--coverage]
#
#   --postgres VERSION  the embedded Postgres to test on, instead of the one in pom.xml
#   --sql-only          only the modules with SQL of their own
#   --coverage          write what the tests covered to target/jacoco.exec
#
# Maven runs the tests of a module only when those of the modules it depends on are done. Here the streams below run beside each
# other instead. Within a stream, modules go one after the other. Logs are in target/test-all.
set -euo pipefail

postgres=""
sql_only=false
coverage=false
while [ $# -gt 0 ]; do
  case "$1" in
    --postgres) postgres="$2"; shift 2 ;;
    --sql-only) sql_only=true; shift ;;
    --coverage) coverage=true; shift ;;
    -h|--help) sed -n '2,12p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
done

cd "$(dirname "$0")/.."

# About equally long each. A new module goes in the shortest
if [ "$sql_only" = "true" ]; then
  streams="varde-workflow,varde-resilience varde-feed,varde-feed-test,varde-recurring"
  more="varde-feed-web" # which varde-feed-test needs
else
  streams="varde-spring-boot-starter,varde-ui,varde-micrometer,varde-feed-kafka,varde-feed-rabbitmq,varde-feed-sqs
    varde-workflow,varde-resilience,varde-feed,varde-feed-web
    varde-feed-test,varde-recurring,varde-opentelemetry,varde-kotlin,varde-compiler
    varde-quarkus,varde-quarkus-deployment,varde-quarkus-junit"
  more=""
  while IFS= read -r module; do
    case "$module" in varde-core|varde-junit|varde-bom|varde-bench) continue ;; esac
    if ! grep -qE "(^|[ ,])$module([ ,]|\$)" <<< "$streams"; then
      echo "$module is in no stream of $0, so its tests would not run" >&2
      exit 1
    fi
  done < <(sed -n 's/.*<module>\(.*\)<.*/\1/p' pom.xml)
fi

# In CI, this one tries another mirror when a download fails
mvn="${VARDE_MVN:-mvn}"
logs=target/test-all
rm -rf "$logs"
mkdir -p "$logs"

goals=(surefire:test)
if [ "$coverage" = "true" ]; then goals=(jacoco:prepare-agent surefire:test); fi
if [ -n "$postgres" ]; then goals+=("-Dembedded-postgres-binaries.version=$postgres"); fi

names=()
pids=()
# start <name> <modules> [maven arguments]
start() {
  local name=$1 modules=$2
  shift 2
  (
    begin=$SECONDS
    result=passed
    "$mvn" -B -ntp -fae -pl "$modules" "${goals[@]}" "$@" > "$logs/$name.log" 2>&1 || result=FAILED
    grep -aq 'Tests run: [1-9]' "$logs/$name.log" || result=FAILED # it found none
    echo "$modules $result in $((SECONDS - begin)) s"
    [ "$result" = passed ]
  ) &
  names+=("$name")
  pids+=("$!")
}

compile=(-B -ntp -q -T 1C -Pfast-compile test-compile install -DskipTests)
"$mvn" "${compile[@]}" -pl varde-junit -am
echo "Compiled varde-core and varde-junit in $SECONDS s"

# Their tests need nothing else, so they start while the rest compiles. The orders put long test classes first
start core varde-core -Dvarde.test.forks=4 -Dsurefire.runOrder=alphabetical
start junit varde-junit -Dvarde.test.forks=2 -Dsurefire.runOrder=reversealphabetical

failed=false
# shellcheck disable=SC2086 # one word for each stream
rest="$(printf '%s,' $streams)$more"
if "$mvn" "${compile[@]}" -pl "${rest%,}"; then
  echo "Compiled the rest after $SECONDS s"
  for stream in $streams; do
    start "${stream%%,*}" "$stream"
  done
else
  failed=true
fi

for i in "${!pids[@]}"; do
  if ! wait "${pids[$i]}"; then
    failed=true
    if [ -n "${GITHUB_ACTIONS:-}" ]; then echo "::group::${names[$i]}"; fi
    cat "$logs/${names[$i]}.log"
    if [ -n "${GITHUB_ACTIONS:-}" ]; then echo "::endgroup::"; fi
    grep -aE '<<< (FAILURE|ERROR)!|^\[ERROR\] +[A-Za-z]+(Test)?[.:]' "$logs/${names[$i]}.log" || true
  fi
done

tests=$(cat "$logs"/*.log | sed -n 's/^\[[A-Z]*\] Tests run: \([0-9]*\),.*Time elapsed.*/\1/p' | awk '{ n += $1 } END { print n + 0 }')
echo "$tests tests in $SECONDS s"
[ "$failed" = "false" ]
