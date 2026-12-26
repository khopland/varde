#!/usr/bin/env bash
# Builds examples/quarkus as a GraalVM native image, runs it against a real Postgres, and uses what needs reflection, proxies or
# resources: topics, a workflow, a schedule, the dashboard, metrics and the health check. It does so in the schema "varde", and in
# another one.
#
# Usage:
#   mvn install -DskipTests            # the image is built from the modules in the local repository
#   GRAALVM_HOME=... scripts/native-image-quarkus.sh [--run-only]
#
# Needs a GraalVM for Java 25 (25.0.4 or later), Docker, curl and jq. The build takes some minutes and about 6 GB of memory.
# --run-only takes the image that is there. To check the script itself, let
# APP="java -jar examples/quarkus/target/quarkus-app/quarkus-run.jar" run the example on the JVM.
set -euo pipefail
cd "$(dirname "$0")/.."

if [ "${1:-}" != "--run-only" ]; then
  version=$(sed -n 's/^  <version>\(.*\)<.*/\1/p' pom.xml | head -1)
  export GRAALVM_HOME="${GRAALVM_HOME:?Set GRAALVM_HOME to a GraalVM for Java 25}"
  JAVA_HOME="$GRAALVM_HOME" "${VARDE_MVN:-mvn}" -B -ntp -DskipTests clean package -f examples/quarkus -Dvarde.version="$version" \
    -Dquarkus.native.enabled=true -Dquarkus.package.jar.enabled=false -Dquarkus.native.native-image-xmx=6g
fi
read -ra command <<< "${APP:-examples/quarkus/target/varde-quarkus-example-0.1.0-SNAPSHOT-runner}"

work="$(mktemp -d)"
postgres=""
app=""
cleanup() {
  [ -z "$app" ] || kill -9 "$app" 2>/dev/null || true
  [ -z "$postgres" ] || docker rm -fv "$postgres" >/dev/null
  rm -rf "$work"
}
trap cleanup EXIT

fail() {
  echo "FAILED: $1" >&2
  grep -avE "^[[:space:]]+at " "$work/app.log" | tail -60 >&2
  exit 1
}

# eventually <what it waits for> <command...>
eventually() {
  local what="$1"; shift
  for _ in $(seq 150); do
    if "$@" >/dev/null 2>&1; then return; fi
    kill -0 "$app" 2>/dev/null || fail "the application stopped while waiting for: $what"
    sleep 0.2
  done
  fail "$what"
}

# answers <address> <jq condition>: the answer is 200, and the condition holds for its JSON
answers() {
  curl -fsS -m 10 "$web$1" -o "$work/answer" || fail "$1"
  jq -e "$2" "$work/answer" >/dev/null || fail "$1: $(head -c 600 "$work/answer")"
}

# post <path> <JSON>
post() {
  curl -fsS -m 10 "$web$1" -H 'Content-Type: application/json' -H 'X-Varde-Csrf: 1' -d "$2" >/dev/null || fail "$1"
}

status_is() {
  [ "$(curl -fsS -m 10 "$web/orders/$1")" = "$2" ]
}

postgres="$(docker run -d --rm -e POSTGRES_USER=orders -e POSTGRES_PASSWORD=orders -p 127.0.0.1::5432 postgres:17)"
database="$(docker port "$postgres" 5432 | head -1)"
until docker exec "$postgres" pg_isready -q -h 127.0.0.1 -U orders; do sleep 0.2; done

web="http://127.0.0.1:${WEB_PORT:-18090}"
for schema in varde other_schema; do
  QUARKUS_DATASOURCE_JDBC_URL="jdbc:postgresql://$database/orders" QUARKUS_DATASOURCE_USERNAME=orders \
    QUARKUS_DATASOURCE_PASSWORD=orders QUARKUS_HTTP_PORT="${web##*:}" QUARKUS_VARDE_SCHEMA="$schema" \
    "${command[@]}" > "$work/app.log" 2>&1 &
  app=$!
  eventually "the application is healthy" curl -fsS "$web/q/health"
  echo "[$schema] $(grep -ao 'started in [0-9.]*s' "$work/app.log")"

  # A task that updates the order as it commits, and pushes another that sends the receipt
  order() { echo "{\"id\": \"$schema-$1\", \"email\": \"ada@example.com\", \"cents\": 4200}"; }
  post /orders "$(order 1)"
  eventually "the order is fulfilled" status_is "$schema-1" FULFILLED
  eventually "the receipt is sent" grep -aq "Receipt for order $schema-1" "$work/app.log"

  # A workflow that waits for a signal
  post /orders/returns "$(order 1)"
  post "/orders/returns/$schema-1/parcel" '{"undamaged": false}'
  eventually "half is paid back" sh -c "curl -fsS '$web/orders/returns/$schema-1' | jq -e '.cents == 2100'"

  # The dashboard, with a task that stays because its topic is paused, and a schedule that is run now
  curl -fsS "$web/varde/" -o "$work/index.html" || fail "the dashboard's page"
  script="$(grep -o 'assets/index-[^"]*\.js' "$work/index.html" | head -1)"
  curl -fsS "$web/varde/$script" -o /dev/null || fail "the dashboard's script"
  answers /varde/api/capabilities '.flow and .recurring'
  post /varde/api/topics/receipt/pause '{}'
  post /orders "$(order 2)"
  waiting() { curl -fsS "$web/varde/api/topics/receipt/tasks?state=READY&limit=5" | jq -e 'length > 0'; }
  eventually "a receipt waits" waiting
  answers "/varde/api/topics/receipt/tasks?state=READY&limit=5" '.[0].taskId'
  task="$(jq -r '.[0].taskId' "$work/answer")"
  answers "/varde/api/tasks/$task" ".. | strings | select(contains(\"$schema-2\"))"
  answers "/varde/api/tasks/$task/explain" 'length > 0'
  answers "/varde/api/tasks/$task/lineage" 'length > 0'
  post /varde/api/topics/receipt/resume '{}'
  eventually "the second receipt is sent" grep -aq "Receipt for order $schema-2" "$work/app.log"
  post /varde/api/schedules/daily-report/run-now '{}'
  eventually "the report is made" grep -aq "orders so far" "$work/app.log"
  answers /varde/api/topics 'map(.name) | index("order-fulfillment") and index("receipt")'
  answers /varde/api/health '.status == "UP"'
  answers /varde/api/nodes '.[0].name'
  answers /varde/api/schedules '.[0].name == "daily-report"'
  answers /varde/api/snapshots 'length > 0'
  answers "/varde/api/batches?running=false&limit=10" 'type == "array"'
  answers /varde/api/flows/counts '.[0].counts.COMPLETED >= 1'
  answers "/varde/api/flows/runs?limit=5" '.[0].id'
  answers "/varde/api/flows/runs/$(jq -r '.[0].id' "$work/answer")" '.. | strings | select(contains("refund"))'
  answers /q/health '.checks | map(.name) | index("Varde")'

  curl -fsS "$web/q/metrics" -o "$work/metrics" || fail "metrics"
  for metric in varde_task varde_workflow; do
    grep -q "^$metric" "$work/metrics" || fail "no metrics that start with $metric"
  done

  # A shutdown ends by itself and in order
  kill -TERM "$app"
  code=0; wait "$app" || code=$?
  app=""
  [ "$code" -eq 143 ] || [ "$code" -eq 0 ] || fail "the application ended with $code"
  if grep -aE 'MissingReflection|MissingResource|MissingJNI|UnsupportedFeature| ERROR ' "$work/app.log"; then fail "errors in the log"; fi
  echo "[$schema] works"
done
