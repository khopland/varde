#!/usr/bin/env bash
# Builds examples/shop as a GraalVM native image, runs it against a real Postgres, and uses what needs reflection, proxies or
# resources: a workflow, topics, a feed, a schedule, the dashboard and metrics. It does so in the schema "varde", and in another one.
#
# Usage:
#   mvn install -DskipTests            # the image is built from the modules in the local repository
#   GRAALVM_HOME=... scripts/native-image.sh [--run-only]
#
# Needs a GraalVM for Java 25, Docker, curl and jq. The build takes some minutes and about 6 GB of memory. --run-only takes the
# image that is there. To check the script itself, let SHOP="java -jar examples/shop/target/varde-shop-0.1.0-SNAPSHOT.jar"
# run the example on the JVM.
set -euo pipefail
cd "$(dirname "$0")/.."

if [ "${1:-}" != "--run-only" ]; then
  # The version of the modules here. The example itself names the last release, or the next one just before that is out
  version=$(sed -n 's/^  <version>\(.*\)<.*/\1/p' pom.xml | head -1)
  JAVA_HOME="${GRAALVM_HOME:?Set GRAALVM_HOME to a GraalVM for Java 25}" \
    mvn -B -ntp -Pnative -DskipTests clean native:compile -f examples/shop -Dvarde.version="$version"
fi
read -ra shop <<< "${SHOP:-examples/shop/target/varde-shop}"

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
  tail -60 "$work/shop.log" >&2
  exit 1
}

# eventually <what it waits for> <command...>
eventually() {
  local what="$1"; shift
  for _ in $(seq 150); do
    if "$@" >/dev/null 2>&1; then return; fi
    kill -0 "$app" 2>/dev/null || fail "the shop stopped while waiting for: $what"
    sleep 0.2
  done
  fail "$what"
}

# answers <what> <address> <jq condition>: the answer is 200, and the condition holds for its JSON
answers() {
  curl -fsS -m 10 -H 'Authorization: Bearer demo' "$2" -o "$work/answer" || fail "$1: $2"
  jq -e "$3" "$work/answer" >/dev/null || fail "$1: $(head -c 600 "$work/answer")"
}

# press <address>: as a button in the dashboard does
press() {
  curl -fsS -m 10 -X POST -H 'Authorization: Bearer demo' -H 'X-Varde-Csrf: 1' "$1" >/dev/null || fail "$1"
}

place() {
  curl -fsS "$web/orders" -H 'Content-Type: application/json' \
    -d "{\"product\": \"kettle\", \"email\": \"ada@example.com\", \"cents\": $1}" | jq -er .id
}

status_is() {
  curl -fsS "$web/orders/$1" | jq -e --arg status "$2" '.order.status == $status'
}

postgres="$(docker run -d --rm -e POSTGRES_USER=shop -e POSTGRES_PASSWORD=shop -p 127.0.0.1::5432 postgres:17)"
database="$(docker port "$postgres" 5432 | head -1)"
until docker exec "$postgres" pg_isready -q -h 127.0.0.1 -U shop; do sleep 0.2; done

web="http://127.0.0.1:${WEB_PORT:-18080}"
ui="http://127.0.0.1:${UI_PORT:-18085}"
for schema in varde other_schema; do
  SPRING_DATASOURCE_URL="jdbc:postgresql://$database/shop" SPRING_DATASOURCE_USERNAME=shop SPRING_DATASOURCE_PASSWORD=shop \
    "${shop[@]}" "--server.port=${web##*:}" "--varde.ui.port=${ui##*:}" "--varde.schema=$schema" > "$work/shop.log" 2>&1 &
  app=$!
  eventually "the application is healthy" curl -fsS "$web/actuator/health"
  echo "[$schema] $(grep -o 'Started .*' "$work/shop.log")"

  # A workflow with topics, signals and a step that charges. The payment provider fails one time in five, so it retries too
  order="$(place 4900)"
  eventually "the order is shipped" status_is "$order" SHIPPED
  # The card is declined, and what was done is undone
  eventually "the expensive order is refused" status_is "$(place 200000)" REFUSED

  # It is in the feed that others read, and has been sent to the accounts
  published() { curl -fsS "$web/feeds/shipped-orders" | jq -e --arg id "$order" '.events[] | select(.key == $id).payload.product == "kettle"'; }
  eventually "the shipped order is in the feed" published
  eventually "the accounts know the order" grep -q "To the accounts: 4900 cents for order $order" "$work/shop.log"

  # The dashboard, with a task that stays because its topic is paused
  answers "capabilities" "$ui/api/capabilities" '.flow and .recurring'
  curl -fsS "$ui/" -o "$work/index.html" || fail "the dashboard's page"
  script="$(grep -o 'assets/index-[^"]*\.js' "$work/index.html" | head -1)"
  curl -fsS "$ui/$script" -o /dev/null || fail "the dashboard's script"
  press "$ui/api/topics/customer-mail/pause"
  order="$(place 4900)"
  eventually "the second order is shipped" status_is "$order" SHIPPED
  waiting() { curl -fsS -H 'Authorization: Bearer demo' "$ui/api/topics/customer-mail/tasks?state=READY&limit=5" | jq -e 'length > 0'; }
  eventually "a mail waits" waiting
  answers "tasks" "$ui/api/topics/customer-mail/tasks?state=READY&limit=5" '.[0].taskId'
  task="$(jq -r '.[0].taskId' "$work/answer")"
  answers "a task" "$ui/api/tasks/$task" '.. | strings | select(contains("ada@example.com"))'
  answers "why it waits" "$ui/api/tasks/$task/explain" 'length > 0'
  answers "its lineage" "$ui/api/tasks/$task/lineage" 'length > 0'
  press "$ui/api/topics/customer-mail/resume"
  answers "topics" "$ui/api/topics" 'map(.name) | index("customer-mail") and index("warehouse")'
  answers "health" "$ui/api/health" '.status == "UP"'
  answers "nodes" "$ui/api/nodes" '.[0].name'
  answers "schedules" "$ui/api/schedules" '.[0].name == "sales-report"'
  answers "snapshots" "$ui/api/snapshots" 'length > 0'
  answers "feeds" "$ui/api/feeds" '.[0] | .feedName == "shipped-orders-to-accounts" and .itemsIngested >= 1'
  answers "a feed" "$ui/api/feeds/shipped-orders-to-accounts" 'length > 0'
  answers "batches" "$ui/api/batches?running=false&limit=10" 'type == "array"'
  answers "workflows" "$ui/api/flows/counts" '.[0].counts.COMPLETED >= 2'
  answers "runs" "$ui/api/flows/runs?limit=5" '.[0].id'
  answers "a run" "$ui/api/flows/runs/$(jq -r '.[0].id' "$work/answer")" '.. | strings | select(contains("charge"))'

  curl -fsS "$web/actuator/prometheus" -o "$work/metrics" || fail "metrics"
  for metric in varde_task varde_feed varde_workflow hikaricp jvm_memory; do
    grep -q "^$metric" "$work/metrics" || fail "no metrics that start with $metric"
  done

  # A shutdown ends by itself and in order
  kill -TERM "$app"
  code=0; wait "$app" || code=$?
  app=""
  [ "$code" -eq 143 ] || [ "$code" -eq 0 ] || fail "the shop ended with $code"
  # Tomcat sometimes logs an error when a shutdown closes its port. That is no fault of the image
  if grep -E 'MissingReflection|MissingResource|MissingJNI|UnsupportedFeature| ERROR ' "$work/shop.log" |
    grep -v 'Acceptor .*Socket accept failed'; then fail "errors in the log"; fi
  echo "[$schema] works"
done
