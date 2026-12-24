#!/usr/bin/env bash
# Checks that the tests would notice a mistake: changes one thing at a time and runs the tests that say something about it.
#
#   scripts/mutate.sh sql  [options]     the claim statements, engine/sql/claim
#   scripts/mutate.sh java [options]     the engine's code, varde-core's package engine, with PIT
#
# It fails if no test notices a change and varde-junit/src/test/mutation/<kind>-changes-explained.txt gives no reason why
# that is fine. Everything takes hours, so name what you changed, or run the workflow `mutation`.
#
# Options:
#   --only=REGEX     only the changes (sql) or classes (java) that it finds, e.g. --only=claim/fair or --only='^Committer$'
#   --tests=NAMES    run only these test classes, to try a new one: --tests=HousekeeperTest,NodeOutageTest
#   --list           show what it would change, and stop
#   --threads=N      how many changes to try at the same time (default 2)
#   --shard=I/N      one part of N
#   --family=NAME    sql: the statements in engine/sql/NAME instead. The tests it runs are those about claims
#   --report=DIR     java: where PIT's report goes (default target/mutation)
set -euo pipefail
cd "$(dirname "$0")/.."

case "${1:-}" in
  sql) main=SqlMutations ;;
  java) main=JavaMutations ;;
  *) sed -n '2,19p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
esac
shift

mvn -B -ntp -q -Pmutate -pl varde-core,varde-junit test-compile dependency:build-classpath \
  -Dmdep.outputFile=target/mutate.classpath -Dmdep.includeScope=test
classes="$PWD/varde-junit/target/test-classes:$PWD/varde-core/target/test-classes"
classes+=":$PWD/varde-junit/target/classes:$PWD/varde-core/target/classes"
exec java -cp "$classes:$(cat varde-junit/target/mutate.classpath):$(cat varde-core/target/mutate.classpath)" \
  "io.github.khopland.varde.mutation.$main" "$@"
