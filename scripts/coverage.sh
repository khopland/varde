#!/usr/bin/env bash
# Prints how much of each module's code the tests ran, as a Markdown table. The numbers come from jacoco:report:
#
#   rm -f target/jacoco.exec
#   mvn -pl '!varde-bom' jacoco:prepare-agent surefire:test
#   mvn -pl '!varde-bom' jacoco:report && scripts/coverage.sh
#
# Tests of all modules count, whichever module they are in. varde-*/target/site/jacoco/index.html shows it line by line.
set -euo pipefail
cd "$(dirname "$0")/.."

shopt -s nullglob
reports=(varde-*/target/site/jacoco/jacoco.csv)
if [ ${#reports[@]} -eq 0 ]; then
  echo "No reports. Run the tests with jacoco:prepare-agent, and then jacoco:report." >&2
  exit 1
fi

echo "| Module | Lines | Branches |"
echo "|---|--:|--:|"
awk -F, '
  function share(covered, missed) {
    return covered + missed == 0 ? "–" : sprintf("%.1f%% of %d", 100 * covered / (covered + missed), covered + missed)
  }
  function row(name, id) {
    printf "| %s | %s | %s |\n", name, share(lines[id], missed_lines[id]), share(branches[id], missed_branches[id])
  }
  function count(id) {
    missed_branches[id] += $(NF - 7); branches[id] += $(NF - 6); missed_lines[id] += $(NF - 5); lines[id] += $(NF - 4)
  }
  FNR == 1 {
    if (module != "") row(module, module)
    module = FILENAME
    sub(/\/.*/, "", module)
    next
  }
  { count(module); count("all") }
  END { row(module, module); row("**All**", "all") }
' "${reports[@]}"
