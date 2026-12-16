#!/usr/bin/env bash
# Runs Maven with the configured MAVEN_ARGS (which mirrors Central to Google's GCS mirror).
# If artifact or plugin resolution fails (for example, a brand-new Maven Central release not
# yet synced to the GCS mirror), clears negative cache markers and retries once directly
# against Maven Central without -gs.
set -euo pipefail

log_file=$(mktemp)
trap 'rm -f "$log_file"' EXIT

set +e
mvn "$@" 2>&1 | tee "$log_file"
rc=${PIPESTATUS[0]}
set -e

if [ "$rc" -eq 0 ]; then
  exit 0
fi

# Never retry offline runs, non-resolution failures (e.g. compile/test errors), or after
# central-publishing has started uploading a release bundle.
if [[ " ${MAVEN_ARGS:-} " == *" -o "* ]]; then
  exit "$rc"
fi
if grep -qE 'central-publishing|Publishing bundle|Uploading bundle' "$log_file"; then
  exit "$rc"
fi
if ! grep -qE 'Could not (find|resolve|transfer)|Non-resolvable (parent|import) POM|could not be resolved|status code: 404' "$log_file"; then
  exit "$rc"
fi

echo "::warning::Maven resolution failed against the GCS mirror; retrying directly against Maven Central." >&2

# Strip -gs / --global-settings from MAVEN_ARGS so Maven falls back to repo.maven.apache.org.
fallback_args=()
read -r -a current_args <<< "${MAVEN_ARGS:-}"
i=0
while [ "$i" -lt "${#current_args[@]}" ]; do
  if [ "${current_args[$i]}" = "-gs" ] || [ "${current_args[$i]}" = "--global-settings" ]; then
    i=$((i + 2))
    continue
  fi
  fallback_args+=("${current_args[$i]}")
  i=$((i + 1))
done

repo_local="$HOME/.m2/repository"
for arg in "$@"; do
  case "$arg" in
    -Dmaven.repo.local=*) repo_local="${arg#-Dmaven.repo.local=}" ;;
  esac
done

if [ -d "$repo_local" ]; then
  find "$repo_local" \( -name '*.lastUpdated' -o -name '_remote.repositories' \) -delete
fi

MAVEN_ARGS="${fallback_args[*]}" exec mvn "$@"
