#!/usr/bin/env bash
# The parts of a release that are only text. The workflows draft-release and after-release run them; see RELEASING.md.
#
#   scripts/release.sh next-version               the version that [Unreleased] in CHANGELOG.md calls for; nothing if it is empty
#   scripts/release.sh prepare <version>          point the changelog, README.md, docs and examples at the version
#   scripts/release.sh notes <version>            the version's changelog section, as notes for its GitHub release
#   scripts/release.sh move-on <version> [<date>] after the release: the next snapshot, the API to compare with, the released
#                                                 schema scripts, and the date it came out. Needs the tag v<version>
set -euo pipefail
cd "$(dirname "$0")/.."

repo=https://github.com/khopland/varde
number='[0-9]+\.[0-9]+\.[0-9]+'

# section <name> [<file>]: what is under "## [<name>]"
section() {
  awk -v v="## [$1]" 'index($0, "## [") == 1 { on = index($0, v) == 1; next } /^\[[^]]*\]: / { on = 0 } on' "${2:-CHANGELOG.md}"
}

last_version() {
  sed -nE "s/^## \[($number)\].*/\1/p" CHANGELOG.md | head -1
}

# Sets the group "v" of a Perl pattern to $version in each file, and fails if a file has no match
set_version() {
  local pattern=$1 file
  shift
  for file in "$@"; do
    version=$version perl -0pi -e '
      BEGIN { $pattern = shift }
      s/$pattern/$1$ENV{version}/gm or die "release.sh: no version found in $ARGV\n"' "$pattern" "$file"
  done
}

next_version() {
  local changes major minor patch next pom
  changes=$(section Unreleased)
  [[ "$changes" == *[![:space:]]* ]] || return 0
  IFS=. read -r major minor patch <<< "$(last_version)"
  if ((major > 0)) && grep -qF '**Breaking' <<< "$changes"; then
    next=$((major + 1)).0.0
  elif grep -qF '**Breaking' <<< "$changes" || [[ "$(grep '^### ' <<< "$changes" | sort -u)" != '### Fixed' ]]; then
    next=$major.$((minor + 1)).0
  else
    next=$major.$minor.$((patch + 1))
  fi
  # A higher version in the poms wins, which is how to ask for one, such as 1.0.0
  pom=$(sed -nE "s/^  <version>($number)-SNAPSHOT<.*/\1/p" pom.xml | head -1)
  printf '%s\n' "$next" "$pom" | sort -V | tail -1
}

prepare() {
  local version=$1 last
  last=$(last_version)
  version=$version last=$last today=$(date +%F) repo=$repo perl -0pi -e '
    s/^## \[Unreleased\]\n/## [Unreleased]\n\n## [$ENV{version}] - $ENV{today}\n/m or die "release.sh: no [Unreleased] section\n";
    s/^\[Unreleased\]: .*\n/[Unreleased]: $ENV{repo}\/compare\/v$ENV{version}...HEAD\n[$ENV{version}]: $ENV{repo}\/compare\/v$ENV{last}...v$ENV{version}\n/m
      or die "release.sh: no [Unreleased] link\n"' CHANGELOG.md
  set_version '(<artifactId>varde-bom<\/artifactId>\s*<version>)[^<]*' README.md
  set_version '(varde-bom:)[^"]*' README.md
  set_version '(<varde\.version>)[^<]*' examples/*/pom.xml
  set_version '(^  version: )\S+' docs/admin-openapi.yaml
  set_version '(^Varde )\S+(?= is running as node)' docs/operations.md
  set_version '(placeholder: Varde )[^,]+' .github/ISSUE_TEMPLATE/bug.yml
}

# Links to files of the repository lead to the files of that version
notes() {
  section "$1" | sed -E "s#\]\(([A-Za-z][A-Za-z./-]*[)\#])#]($repo/blob/v$1/\1#g"
}

move_on() {
  local version=$1 date=${2:-} tag=v$1 released=varde-spring-boot-starter/src/test/resources/released-scripts.txt
  local major minor patch scripts
  # Git can merge an entry that main got after the release into the section of the release
  if ! diff <(git show "$tag:CHANGELOG.md" | section "$version" -) <(section "$version") >&2; then
    echo "release.sh: [$version] in CHANGELOG.md is not what $tag has. Move later entries to [Unreleased]." >&2
    exit 1
  fi
  if [[ -n "$date" ]]; then
    version=$version date=$date perl -pi -e 's/^(## \[\Q$ENV{version}\E\] - ).*/$1$ENV{date}/' CHANGELOG.md
  fi
  set_version '(<varde\.api\.baseline>)[^<]*' pom.xml

  # From the tag, as main may have scripts by now that no release has
  scripts=$(mktemp -d)
  git archive "$tag" | tar -x -C "$scripts"
  for db in "$scripts"/varde-*/src/main/resources/io/github/khopland/varde/db; do
    (cd "$db" && shasum -a 256 V*.sql)
  done | sort -k2 | { grep -vxFf "$released" || true; } > "$scripts/new"
  cat "$scripts/new" >> "$released"
  rm -rf "$scripts"

  # The lowest version that can come next. draft-release picks a higher one if the changelog calls for it
  IFS=. read -r major minor patch <<< "$version"
  "${VARDE_MVN:-mvn}" -B -ntp -q org.codehaus.mojo:versions-maven-plugin:2.19.1:set \
    -DnewVersion="$major.$minor.$((patch + 1))-SNAPSHOT" -DprocessAllModules -DgenerateBackupPoms=false
}

command=${1:-}
if [[ "$command" != next-version && ! "${2:-}" =~ ^$number$ ]]; then
  sed -n '2,/^set /{/^#/p;}' "$0" >&2
  exit 2
fi
case "$command" in
  next-version) next_version ;;
  prepare) prepare "$2" ;;
  notes) notes "$2" ;;
  move-on) move_on "$2" "${3:-}" ;;
  *) echo "Unknown command: $command" >&2; exit 2 ;;
esac
