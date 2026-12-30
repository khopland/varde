# Releasing

Releases go to Maven Central through the [Central Portal](https://central.sonatype.com). Publishing a
GitHub release tagged `v<version>` starts [`.github/workflows/release.yml`](.github/workflows/release.yml),
which sets the poms to that version, runs every test, signs every artifact, uploads one bundle and attests where it was
built. The portal publishes it as soon as it validates, so publishing the GitHub release is the only approval.
The poms on `main` always carry the next snapshot.

## One-time setup

1. **Namespace.** The `io.github.khopland` namespace is verified on the Central Portal with the
   `khopland` GitHub account, and covers the `io.github.khopland.varde` group.
2. **Token.** In the portal, under *View Account*, generate a user token (or reuse an existing one).
3. **Signing key.** Use a GPG key whose public half is on a keyserver Central checks, such as
   `keys.openpgp.org`. To make a new one:

   ```sh
   gpg --quick-gen-key 'Varde releases' ed25519 sign 3y
   gpg --keyserver keys.openpgp.org --send-keys <key id>
   ```

4. **Secrets.** Add these as repository secrets (*Settings → Secrets and variables → Actions*):

   | Secret | Value |
   |---|---|
   | `CENTRAL_USERNAME` | The token's username |
   | `CENTRAL_TOKEN` | The token's password |
   | `GPG_PRIVATE_KEY` | The armored secret key: `gpg --armor --export-secret-keys <key id>` |
   | `GPG_PASSPHRASE` | Its passphrase |

## A release

1. **Update the changelog** in a pull request. Move what is under `## [Unreleased]` in
   [`CHANGELOG.md`](CHANGELOG.md) to a new section for the version, with the date, leave
   `[Unreleased]` empty, and update the links at the bottom:

   ```markdown
   ## [Unreleased]

   ## [0.2.0] - 2027-01-15

   ### Added
   ...

   [Unreleased]: https://github.com/khopland/varde/compare/v0.2.0...HEAD
   [0.2.0]: https://github.com/khopland/varde/compare/v0.1.0...v0.2.0
   ```

   Before 1.0, a break or a new feature raises the minor version and a fix the patch version.
   Keep `[Unreleased]` up to date as pull requests merge, so this step is only a move.
   In the same pull request, point the BOM snippet in `README.md` and `varde.version` in `examples/*/pom.xml` at the new
   version. The tag and the documentation site keep these files as they are at the release. CI tests the examples against
   the modules in the repository, so it passes before the version is on Maven Central. Until then, the snippet on `main`
   doesn't work, so publish soon after merging.
2. **Publish a GitHub release** on `main` with the tag `v<version>` and the version's changelog section as its notes. Before
   1.0, mark it as a GitHub pre-release. This does all of it, and makes the links in the notes lead to the files of that
   version:

   ```sh
   git switch main && git pull
   version=0.4.0
   awk -v v="## [$version]" 'index($0, "## [") == 1 { on = index($0, v) == 1; next } on' CHANGELOG.md |
     sed -E "s#\]\(([A-Za-z][A-Za-z./-]*[)\#])#](https://github.com/khopland/varde/blob/v$version/\1#g" > target/notes.md
   gh release create "v$version" --prerelease --target main --title "Varde $version" --notes-file target/notes.md
   ```

   A tag with a suffix, such as `v0.4.0-rc.1`, runs the whole release build (tests, Javadoc, signing) but
   uploads nothing, so it is a free dry run and needs no changelog section.
3. **Wait for the release workflow.** It fails on a tag that isn't `v` plus a release version, on a
   missing `## [<version>]` section in `CHANGELOG.md`, on a snapshot dependency, and on any failing
   test or Javadoc error. Central usually serves the release within half an hour of the workflow
   finishing.
   When it has finished, the `docs` workflow adds the version to the documentation site, if GitHub Pages is on.
4. **Move `main` past the release** in a pull request:
   - set the next snapshot, for example `0.5.0-SNAPSHOT` after 0.4.0:

     ```sh
     mvn versions:set -DnewVersion=0.5.0-SNAPSHOT -DprocessAllModules -DgenerateBackupPoms=false
     ```

   - set `varde.api.baseline` in `pom.xml` to the release, which CI compares the API with, and which the nightly failure
     lab runs next to `main`;
   - if the release has new schema scripts, add them to `released-scripts.txt`, so that a test fails if one changes later:

     ```sh
     for db in varde-*/src/main/resources/io/github/khopland/varde/db; do (cd "$db" && shasum -a 256 V*.sql); done |
       sort -k2 | grep -vxFf varde-spring-boot-starter/src/test/resources/released-scripts.txt \
       >> varde-spring-boot-starter/src/test/resources/released-scripts.txt
     ```

   When `main` later breaks the released API, set `varde.version` in the examples that need the new one back to the snapshot,
   and say in their `README.md` that `mvn install` comes first.

**If the release workflow fails**, fix the cause. If nothing reached Maven Central, run *Actions →
release → Run workflow* with the tag, or delete the release and its tag and publish it again. Maven
Central never accepts the same version twice, so if the upload went through, release a new patch
version instead.

## The monthly limits

Maven Central [limits](https://central.sonatype.org/publish/maven-central-publishing-limits/) what an organization publishes in
a calendar month. The [Usage Center](https://central.sonatype.com/publishing/usage) shows the limits and what is used. In
December 2026 they were 1,000 files, 80 MB and 7 releases, for all of `io.github.khopland` together, not only Varde.

Every artifact goes up as four files: the file, its `.asc` signature, and its MD5 and SHA-1 checksums. The `release` profile
leaves out the optional SHA-256 and SHA-512 checksums, which would make it six. A Varde release has 53 artifacts (a jar, sources
jar, Javadoc jar, CycloneDX SBOM and pom for each of the 10 library modules, plus the `varde-parent` pom and SBOM and the
`varde-bom` pom), so it costs 212 files and about 7 MB: four releases a month fit if nothing else is published. A new library
module adds 20 files to every release.

The first month over a limit starts a grace period of 30 days. After it, Central refuses a release that would keep the month over
that limit. The grace period starts afresh after two months in a row below the limits. An open source project can ask
<central-support@sonatype.com> for higher limits: give the organization, the namespace, what the project is, how often it
releases and why, and whether that will go on.

To stay under them, try a release with a `-rc` tag first, which uploads nothing, and batch fixes into fewer releases.

## Checking the release build locally

The `release` profile builds the sources and Javadoc jars, signs everything and bundles it. To try
it without signing or uploading, set a release version in a copy of the repository and run:

```sh
mvn -Prelease verify -DskipTests -Dgpg.skip
```

The enforcer in the profile fails on a snapshot version or a snapshot dependency.

## What is published

Every module in the default build except `varde-bench`: `varde-parent`, `varde-bom` and the
library modules. `examples/` is not part of the build and is never
published.
