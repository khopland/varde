# Releasing

Releases go to Maven Central through the [Central Portal](https://central.sonatype.com). Publishing a
GitHub release tagged `v<version>` starts [`.github/workflows/release.yml`](.github/workflows/release.yml),
which sets the poms to that version, runs every test, signs every artifact, uploads one bundle and attests where it was
built. The portal publishes it as soon as it validates, so publishing the GitHub release is the only approval.
A draft of the next release is always ready to publish.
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

5. **Pull requests.** Turn on *Settings → Actions → General → Allow GitHub Actions to create and approve pull requests*.
   Without it, `after-release` only pushes a branch, and its summary links to the page that opens the pull request.

## A release

1. **Publish the draft** on the [releases page](https://github.com/khopland/varde/releases). Read its notes first: they are what is
   under `## [Unreleased]` in [`CHANGELOG.md`](CHANGELOG.md), so change them there, not in the draft, which is written anew
   after every push to `main`.
2. **Merge the pull request** "move main past …", which opens once Maven Central serves the release.
   Until then, don't merge others that change the changelog, or their entries can end up in the released version's section.

### What the workflows do

- **`draft-release`** runs after every push to `main`. It commits the version's changelog section, `README.md` and
  `examples/*/pom.xml` to the branch `release/next`, one commit on top of `main`, and points the draft there. Publishing the
  draft tags that commit, so the tag and the documentation site have the right version, and `main` names it only once it is
  on Maven Central. There is no draft while `[Unreleased]` is empty.
- **The changelog picks the version.** Before 1.0, only `### Fixed` raises the patch version, and anything else or a
  **Breaking** entry the minor version, marked as a GitHub pre-release. From 1.0 on, **Breaking** raises the major version. For
  a higher version, such as 1.0.0, set it in the poms on `main` in a pull request:

  ```sh
  mvn versions:set -DnewVersion=1.0.0-SNAPSHOT -DprocessAllModules -DgenerateBackupPoms=false
  ```

- **`release`** starts when the draft is published. It fails on a tag that isn't `v` plus a release version, on a missing
  `## [<version>]` section in `CHANGELOG.md`, on a snapshot dependency, and on any failing test or Javadoc error. Central
  usually serves the release within half an hour of the workflow finishing. The `docs` workflow then adds the version to the
  documentation site, if GitHub Pages is on.
- **`after-release`** waits for Maven Central and opens the pull request for `main`: the commit of the tag with the date that
  the release came out, the next snapshot, `varde.api.baseline` (the version that CI compares the API with, and that the nightly
  failure lab runs next to `main`), and the checksums of new schema scripts in `released-scripts.txt`, so that a test fails if
  one changes later.

[`scripts/release.sh`](scripts/release.sh) has the parts that change files, and runs on your machine too.

When `main` later breaks the released API, set `varde.version` in the examples that need the new one back to the snapshot. The
next release sets it again.

### A dry run

A tag with a suffix, such as `v0.5.0-rc.1`, runs the whole release build (tests, Javadoc, signing) but uploads nothing:

```sh
gh release create v0.5.0-rc.1 --prerelease --target main --title "Varde 0.5.0-rc.1" --notes "A dry run"
```

### When something fails

- **`release`:** fix the cause. If nothing reached Maven Central, run *Actions → release → Run workflow* with the tag. If the
  fix is a commit, delete the release and its tag instead, and run `draft-release` for a new draft. Maven Central never
  accepts the same version twice, so if the upload went through, release a new patch version.
- **`after-release`:** run it again; it does nothing if `main` is past the release. It stops if a pull request changed the
  changelog on `main` after the draft was published. Then do it by hand:

  ```sh
  git switch -c release/after-0.5.0 origin/main
  git cherry-pick --no-commit v0.5.0        # later entries go under [Unreleased]
  scripts/release.sh move-on 0.5.0 2027-01-15
  ```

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
