# Development

You need JDK 25 and Maven 3.9 or later. `varde-ui` also needs Node 20.19 or later to build the dashboard; pass
`-DskipFrontend=true` to skip it. Tests start their own Postgres, so Docker is optional.

```bash
mvn install                                           # build and test everything
mvn install -DskipTests -DskipFrontend=true           # just build
mvn -pl varde-junit -am install -DskipTests           # then run one test:
mvn -pl varde-junit test -Dtest=VardeTesterTest
scripts/test-all.sh                                   # compile and test all modules but varde-bench, in about a minute
scripts/test-examples.sh                              # after mvn install
scripts/ci-local.sh                                   # what CI runs, before you push
```

Main code compiles with `-Werror`, Error Prone and NullAway. Packages are `@NullMarked`, so mark what may be null with
`@Nullable`.

## Where tests go

| Kind | Where |
|---|---|
| Statements and internals | `varde-core/src/test` |
| Engine behaviour through the public API | `varde-junit/src/test` (it can use both the engine and the test kit) |
| A module's own behaviour | That module |
| The dashboard's own logic | `varde-ui/frontend`: `npm test`, or `npm run dev:fixtures` to try it without a server |
| The dashboard against a server | [`varde-ui/src/browser-test`](#the-dashboard-in-a-browser) |

A new statement goes in a file under `engine/sql/<family>`. `SqlResourcesTest` fails if a file is unused, and a hot
statement belongs in `HotStatementPlanTest`.

## The dashboard in a browser

`DashboardBrowserTest` builds the dashboard and opens it in a headless Chromium, against a real server and database. As an
operator it opens every page and changes things. As a viewer it presses every button that can be pressed, and fails if one of
them changes anything or if a payload reaches the browser. It fails on every error in the browser's console too.

```bash
mvn verify -Pbrowser -pl varde-ui -am
```

The first run downloads Playwright and its browser, about 350 MB. The ordinary build leaves all of this out. Screenshots of
every page end up in `varde-ui/target/browser`: the operator's are dark, the viewer's light. A new page goes in the test's
`PAGES`.

## Coverage

The summary of the `build` workflow shows how much of each module's code the tests ran, and keeps the reports that show it line
by line. It counts the tests of all modules together, because those in `varde-junit` run the engine. No share is required. To
see it yourself:

```bash
rm -f target/jacoco.exec
mvn -pl '!varde-bom' jacoco:prepare-agent surefire:test    # after a build; or name one module
mvn -pl '!varde-bom' jacoco:report && scripts/coverage.sh
open varde-core/target/site/jacoco/index.html
```

A line that ran is not a line that is checked. For that, see the next section.

## Would the tests notice?

`scripts/mutate.sh` changes one thing at a time, such as a `<` into a `<=`, and runs the tests that say something about it. If
none of them fails, the change *survived*, and the tests would miss that mistake.

```bash
scripts/mutate.sh sql --only=claim/fair                 # the claim statements, in engine/sql/claim
scripts/mutate.sh java --only='^Committer$'             # the engine's code, with PIT
scripts/mutate.sh java --only='^Committer$' --tests=TaskStoreTest,FailoverTest    # quicker, while you write a test
```

A change that survives needs one of two things:

- **A test**, if the change breaks something that a user, or another part of the engine, relies on.
- **A reason**, in `sql-changes-explained.txt` or `java-changes-explained.txt` in `varde-junit/src/test/mutation`, if it doesn't:
  the result is the same, or only a bit slower.

The script fails if a surviving change has no reason, and also if a reason is no longer needed. All of it takes hours, so no
pull request runs it. Run it for the statement or class that you change, and start the workflow `mutation` before a release or
after a larger change.

## Schema changes

Every module's DDL lives in `src/main/resources/io/github/khopland/varde/db/`, so one Flyway location holds all of them.
Versions are numbered across all modules: a new script takes the next version no module uses yet, whichever module it
belongs to, ends by inserting its row into `varde.schema_version`, and gets a Liquibase changelog of the same name in
`db/liquibase/changes/`. A module lists its scripts in its `SchemaScripts` implementation, registered in
`META-INF/services`. `VardeSchemaMigrationTest` in the starter checks that the built-in migrator, Flyway and Liquibase
create the same schema, and lists every table.

From 0.3.0 on, a release has to work with the tables of the release before it, and both have to run side by side during a
deploy:

- **A released script never changes.** Flyway refuses a changed one, and the built-in migrator would not run it again.
  `released-scripts.txt` in the starter's tests holds their checksums.
- **Add first, remove later.** One release adds the new column or table and writes both, and only a later one drops the old.
  A new column is nullable or has a default, so that older nodes can go on inserting.
- **`needs` tells who can still work with the tables.** A script that only adds repeats the `needs` of the module's script
  before it. A script that older code cannot live with has its own version there. A node that does not know that script
  refuses to start, and says why.
- **Keep locks short.** Nodes run while a script does. Fill a big table in batches from housekeeping, not in the script, and
  mention in the changelog when an index takes long to build on a large queue.

## Flaky tests

Test JVMs are sized for two CPUs (`-Dvarde.test.cpus=N` to change it), like the CI runners. Pull requests also repeat
changed test classes 10 times on one CPU. To do that yourself:

```bash
scripts/flake-hunt.sh 10 varde-junit 'VardeTesterTest,AdminBulkSelectorTest'  # runs, modules, optional test filter
scripts/flake-hunt.sh --lanes 4 10 varde-junit VardeTesterTest                # four runs at a time
FLAKE_HUNT_HOGS=$(sysctl -n hw.ncpu) scripts/flake-hunt.sh 5 varde-junit      # macOS: keep every core busy too
scripts/ci-local.sh --runs 10 --docker                                        # in a 2-CPU Linux container
```

## Random state-machine test

`SqlStateMachineRandomTest` runs random operations against a reference model and compares every row. A normal build runs
48 fixed seeds of 300 steps, a pull request that changes `varde-core` 25 fresh seeds of 2,000, and the nightly job 200. A
failure prints the seed and step to replay:

```bash
mvn -pl varde-junit test -Dtest=SqlStateMachineRandomTest -Dvarde.random.seeds=<seed> -Dvarde.random.steps=<step>
mvn -pl varde-junit test -Dtest=SqlStateMachineRandomTest -Dvarde.random.seeds=count:50 -Dvarde.random.steps=2000
```

## The failure lab

`FailureLab` in `varde-bench` runs nodes in processes of their own on a real Postgres and breaks things at random, several at
once. Meanwhile it pushes `SINGULAR`, `FAIR` and `FIFO` tasks, batches, follow-ups and workflows. Then it checks that every task
took effect exactly once, in the order of its key and never beside more than its key allows, that every batch and workflow
completed, that workflows slept when they should, and that every node works again without help.

| Fault | What happens |
|---|---|
| `killed`, `stopped`, `frozen` | The node's process ends at once, ends as in a deploy, or stands still |
| `network silent`, `network slow`, `network cut` | Nothing gets through to Postgres, all of it late, or every connection ends |
| `answers lost` | Postgres commits, but the connection ends before its answer is through |
| `listen silent`, `listen cut` | The same for the `LISTEN` connection alone |
| `pool taken` | Something else in the application takes every connection of the pool and keeps them |
| `clock set` | The node's clock is set, up to two hours ahead or behind, and stays like that |
| `postgres crashed` | Every process of the server ends at once, and it starts again up to 6 seconds later |
| `postgres failed over` | With `--standby`: the standby loses touch, the server crashes, and the standby takes over up to 6 seconds later. Until then it refuses writes |

```bash
mvn -pl varde-bench package -DskipTests
java -cp varde-bench/target/varde-bench.jar io.github.khopland.varde.bench.lab.FailureLab --duration=5m --nodes=3 --seed=1
```

It prints every fault and how long nodes took to recover, and ends with exit code 1 if anything went wrong. It counts only the
faults that it saw happen: the node has to say that it got every connection, or what its clock says now. `--faults="clock
set,pool taken"` breaks only these things. `--dir` keeps the nodes' logs and the database for a closer look. `--other-version=<jars>` puts other versions of the modules first on the
class path of every second node, as during a rolling deploy. `--pooler=pgbouncer` puts that program between the nodes and
Postgres, in transaction mode. `--standby=async` or `--standby=sync` gives Postgres a standby. Tests do short runs; the nightly
job does long ones, among them one with PgBouncer, one with each kind of standby and one with the last
release on every second node.

An asynchronous standby takes over without the last commits, and the database can't tell what it lacks. So the producer and the
nodes write down what they were told is committed. In the end, all of it has to be there. Only what was committed while an
asynchronous standby had lost touch may be gone, and the report says how much that was. The rest has to be right even then: what
is left of the tasks must have taken effect once and in order.

A seed gives the same faults, but not the same run: what the nodes do meanwhile is up to the machine.

## Native images

`scripts/native-image.sh` makes a [native image](configuration.md#native-images) of `examples/shop`, starts it with a real
Postgres, and uses a workflow, topics, a feed, a schedule, the dashboard and the metrics. The nightly job does the same. A build takes
some minutes and about 6 GB of memory:

```bash
mvn install -DskipTests
GRAALVM_HOME=<a GraalVM for Java 25> scripts/native-image.sh
```

What Varde itself needs is in `VardeRuntimeHints`, and `HandlerHints` finds what the application's handlers need. A new resource,
proxy or JSON type goes in the first. `VardeRuntimeHintsTest` finds most that are forgotten.

`scripts/native-image-quarkus.sh` does the same with `examples/quarkus`. What the extension registers is in `NativeImageProcessor`,
which finds the types inside the JSON types that it names.

## The Quarkus extension

It is three modules, as Quarkus wants it: `varde-quarkus` is what applications run with, `varde-quarkus-deployment` runs while they are
built, and `varde-quarkus-junit` is for their tests. The tests of the extension are in the second one, each with a small
application of its own. After a change in `varde-quarkus`, install it before you run them:

```bash
mvn -pl varde-quarkus install -DskipTests && mvn -pl varde-quarkus-deployment test -Dtest=TasksTest
```

A new property goes in `VardeConfig`, or in `VardeBuildTimeConfig` if the build has to know it. Give it the name that it has in Spring.

## The public API

Everything public outside `io.github.khopland.varde.engine` is what applications build on. `PublicApiTest` fails if any of it
takes or returns a type of the engine. To see what changed since the last release, module by module:

```bash
mvn install -DskipTests -DskipFrontend=true -Papi-check
cat varde-*/target/japicmp/compare-api.md
```

CI shows the same in the summary of the `build` workflow. Before 1.0 it only tells, so check that the changelog has every
break. From 1.0 on, the build fails if a version breaks the API without a new major version. The
[experimental modules](../README.md#experimental-modules) are left out. Their public types need `@Experimental`, from
`org.jetbrains.annotations.ApiStatus`, and `PublicApiTest` fails if one lacks it.

## Workflows

| Workflow | When |
|---|---|
| `build` | Every pull request and push to `main`: all tests, [the dashboard in a browser](#the-dashboard-in-a-browser), Javadoc, examples, [what changed in the API](#the-public-api), [coverage](#coverage), and stress repeats on pull requests |
| `bench-cost` | Every pull request, but it measures the [database cost](benchmarks.md#comparing-two-versions) against the base only for those that touch `varde-core` or `varde-bench` |
| `model` | Changes to `model/`, and weekly |
| `nightly` | Every night: the random test, the [failure lab](#the-failure-lab), and two [native images](#native-images) |
| `mutation` | By hand: [would the tests notice?](#would-the-tests-notice) |
| `bench`, `flake-hunt` | By hand |
| `docs` | Changes to the documentation, and after a release: builds the [site](#documentation) and publishes it, if GitHub Pages is on |
| `release` | A published GitHub release; see [RELEASING.md](../RELEASING.md) |

### Keeping `build` fast

- **`scripts/test-all.sh` runs the modules in streams beside each other**, on one runner for each version of Postgres. It says
  how long each stream took. A new module goes in the shortest one; the script fails until it is in one. A test class that takes
  over 15 seconds holds up its stream, so split it.
- **GitHub runs 20 jobs at a time for the whole account.** Another job makes pull requests wait longer when several are open.
- **No job waits for another**, except `build`, the check that a pull request must pass, and `coverage`, which only informs.
- **`maven-cache` saves the Maven repository** after a change to a `pom.xml`. The other jobs don't wait for it: they start from
  an older one and download what is missing.
- **Test JVMs skip the optimizing compiler**, because they don't live long enough for it to pay off. `-Dvarde.test.jvm=` turns
  it on.

## Documentation

Put anything a user notices under `[Unreleased]` in [CHANGELOG.md](../CHANGELOG.md) in the same pull request, and update the
guide it affects. New Spring properties go in [configuration.md](configuration.md).

`docs/` is also a site, with one version for each release from 0.2 on, one for `main`, and a search. To build it:

```bash
java site/Build.java                                  # then open site/target/site/index.html
```

It uses the same files, and needs only JDK 25 and git. The first time, it downloads
[mdBook](https://rust-lang.github.io/mdBook/).

- **Write for GitHub.** Links between the files work on the site as they are. Links to other files, such as code, lead to
  GitHub. The build fails if a link leads to a file or a heading that doesn't exist.
- **The menu is the table under "Documentation" in the README.** So a new guide needs a row there, or the build fails.
- **Every build makes all versions**, from their tags. A released version keeps its text, but gets the looks of today.
- **It isn't published until Pages is turned on**, under *Settings → Pages → Source: GitHub Actions*. Then run the `docs`
  workflow once by hand. From then on, it runs for every change on `main` and after every release.
