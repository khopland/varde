# Development

You need JDK 25 and Maven 3.9 or later. `varde-ui` also needs Node 20.19 or later to build the dashboard; pass
`-DskipFrontend=true` to skip it. Tests start their own Postgres, so Docker is optional.

```bash
mvn install                                           # build and test everything
mvn install -DskipTests -DskipFrontend=true           # just build
mvn -pl varde-junit -am install -DskipTests           # then run one test:
mvn -pl varde-junit test -Dtest=VardeTesterTest
mvn verify -f examples/quickstart                     # after mvn install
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
| The dashboard | `varde-ui/frontend`: `npm test`, or `npm run dev:fixtures` to try it without a server |

A new statement goes in a file under `engine/sql/<family>`. `SqlResourcesTest` fails if a file is unused, and a hot
statement belongs in `HotStatementPlanTest`.

## Schema changes

Every module's DDL lives in `src/main/resources/io/github/khopland/varde/db/`, so one Flyway location holds all of them.
Versions are numbered across all modules: a new script takes the next version no module uses yet, whichever module it
belongs to, ends by inserting its row into `varde.schema_version`, and gets a Liquibase changelog of the same name in
`db/liquibase/changes/`. A module lists its scripts in its `SchemaScripts` implementation, registered in
`META-INF/services`. `VardeSchemaMigrationTest` in the starter checks that the built-in migrator, Flyway and Liquibase
create the same schema, and lists every table.

## Flaky tests

Test JVMs are sized for two CPUs (`-Dvarde.test.cpus=N` to change it), like the CI runners. Pull requests also repeat
changed test classes 10 times on one CPU. To do that yourself:

```bash
scripts/flake-hunt.sh 10 varde-junit 'VardeTesterTest,AdminBulkSelectorTest'  # runs, modules, optional test filter
FLAKE_HUNT_HOGS=$(sysctl -n hw.ncpu) scripts/flake-hunt.sh 5 varde-junit      # macOS: keep every core busy too
scripts/ci-local.sh --runs 10 --docker                                        # in a 2-CPU Linux container
```

## Random state-machine test

`SqlStateMachineRandomTest` runs random operations against a reference model and compares every row. A normal build runs
24 fixed seeds of 300 steps, a pull request that changes `varde-core` 25 fresh seeds of 2,000, and the nightly job 200. A
failure prints the seed and step to replay:

```bash
mvn -pl varde-junit test -Dtest=SqlStateMachineRandomTest -Dvarde.random.seeds=<seed> -Dvarde.random.steps=<step>
mvn -pl varde-junit test -Dtest=SqlStateMachineRandomTest -Dvarde.random.seeds=count:50 -Dvarde.random.steps=2000
```

## Workflows

| Workflow | When |
|---|---|
| `build` | Every pull request and push to `main`: all tests, Javadoc, examples, and stress repeats on pull requests |
| `bench-cost` | Pull requests that touch `varde-core` or `varde-bench`: [database cost](benchmarks.md#comparing-two-versions) against the base |
| `model` | Changes to `model/`, and weekly |
| `nightly` | Every night: the random test |
| `bench`, `flake-hunt` | By hand |
| `release` | A published GitHub release; see [RELEASING.md](../RELEASING.md) |

## Documentation

Put anything a user notices under `[Unreleased]` in [CHANGELOG.md](../CHANGELOG.md) in the same pull request, and update the
guide it affects. New Spring properties go in [configuration.md](configuration.md).
