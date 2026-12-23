# Varde

A Postgres-backed task queue for Java 25, built with Maven. Start with [docs/architecture.md](docs/architecture.md) for how
it works and [docs/development.md](docs/development.md) for everything below in detail.

## Commands

```bash
mvn install -DskipTests -DskipFrontend=true                      # build
mvn -pl varde-junit surefire:test -Dtest=VardeTesterTest         # one test, after the build
mvn -pl <module> -am install -DskipTests                         # rebuild after changing a module others use
cd varde-ui/frontend && npm ci && npm test                       # dashboard tests
scripts/ci-local.sh                                              # full CI run; slow, use before a push
```

## Layout

- `varde-core`: public API in `varde`, extension points in `varde.extension`, internals in `varde.engine`. SQL is in
  `src/main/resources/.../engine/sql/<family>/*.sql`.
- `varde-junit`: the test kit. Its own tests cover engine behaviour through the public API.
- Other `varde-*` modules build on those two. Each of `examples/*` is a separate build.

## Rules

- **No stored procedures.** Queue logic is Java plus plain SQL, one statement per file.
- **Fence every change to a running task** on the whole claim, `TaskStore.Held`: a failover can bring back an id or a claim.
- **Never hold a connection while a handler runs.** A push stays a plain `INSERT` that takes no locks.
- **Extra round trips, WAL or indexes on the hot path cost everyone.** Compare with `scripts/bench-ab.sh origin/main`, and
  add hot statements to `HotStatementPlanTest`.
- **Changing `SINGULAR` or `FAIR` claims?** Update `model/Claims.tla` to match.
- **Changing the state machine?** Teach `SqlStateMachineRandomTest` the new behaviour.
- **The compiler is strict:** `-Werror`, Error Prone and NullAway. Packages are `@NullMarked`; use `@Nullable`.
- **Tests never sleep for a fixed time.** Use `VardeTester` (`drain`, `advanceClock`, manual processing) or wait for an
  outcome.

## With every change

- User-visible: add it under `[Unreleased]` in `CHANGELOG.md`, marked **Breaking** if it is, and update its guide in `docs/`.
- New Spring property: add it to `docs/configuration.md`.
