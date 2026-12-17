# Benchmarks (`varde-bench`)

```bash
mvn -pl varde-bench -am test-compile exec:java -Dexec.args="--tasks=5000"          # a quick run on embedded Postgres
mvn -pl varde-bench -am package -DskipTests
java -jar varde-bench/target/varde-bench.jar --scenario=cost
```

`--scenario` picks a preset, and flags after it override the preset:

| Scenario | What it runs |
|---|---|
| `matrix` (default) | Short end-to-end runs of `FIFO`, `SINGULAR`, `COALESCE` and wake-up latency |
| `cost` | A fixed mix of 20,000 tasks. Reports WAL, round trips, statements, commits and buffers per task, which don't depend on the hardware |
| `singular-sweep` | Cost of a `SINGULAR` claim with 64 to 10k running tasks over 100 to 100k keys |
| `smoke`, `sustained` | 30 s at 200/s, and 10 min at 1,000/s with 2 nodes |
| `ramp` | Adds 250/s every 5 min until latency or backlog gives out, and reports the last rate that held |
| `soak-1h`, `soak-24h` | A fixed rate for a long time; set `--rate` to a share of what `ramp` found |
| `backlog`, `backlog-10m` | Drain 1M or 10M seeded tasks with 4 nodes |
| `backlog-live` | Drain 2M seeded tasks while 500/s more arrive |
| `retry-heavy` | An hour with 20% of tasks failing at first and 1% ending in dead letters |
| `contention` | 10 min at 1,000/s; repeat with `--nodes=2`, `4` and `8` |
| `rtt` | 15 min with 1 ms added to every round trip; repeat with `--simulated-rtt-ms=0` and `5` |

Latency is measured from when a push was due, so a stalled producer doesn't hide delay. `--out=<dir>` writes a bundle with the
summary, time series, statements and a fingerprint of the machine. The flags are described in
[`VardeBenchmark`](../varde-bench/src/main/java/io/github/khopland/varde/bench/VardeBenchmark.java).

Varde doesn't record succeeded tasks by default. Load scenarios take `--keep-succeeded-days=<n>` to keep a `task_outcome`
row for each one, which shows what that history costs and compares like for like with versions that always kept it.

## Against your own server

Pass `--jdbc-url`, `--user` and `--password`. **The harness drops and recreates the `varde` schema**, so it refuses a database
whose name doesn't contain `bench` unless you add `--allow-any-database`.

To split the load over machines, start one `--role=producer --run-id=<id>`, then `--role=worker --run-id=<id>` elsewhere, and
combine the bundles with
`java -jar varde-bench/target/varde-bench.jar merge --out=<dir> <producer> <worker>...`. `--max-load=<n>` refuses to start on a busy
host. `varde-bench/Dockerfile` builds an image for Kubernetes.

## Comparing two versions

`scripts/bench-ab.sh` runs `cost` on two versions of `varde-core`, alternating between them on one Postgres. A metric
counts as worse only if it moves by more than its threshold and twice the spread between runs.

```bash
scripts/bench-ab.sh origin/main                # main against your working tree (starts a postgres:17 container)
scripts/bench-ab.sh --runs=5 --fail main HEAD  # two refs, exit 1 on a regression
scripts/bench-ab.sh --runs=3 HEAD HEAD         # how noisy is this machine?
```

CI does this on every pull request that touches `varde-core` or the harness.

## Recorded results

[`benchmark-report.html`](benchmark-report.html) is from December 2026. Its one-hour run predates the move from PL/pgSQL to plain
SQL, so treat the numbers as history rather than as what the current version does.
