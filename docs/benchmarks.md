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
| `workflow` | Runs per second and the same costs per run, for ten shapes of workflows from one step to a fan-out over 1,000 items |
| `singular-sweep` | Cost of a `SINGULAR` claim with 64 to 10k running tasks over 100 to 100k keys |
| `smoke`, `sustained` | 30 s at 200/s, and 10 min at 1,000/s with 2 nodes |
| `ramp` | Adds 250/s every 5 min until latency or backlog gives out, and reports the last rate that held |
| `soak-1h`, `soak-24h` | A fixed rate for a long time; set `--rate` to a share of what `ramp` found |
| `backlog`, `backlog-10m` | Drain 1M or 10M seeded tasks with 4 nodes |
| `backlog-live` | Drain 2M seeded tasks while 500/s more arrive |
| `retry-heavy` | An hour with 20% of tasks failing at first and 1% ending in dead letters |
| `contention` | 10 min at 1,000/s; repeat with `--nodes=2`, `4` and `8` |
| `old-transaction` | 20 min at 1,000/s, 12 of them while a transaction stays open, so that vacuum can't remove the rows of finished tasks. The time series shows what the dead rows do to latency |
| `rtt` | 15 min with 1 ms added to every round trip; repeat with `--simulated-rtt-ms=0` and `5` |

Latency is measured from when a push was due, so a stalled producer doesn't hide delay. `--out=<dir>` writes a bundle with the
summary, time series, statements and a fingerprint of the machine. The flags are described in
[`VardeBenchmark`](../varde-bench/src/main/java/io/github/khopland/varde/bench/VardeBenchmark.java).

Three in ten tasks of a load run are `SINGULAR`, over 1,000 keys. `--singular-share=<0..1>` and `--singular-keys=<n>` change that.

Varde doesn't record succeeded tasks by default. Load scenarios take `--keep-succeeded-days=<n>` to keep a `task_outcome`
row for each one, which shows what that history costs and compares like for like with versions that always kept it.

Workers claim up to 16 tasks at a time and run up to 64 at once. `--batch-size=<n>` and `--concurrency=<n>` change that in
load and `cost` runs. A claim never fetches more than the concurrency, so `--batch-size=100` alone also raises it to 100.
Large batches suit a big backlog where latency matters less, for example `--scenario=backlog-10m --batch-size=100`.
The handler does no work by default, so concurrency only matters once it waits: `--handler-ms=<n>` makes each call sleep
that long first, as a handler calling another service would, for example `--batch-size=100 --concurrency=800 --handler-ms=50`.
`--handler=batch` runs the topics with a `BatchHandler` instead, as a `BatchTopicHandler` would: one call per claimed
batch, which sleeps `--handler-ms` once for the whole batch, like one bulk request. It applies to load and `cost` runs.
For a batch handler `--concurrency` counts batches, not tasks, as it does in Varde, and defaults to as many tasks in flight
as a task handler would have (4 batches of 16, or 1 of 100). `--handler=batch --batch-size=100 --concurrency=8
--handler-ms=50` runs up to 800 tasks at once in 8 bulk calls.

## Against your own server

Pass `--jdbc-url`, `--user` and `--password`. **The harness drops and recreates the `varde` schema**, so it refuses a database
whose name doesn't contain `bench` unless you add `--allow-any-database`.

To split the load over machines, start one `--role=producer --run-id=<id>`, then `--role=worker --run-id=<id>` elsewhere, and
combine the bundles with
`java -jar varde-bench/target/varde-bench.jar merge --out=<dir> <producer> <worker>...`. `--max-load=<n>` refuses to start on a busy
host. `varde-bench/Dockerfile` builds an image for Kubernetes.

## Comparing two versions

`scripts/bench-ab.sh` runs `cost` on two versions of `varde-core` and `varde-workflow`, alternating between them on one
Postgres. A metric counts as worse only if it moves by more than its threshold and twice the spread between runs.

```bash
scripts/bench-ab.sh origin/main                # main against your working tree (starts a postgres:17 container)
scripts/bench-ab.sh --runs=5 --fail main HEAD  # two refs, exit 1 on a regression
scripts/bench-ab.sh --runs=3 HEAD HEAD         # how noisy is this machine?
scripts/bench-ab.sh --scenario=workflow main   # what runs of workflows cost
```

CI does this on every pull request that touches `varde-core` or the harness.

## Report

`report` turns bundles into one HTML page with no scripts or external files: an overview table, then for each run its
throughput, latency, backlog, dead tuples and table and index size over time, the ramp's steps and knee, per-task costs
and the environment fingerprint.

```bash
java -jar varde-bench/target/varde-bench.jar report --out=docs/benchmark-report.html \
  --bundle-url=https://github.com/khopland/varde/tree/bench-results/kveldstad runs/ramp runs/soak-1h ...
```

`--repo=<url>` sets where commits link to, and `--bundle-url=<url>` where each bundle's name links to.

## Recorded results

[`benchmark-report.html`](benchmark-report.html) is generated by `report` from bundles kept on the
[`bench-results`](https://github.com/khopland/varde/tree/bench-results) branch, under `mac/`. Its header names the commits it
measured.

The report checked in now measures `2a6af1f`, the `main` that becomes 0.2.0, on 19 and 20 December 2026. The engine has
been rewritten since, so the numbers below say nothing about later versions. The harness ran on
an Apple M4 (10 cores, 16 GB) against Postgres 17.12 in Docker on the same machine, with 2 vCPUs and 2 GB of memory,
`shared_buffers` 512 MB, `max_wal_size` 8 GB, and `fsync`, `full_page_writes` and `synchronous_commit` on. The load runs
are shorter than their presets so the set fits in one evening:

| Run | What ran | Result |
|---|---|---|
| `cost` | The preset | 1,427 B of WAL and 0.11 round trips per task (push plus drain) |
| `ramp` | From 1,000/s, 500/s more every 2 min | Knee 9,000/s. Gave out at 9,500/s with p99 3.1 s |
| `soak-30m-7200` | `soak-1h` for 30 min at 7,200/s (0.8 × the knee) | Kept up. p50 10.5 ms, p99 914 ms, 1,449 B WAL and 0.55 round trips per task |
| `soak-15m-2000` | `soak-1h` for 15 min at 2,000/s | Kept up. p50 5.9 ms, p99 99 ms |
| `retry-heavy-2000` | `retry-heavy` for 15 min at 2,000/s | Kept up. p50 4.7 ms, p99 698 ms, 2,246 B WAL and 2.27 round trips per task |
| `retry-heavy-4500` | `retry-heavy` for 15 min at 4,500/s (0.5 × the knee) | Fell behind: 71% of the offered rate, backlog 315k, drained 6 min after the producer stopped |
| `backlog` | The preset: 1M seeded tasks, 4 nodes | Drained in 69 s, 14,554 tasks/s |
| `singular-sweep` | The preset | With 64 running: 35k–39k tasks/s over 1k–100k keys, 16k on 100 keys. With 10k running: 13k–18k over 1k–100k keys, 1,260/s on 100 keys |

All runs executed every task they pushed, with no `SINGULAR` overlaps.

`old-transaction` is newer. It ran on 23 December 2026 on the code that becomes 0.3.0, on the same machine and Postgres settings, but
with no limit on what the container could use. It pushed 1,000 tasks a second to 2 nodes, and kept a transaction open for 12
of the 20 minutes:

| The transaction has been open for | p50 | p99 | Rows of finished tasks left |
|---|---:|---:|---:|
| Not yet | 7 ms | 17 ms | 70,000 |
| 2 to 3 min | 10 ms | 71 ms | 350,000 |
| 5 to 6 min | 11 ms | 284 ms | 720,000 |
| 8 to 9 min | 13 ms | 648 ms | 1,090,000 |
| 10 to 12 min | 139 ms | 1,730 ms | 1,480,000 |
| 10 s after its end | 7 ms | 18 ms | |

It kept up all along, with at most 979 tasks waiting. The same run on the code before it fell to 310 tasks a second after 7
minutes, with 39,700 waiting, because Postgres had begun to read all of the primary key for every commit. The changelog of 0.3.0
has more.

A few things to know when reading them:

- Throughput and latency hold for this machine only. The per-task costs (WAL, round trips, statements, buffers) compare
  across machines.
- From about 2,500/s, p99 rises with the rate while p50 stays under 11 ms. The kveldstad ramps of December 2026 show the
  same shape at the same rates, so it comes from the load mix (30% `SINGULAR` over 300 busy keys, 2% retried), not from
  this host.
- `retry-heavy` at half the knee is too much here: with 20% of tasks retried, the `SINGULAR` keys are the limit, and
  they drained at about 900 tasks/s. Pick its rate from a `retry-heavy` run, not from the plain ramp.
- The fingerprint in this report counts `shared_buffers` and `effective_cache_size` in pages, with the size of a page right
  after the number: `655368kB` is 65536 pages of 8 kB, so 512 MB. Later runs say `512MB`.

The December 2026 report that this one replaces was taken before PR #18 moved the state machine from PL/pgSQL functions to
Java and plain SQL. Its numbers are not comparable with these.
