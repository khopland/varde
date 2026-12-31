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

`scripts/bench-ab.sh` runs `cost` on two versions of `varde-core`, alternating between them on one
Postgres. A metric counts as worse only if it moves by more than its threshold and twice the spread between runs.

```bash
scripts/bench-ab.sh origin/main                # main against your working tree (starts a postgres:17 container)
scripts/bench-ab.sh --runs=5 --fail main HEAD  # two refs, exit 1 on a regression
scripts/bench-ab.sh --runs=3 HEAD HEAD         # how noisy is this machine?
```

CI does this on every pull request that touches `varde-core` or the harness.

## Report

`report` turns bundles into one HTML page with no scripts or external files: an overview table, then for each run its
throughput, latency, backlog, dead tuples and table and index size over time, the ramp's steps and knee, per-task costs
and the environment fingerprint.

```bash
java -jar varde-bench/target/varde-bench.jar report --out=docs/benchmark-report.html \
  --bundle-url=https://github.com/khopland/varde/tree/bench-results/homelab runs/ramp runs/soak-1h ...
```

`--repo=<url>` sets where commits link to, and `--bundle-url=<url>` where each bundle's name links to.

## Recorded results

[`benchmark-report.html`](benchmark-report.html) is generated by `report` from an 11-scenario cohesive suite measuring
`542a3feb` (`0.4.0-SNAPSHOT`), run on 29 December 2026. The harness ran on a Linux x86\_64 Kubernetes node (5 vCPUs on an
Intel Core i5-8500T @ 2.10 GHz, 22 GiB RAM) against PostgreSQL 17.12 (CloudNativePG) on a dedicated SSD, with a 10 GiB
memory limit, `shared_buffers` 2 GB, `effective_cache_size` 8 GB, `max_wal_size` 16 GB, `maintenance_work_mem` 512 MB,
and `fsync`, `full_page_writes` and `synchronous_commit` on. 0.4.0 has since changed how nodes wake each other and share the
upkeep, which these runs don't show; [cost and database maintenance](database.md#what-it-costs-on-kubernetes-and-azure) has numbers for that:

| Run | What ran | Result |
|---|---|---|
| `cost` | The preset (20k fixed mix) | `fifo`: 539 B push / 562 B drain WAL/task (0.005 / 0.050 RT/task); `singular`: 559 B / 735 B WAL/task; `singular-kept`: 556 B / 1,368 B; `retry`: 530 B / 2,228 B; `coalesce`: 245 B / 761 B |
| `matrix` | The preset | `fifo-256b` 19.5k push/s · 11.7k drain/s; `singular-64shard` 39.3k push/s · 5.9k drain/s; `wakeup-notify` p50 4.99 ms / p99 12.95 ms (vs `wakeup-poll-50ms` p50 47.59 ms / p99 49.56 ms) |
| `singular-sweep` | The preset | With 64 running: 14.2k–15.2k tasks/s over 1k–100k keys, 8.6k on 100 keys. With 10k running: 17.1k–17.5k over 1k–100k keys, 13.8k/s on 100 keys (~0.6 ms/claim) |
| `ramp` | From 1,000/s, 500/s more every 2 min, 2 nodes | Knee **9,000/s** (p50 10.8 ms, p99 955 ms). Kept up at 9,500/s and tripped the 1,000 ms p99 gate at 1,013 ms (11.34M tasks executed, 1,214 B WAL/task, 0.40 RT/task) |
| `soak-15m-2000` | `soak-1h` for 15 min at 2,000/s, 2 nodes | Kept up. p50 8.4 ms, p95 28.5 ms, p99 51.7 ms, max backlog 130, 1,227 B WAL and 0.76 RT/task |
| `soak-20m-7200` | `soak-1h` for 20 min at 7,200/s (0.8 × the knee), 2 nodes | Kept up. p50 9.2 ms, p95 62.8 ms, p99 803 ms, max backlog 411, 1,212 B WAL and 0.35 RT/task |
| `retry-heavy-2000` | `retry-heavy` for 10 min at 2,000/s, 2 nodes | Kept up (252k retries, 12k dead letters). p50 8.2 ms, p95 533 ms, p99 1,069 ms, max backlog 187, 1,719 B WAL and 0.88 RT/task |
| `backlog` | The preset: 1M seeded tasks, 4 nodes | Seeded in 6.2 s (162k/s); drained in **29.4 s** (**34,060 tasks/s**), 626 B WAL and 0.05 RT/task |
| `old-transaction` | The preset: 20 min at 1,000/s, 12 min open tx, 2 nodes | Kept up throughout (max backlog 133). Dead tuples peaked at 1.36M with p50 20.5 ms / p99 211 ms (overall p50 10.6 ms / p99 139 ms) and snapped back to ~16 ms p99 right after commit |
| `rtt-1ms` | 5 min at 1,000/s with +1 ms simulated RTT, 2 nodes | Kept up. p50 9.7 ms, p99 38.1 ms, max backlog 10, 1.05 RT/task |
| `rtt-5ms` | 5 min at 1,000/s with +5 ms simulated RTT, 2 nodes | Kept up. p50 20.4 ms, p99 57.7 ms, max backlog 19, 0.84 RT/task |

All runs executed 100% of the tasks they pushed (~25.8M tasks total), with zero `SINGULAR` overlaps.

A few things to know when reading them:

- Throughput and latency hold for this machine only. The per-task costs (WAL, round trips, statements, buffers) compare
  across machines.
- From about 2,500/s, p99 rises with the rate while p50 stays under 12 ms. That shape comes from the load mix (30%
  `SINGULAR` over 1,000 keys, 2% retried), not from host saturation.
- With 20% of tasks retried, `SINGULAR` keys saturate earlier than in a plain ramp, so pick `retry-heavy` rates from a
  `retry-heavy` run rather than half the plain ramp knee.
