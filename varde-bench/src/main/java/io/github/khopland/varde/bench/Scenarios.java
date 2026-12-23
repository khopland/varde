package io.github.khopland.varde.bench;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Named presets for {@code --scenario}. A preset is a list of arguments put in front of the ones given, so
 * anything on the command line overrides it: {@code --scenario=soak-1h --rate=600} runs the 1-hour soak at
 * 600 tasks/s.
 */
final class Scenarios {

    enum Kind {
        /** The original end-to-end matrix: six short scenarios on fresh databases. */
        MATRIX,
        /** {@link CostScenario}: per-task database cost of a fixed mix, for A/B comparisons. */
        COST,
        /** {@link SustainedBenchmark}: a fixed-rate or drain-only load run with a time series. */
        LOAD,
        /** {@link SweepScenario}: SINGULAR claim cost against running-task and key counts. */
        SWEEP,
        /** {@link WorkflowScenario}: per-run database cost and throughput of typical workflows. */
        WORKFLOW
    }

    record Preset(Kind kind, List<String> args, String description) {}

    static final Map<String, Preset> PRESETS = presets();

    private Scenarios() {}

    private static Map<String, Preset> presets() {
        Map<String, Preset> p = new LinkedHashMap<>();
        p.put("matrix", new Preset(Kind.MATRIX, List.of(),
            "FIFO, SINGULAR, COALESCE and wake-up latency on small fresh databases"));
        p.put("cost", new Preset(Kind.COST, List.of("--tasks=20000"),
            "Per-task WAL, round trips, statements and buffers for a fixed 20k-task mix (A/B gate)"));
        p.put("singular-sweep", new Preset(Kind.SWEEP, List.of("--tasks=20000"),
            "SINGULAR claim cost with 64 to 10k tasks running, over 100 to 100k keys (--sweep-active, --sweep-keys)"));
        p.put("workflow", new Preset(Kind.WORKFLOW, List.of("--tasks=4000"),
            "Per-run WAL, round trips and statements plus runs/s for typical workflows (A/B gate for varde-workflow)"));
        p.put("smoke", new Preset(Kind.LOAD, List.of("--duration=30s", "--rate=200", "--nodes=1"),
            "30 s at 200/s: checks the load path end to end"));
        p.put("sustained", new Preset(Kind.LOAD, List.of("--duration=10m", "--rate=1000", "--nodes=2"),
            "10 min at 1,000/s, 70/30 FIFO/SINGULAR with 2% retries"));
        p.put("ramp", new Preset(Kind.LOAD,
            List.of("--rate=250", "--ramp-step=250", "--ramp-every=5m", "--duration=3h", "--warmup=1m", "--nodes=2"),
            "Step from 250/s by 250/s every 5 min until p99 or the backlog gives out; reports the knee"));
        p.put("soak-1h", new Preset(Kind.LOAD, List.of("--duration=1h", "--warmup=2m", "--rate=1000", "--nodes=2"),
            "1 h at a fixed rate after 2 min of warmup; set --rate to a share of the knee"));
        p.put("soak-24h", new Preset(Kind.LOAD, List.of("--duration=24h", "--warmup=2m", "--rate=1000", "--nodes=2"),
            "24 h at a fixed rate: bloat, autovacuum and housekeeping over a day"));
        p.put("backlog", new Preset(Kind.LOAD,
            List.of("--seed-ready=1m", "--rate=0", "--nodes=4", "--duration=6h"),
            "Seed 1M ready tasks, then drain them with 4 nodes (--duration caps the drain)"));
        p.put("backlog-10m", new Preset(Kind.LOAD,
            List.of("--seed-ready=10m", "--rate=0", "--nodes=4", "--duration=12h"),
            "Seed 10M ready tasks, then drain them with 4 nodes"));
        p.put("backlog-live", new Preset(Kind.LOAD,
            List.of("--seed-ready=2m", "--rate=500", "--nodes=4", "--duration=30m"),
            "Seed 2M ready tasks, then keep pushing 500/s for 30 min while 4 nodes drain"));
        p.put("retry-heavy", new Preset(Kind.LOAD,
            List.of("--duration=1h", "--warmup=2m", "--rate=500", "--nodes=2", "--retry-share=0.19",
                "--dead-letter-share=0.01"),
            "1 h with 20% of tasks failing their first attempt and 1% failing twice more into dead letters; "
                + "set --rate to half the knee"));
        p.put("contention", new Preset(Kind.LOAD, List.of("--duration=10m", "--warmup=1m", "--rate=1000", "--nodes=1"),
            "10 min at 1,000/s: repeat with --nodes=2, 4 and 8 and compare the cost per claim"));
        p.put("old-transaction", new Preset(Kind.LOAD,
            List.of("--duration=20m", "--warmup=1m", "--rate=1000", "--nodes=2", "--old-transaction=12m"),
            "20 min at 1,000/s, 12 of them with a transaction open that keeps vacuum from cleaning up"));
        p.put("rtt", new Preset(Kind.LOAD,
            List.of("--duration=15m", "--warmup=1m", "--rate=500", "--nodes=2", "--simulated-rtt-ms=1"),
            "15 min at 500/s with 1 ms added to every round trip; repeat with --simulated-rtt-ms=0 and 5"));
        return Map.copyOf(p);
    }

    static Kind kind(String scenario) {
        Preset preset = PRESETS.get(scenario);
        if (preset == null) {
            throw new IllegalArgumentException("Unknown --scenario=" + scenario + ". Known: "
                + String.join(", ", new java.util.TreeSet<>(PRESETS.keySet())));
        }
        return preset.kind();
    }

    /** The arguments with the {@code --scenario} preset's in front (the last {@code --scenario} wins). */
    static List<String> expand(List<String> args) {
        String scenario = null;
        for (String arg : args) {
            if (arg.startsWith("--scenario=")) {
                scenario = arg.substring("--scenario=".length());
            }
        }
        if (scenario == null) {
            return List.copyOf(args);
        }
        kind(scenario);
        Preset preset = PRESETS.get(scenario);
        List<String> out = new ArrayList<>(preset == null ? List.of() : preset.args());
        out.addAll(args);
        return out;
    }
}
