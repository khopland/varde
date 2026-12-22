package io.github.khopland.varde.bench;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;

/**
 * {@code compare}: compares the {@code cost} metrics of two sets of bundles, A (the baseline) and B (the
 * change), and says which metrics got worse.
 *
 * <pre>
 *   compare --a=runs/a1,runs/a2 --b=runs/b1,runs/b2 [--label-a=main] [--label-b=head]
 *           [--threshold=walRecordBytes=2] [--threshold=singular.drain.statements=60] [--markdown=summary.md] [--fail]
 * </pre>
 *
 * <p>Each side's value is the median over its bundles. A metric regresses when B is higher than A by more than
 * its threshold <em>and</em> by more than {@link #NOISE_FACTOR} times the noise, the larger spread (max minus
 * min over the median) within A or within B. A few runs underestimate the spread, hence the factor: in an A/A
 * run of 3 against 3, small phases moved up to 7% with a 6% spread. With fewer than {@link #MIN_RUNS} runs on
 * either side there is no spread to go by, so nothing is gated: one run against one flagged a dozen metrics in an
 * A/A run. Metrics without a threshold are shown but never fail. With {@code --fail} the exit code is 1 when
 * anything regressed.
 */
final class Compare {

    /** How many times the observed spread a change has to exceed to count. */
    static final double NOISE_FACTOR = 2.0;

    /** Runs each side needs before a metric can count as regressed or improved. */
    static final int MIN_RUNS = 2;

    /** Percent increase allowed before a metric counts as a regression, by the last part of its name. */
    static final Map<String, Double> DEFAULT_THRESHOLDS = Map.of(
        "walRecordBytes", 2.0,
        "walRecords", 2.0,
        "roundTrips", 1.0,
        "statements", 1.0,
        "commits", 1.0,
        "btreeInserts", 1.0,
        "sharedBuffers", 5.0,
        "buffersPerClaim", 5.0);

    /**
     * Higher limits, by full metric name, for what the rewrite of the core made worse in exchange for much less WAL, CPU
     * and index work: plan settings, commits and claims are separate statements of one round trip, keyed claims read more
     * pages, and each new topic costs a fixed statement or two. Remove these once the rewrite is on main: the base has
     * the same costs then.
     */
    static final Map<String, Double> REWRITE_THRESHOLDS = Map.ofEntries(
        Map.entry("all.drain.sharedBuffers", 15.0),
        Map.entry("all.drain.statements", 25.0),
        Map.entry("all.push.roundTrips", 5.0),
        Map.entry("all.push.statements", 10.0),
        Map.entry("coalesce.drain.buffersPerClaim", 150.0),
        Map.entry("coalesce.drain.sharedBuffers", 100.0),
        Map.entry("fifo.drain.statements", 60.0),
        Map.entry("fifo.push.roundTrips", 6.0),
        Map.entry("fifo.push.statements", 20.0),
        Map.entry("retry.push.roundTrips", 25.0),
        Map.entry("retry.push.statements", 35.0),
        Map.entry("singular.drain.buffersPerClaim", 25.0),
        Map.entry("singular.drain.commits", 30.0),
        Map.entry("singular.drain.roundTrips", 30.0),
        Map.entry("singular.drain.sharedBuffers", 55.0),
        Map.entry("singular.drain.statements", 85.0),
        Map.entry("singular.push.statements", 15.0),
        Map.entry("singular-kept.drain.buffersPerClaim", 60.0),
        Map.entry("singular-kept.drain.sharedBuffers", 70.0));

    /**
     * One metric's comparison.
     *
     * @param metric the flattened name, for example {@code all.drain.roundTrips}
     * @param a A's median
     * @param b B's median
     * @param deltaPct B over A, in percent
     * @param noisePct the larger spread within A or within B, in percent
     * @param thresholdPct the allowed increase, or null if the metric is informational
     * @param verdict {@code regressed}, {@code improved}, {@code same} or {@code info}
     */
    record Row(String metric, double a, double b, double deltaPct, double noisePct, @Nullable Double thresholdPct,
               String verdict) {}

    record Result(String labelA, String labelB, int runsA, int runsB, List<Row> rows, List<String> warnings) {
        boolean regressed() {
            return rows.stream().anyMatch(r -> r.verdict().equals("regressed"));
        }
    }

    private Compare() {}

    static int run(String[] args) throws IOException {
        List<Path> a = new ArrayList<>();
        List<Path> b = new ArrayList<>();
        String labelA = "A";
        String labelB = "B";
        Path markdown = null;
        boolean fail = false;
        Map<String, Double> thresholds = new LinkedHashMap<>(DEFAULT_THRESHOLDS);
        thresholds.putAll(REWRITE_THRESHOLDS);
        for (String arg : args) {
            if (arg.startsWith("--a=")) {
                a.addAll(paths(arg.substring(4)));
            } else if (arg.startsWith("--b=")) {
                b.addAll(paths(arg.substring(4)));
            } else if (arg.startsWith("--label-a=")) {
                labelA = arg.substring("--label-a=".length());
            } else if (arg.startsWith("--label-b=")) {
                labelB = arg.substring("--label-b=".length());
            } else if (arg.startsWith("--markdown=")) {
                markdown = Path.of(arg.substring("--markdown=".length()));
            } else if (arg.startsWith("--threshold=")) {
                String kv = arg.substring("--threshold=".length());
                int eq = kv.indexOf('=');
                if (eq <= 0) {
                    throw new IllegalArgumentException("--threshold takes metric=percent: " + arg);
                }
                thresholds.put(kv.substring(0, eq), Double.parseDouble(kv.substring(eq + 1)));
            } else if (arg.equals("--fail")) {
                fail = true;
            } else {
                throw new IllegalArgumentException("Unknown compare argument: " + arg);
            }
        }
        if (a.isEmpty() || b.isEmpty()) {
            throw new IllegalArgumentException("compare needs --a=<bundle>[,...] and --b=<bundle>[,...]");
        }
        Result result = compare(labelA, read(a), labelB, read(b), thresholds);
        String md = markdown(result, a, b);
        System.out.print(md);
        if (markdown != null) {
            Files.writeString(markdown, md, StandardCharsets.UTF_8);
        }
        return fail && result.regressed() ? 1 : 0;
    }

    private static List<Path> paths(String csv) {
        return Arrays.stream(csv.split(",")).map(String::trim).filter(s -> !s.isEmpty()).map(Path::of).toList();
    }

    /** Reads each bundle's {@code summary.json} metrics; fails on a bundle that isn't a cost run. */
    static List<Map<String, Double>> read(List<Path> bundles) {
        List<Map<String, Double>> out = new ArrayList<>();
        for (Path dir : bundles) {
            JsonNode summary = BenchJson.read(dir.resolve("summary.json"));
            JsonNode metrics = summary.get("metrics");
            if (metrics == null || !metrics.isObject()) {
                throw new IllegalArgumentException(dir + " is not a cost bundle (summary.json has no metrics)");
            }
            Map<String, Double> m = new TreeMap<>();
            for (Map.Entry<String, JsonNode> e : metrics.properties()) {
                m.put(e.getKey(), e.getValue().asDouble());
            }
            out.add(m);
        }
        return out;
    }

    static Result compare(
        String labelA, List<Map<String, Double>> a, String labelB, List<Map<String, Double>> b, Map<String, Double> thresholds
    ) {
        Set<String> metrics = new LinkedHashSet<>();
        a.forEach(m -> metrics.addAll(m.keySet()));
        List<String> warnings = new ArrayList<>();
        boolean gated = a.size() >= MIN_RUNS && b.size() >= MIN_RUNS;
        if (!gated) {
            warnings.add("Fewer than " + MIN_RUNS + " runs on a side, so the noise is unknown and nothing is gated.");
        }
        List<Row> rows = new ArrayList<>();
        for (String metric : metrics) {
            double[] va = values(a, metric);
            double[] vb = values(b, metric);
            if (va.length != a.size() || vb.length != b.size()) {
                warnings.add("Metric " + metric + " is missing from some bundles.");
                if (va.length == 0 || vb.length == 0) {
                    continue;
                }
            }
            double ma = median(va);
            double mb = median(vb);
            double delta = ma == 0 ? (mb == 0 ? 0 : 100) : (mb - ma) / ma * 100;
            double noise = Math.max(spread(va), spread(vb));
            Double threshold = thresholds.getOrDefault(metric, thresholds.get(metric.substring(metric.lastIndexOf('.') + 1)));
            String verdict;
            if (threshold == null || !gated) {
                verdict = "info";
            } else if (delta > Math.max(threshold, NOISE_FACTOR * noise)) {
                verdict = "regressed";
            } else if (delta < -Math.max(threshold, NOISE_FACTOR * noise)) {
                verdict = "improved";
            } else {
                verdict = "same";
            }
            rows.add(new Row(metric, ma, mb, delta, noise, threshold, verdict));
        }
        return new Result(labelA, labelB, a.size(), b.size(), List.copyOf(rows), List.copyOf(warnings));
    }

    private static double[] values(List<Map<String, Double>> runs, String metric) {
        return runs.stream().map(m -> m.get(metric)).filter(java.util.Objects::nonNull).mapToDouble(Double::doubleValue)
            .toArray();
    }

    static double median(double[] values) {
        double[] sorted = values.clone();
        Arrays.sort(sorted);
        int n = sorted.length;
        return n % 2 == 1 ? sorted[n / 2] : (sorted[n / 2 - 1] + sorted[n / 2]) / 2;
    }

    /** (max - min) / median, in percent; 0 for a single value. */
    static double spread(double[] values) {
        if (values.length < 2) {
            return 0;
        }
        double min = Arrays.stream(values).min().orElse(0);
        double max = Arrays.stream(values).max().orElse(0);
        double med = median(values);
        return med == 0 ? 0 : (max - min) / Math.abs(med) * 100;
    }

    static String markdown(Result r, List<Path> a, List<Path> b) {
        StringBuilder sb = new StringBuilder();
        sb.append(String.format(Locale.ROOT, "### Cost A/B: %s (%d run%s) vs %s (%d run%s)%n%n", r.labelA(), r.runsA(),
            r.runsA() == 1 ? "" : "s", r.labelB(), r.runsB(), r.runsB() == 1 ? "" : "s"));
        sb.append(engines("A", a)).append(engines("B", b));
        long regressed = r.rows().stream().filter(x -> x.verdict().equals("regressed")).count();
        long improved = r.rows().stream().filter(x -> x.verdict().equals("improved")).count();
        sb.append(String.format(Locale.ROOT, "%n**%s**: %d regressed, %d improved, %d unchanged within threshold.%n%n",
            regressed > 0 ? "Regression" : "No regression", regressed, improved,
            r.rows().stream().filter(x -> x.verdict().equals("same")).count()));
        sb.append("Per unit: push metrics per draft pushed, drain metrics per task executed. Noise is the larger spread "
            + "within either side; a change must beat both twice the noise and the threshold.\n\n");
        sb.append("| Metric | ").append(r.labelA()).append(" | ").append(r.labelB())
            .append(" | Δ | Noise | Threshold | |\n|---|---:|---:|---:|---:|---:|---|\n");
        List<Row> shown = new ArrayList<>();
        r.rows().stream().filter(x -> x.verdict().equals("regressed")).forEach(shown::add);
        r.rows().stream().filter(x -> x.verdict().equals("improved")).forEach(shown::add);
        r.rows().stream().filter(x -> x.metric().startsWith("all.") && !shown.contains(x)).forEach(shown::add);
        r.rows().stream().filter(x -> !shown.contains(x) && Math.abs(x.deltaPct()) >= 0.5).forEach(shown::add);
        for (Row row : shown) {
            Double threshold = row.thresholdPct();
            sb.append(String.format(Locale.ROOT, "| `%s` | %s | %s | %+.2f%% | %.2f%% | %s | %s |%n", row.metric(),
                number(row.a()), number(row.b()), row.deltaPct(), row.noisePct(),
                threshold == null ? "–" : String.format(Locale.ROOT, "+%.1f%%", threshold), icon(row.verdict())));
        }
        int hidden = r.rows().size() - shown.size();
        if (hidden > 0) {
            sb.append(String.format(Locale.ROOT, "%n%d more metrics moved less than 0.5%%.%n", hidden));
        }
        for (String w : r.warnings()) {
            sb.append("\n> ").append(w).append('\n');
        }
        return sb.toString();
    }

    private static String engines(String side, List<Path> bundles) {
        Set<String> cores = new LinkedHashSet<>();
        Set<String> fingerprints = new LinkedHashSet<>();
        for (Path dir : bundles) {
            Path meta = dir.resolve("meta.json");
            if (Files.exists(meta)) {
                JsonNode core = BenchJson.read(meta).get("vardeCore");
                cores.add(core == null ? "?" : core.asString());
            }
            Path fp = dir.resolve("fingerprint.json");
            if (Files.exists(fp)) {
                JsonNode cpu = BenchJson.read(fp).get("cpuModel");
                fingerprints.add(cpu == null ? "?" : cpu.asString());
            }
        }
        return String.format(Locale.ROOT, "- %s: varde-core %s on %s%n", side, String.join(", ", cores),
            String.join(", ", fingerprints));
    }

    private static String number(double v) {
        double abs = Math.abs(v);
        return String.format(Locale.ROOT, abs >= 100 ? "%.0f" : abs >= 10 ? "%.1f" : abs >= 1 ? "%.2f" : "%.4f", v);
    }

    private static String icon(String verdict) {
        return switch (verdict) {
            case "regressed" -> "🔴 worse";
            case "improved" -> "🟢 better";
            case "same" -> "same";
            default -> "info";
        };
    }
}
