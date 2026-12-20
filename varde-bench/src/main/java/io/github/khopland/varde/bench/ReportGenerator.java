package io.github.khopland.varde.bench;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.ToDoubleFunction;

import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;

/**
 * {@code report}: renders bundles as one self-contained HTML page, with inline SVG charts and no scripts or external
 * files, so it can be committed as {@code docs/benchmark-report.html} and opened from disk.
 *
 * <pre>
 *   report --out=docs/benchmark-report.html [--title=...] [--repo=https://github.com/khopland/varde]
 *          [--bundle-url=https://github.com/khopland/varde/tree/bench-results/kveldstad] runs/a runs/b ...
 * </pre>
 *
 * <p>Each bundle gets a section. A load run shows throughput, p99, backlog, dead tuples and table and index size over
 * time; a {@code ramp} also shows each step and the knee; a {@code cost} or {@code singular-sweep} run shows its
 * per-task metrics. Every section ends with the bundle's fingerprint. Commits link to {@code --repo}, and a bundle's
 * name links to {@code --bundle-url}/name when that is given.
 */
final class ReportGenerator {

    /** Most points one chart line draws; longer series are thinned evenly. */
    static final int MAX_POINTS = 600;

    private static final String[] PALETTE = {"var(--s1)", "var(--s2)", "var(--s3)"};

    record Options(Path out, String title, String repo, @Nullable String bundleUrl, List<Path> bundles) {}

    /** One bundle as read from disk. */
    record Run(String name, JsonNode meta, JsonNode summary, @Nullable JsonNode fingerprint, List<JsonNode> series) {

        String scenario() {
            return text(meta, "scenario", text(summary, "scenario", "?"));
        }

        @Nullable String commit() {
            String c = text(meta, "gitCommit", "");
            return c.isEmpty() ? null : c;
        }

        String environment() {
            return fingerprint == null ? "?" : text(fingerprint, "environment", "?");
        }

        boolean isLoad() {
            return summary.has("executed") && summary.has("seconds");
        }
    }

    private ReportGenerator() {}

    static void run(String[] args) throws IOException {
        Options options = parse(args);
        List<Run> runs = new ArrayList<>();
        for (Path bundle : options.bundles()) {
            runs.add(read(bundle));
        }
        String html = render(options, runs, Instant.now());
        Path parent = options.out().toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        Files.writeString(options.out(), html, StandardCharsets.UTF_8);
        System.out.println("Wrote " + options.out() + " (" + runs.size() + " bundles, " + html.length() / 1024 + " KiB)");
    }

    static Options parse(String[] args) {
        Path out = null;
        String title = "Varde benchmarks";
        String repo = "https://github.com/khopland/varde";
        String bundleUrl = null;
        List<Path> bundles = new ArrayList<>();
        for (String arg : args) {
            if (arg.startsWith("--out=")) {
                out = Path.of(arg.substring("--out=".length()));
            } else if (arg.startsWith("--title=")) {
                title = arg.substring("--title=".length());
            } else if (arg.startsWith("--repo=")) {
                repo = stripSlash(arg.substring("--repo=".length()));
            } else if (arg.startsWith("--bundle-url=")) {
                bundleUrl = stripSlash(arg.substring("--bundle-url=".length()));
            } else if (arg.startsWith("--")) {
                throw new IllegalArgumentException("Unknown report argument: " + arg);
            } else {
                bundles.add(Path.of(arg));
            }
        }
        if (out == null || bundles.isEmpty()) {
            throw new IllegalArgumentException("report needs --out=<file.html> and at least one bundle directory");
        }
        return new Options(out, title, repo, bundleUrl, List.copyOf(bundles));
    }

    static Run read(Path dir) throws IOException {
        Path summary = dir.resolve("summary.json");
        if (!Files.exists(summary)) {
            throw new IllegalArgumentException(dir + " has no summary.json: not a finished bundle");
        }
        JsonNode meta = Files.exists(dir.resolve("meta.json")) ? BenchJson.read(dir.resolve("meta.json"))
            : BenchJson.MAPPER.createObjectNode();
        JsonNode fingerprint = Files.exists(dir.resolve("fingerprint.json")) ? BenchJson.read(dir.resolve("fingerprint.json"))
            : null;
        JsonNode summaryNode = BenchJson.read(summary);
        List<JsonNode> series = new ArrayList<>();
        Path seriesFile = dir.resolve("series.jsonl");
        if (Files.exists(seriesFile)) {
            for (String line : Files.readAllLines(seriesFile, StandardCharsets.UTF_8)) {
                if (!line.isBlank()) {
                    series.add(BenchJson.MAPPER.readTree(line));
                }
            }
        } else if (summaryNode.path("samples").isArray()) {
            summaryNode.path("samples").forEach(series::add);
        }
        Path name = dir.toAbsolutePath().normalize().getFileName();
        return new Run(name == null ? dir.toString() : name.toString(), meta, summaryNode, fingerprint, series);
    }

    // ---------------------------------------------------------------- page

    static String render(Options options, List<Run> runs, Instant now) {
        StringBuilder h = new StringBuilder(64 * 1024);
        h.append("<!doctype html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n")
            .append("<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n")
            .append("<title>").append(esc(options.title())).append("</title>\n<style>").append(CSS).append("</style>\n")
            .append("</head>\n<body>\n<main>\n");
        h.append("<header><h1>").append(esc(options.title())).append("</h1>\n<p class=\"sub\">Generated ")
            .append(DateTimeFormatter.ISO_LOCAL_DATE_TIME.format(now.atOffset(ZoneOffset.UTC).withNano(0)))
            .append(" UTC by <code>varde-bench report</code> from ").append(runs.size())
            .append(runs.size() == 1 ? " bundle" : " bundles").append(". Commits: ");
        Set<String> commits = new LinkedHashSet<>();
        Set<String> environments = new LinkedHashSet<>();
        for (Run run : runs) {
            String commit = run.commit();
            if (commit != null) {
                commits.add(commit);
            }
            environments.add(run.environment());
        }
        if (commits.isEmpty()) {
            h.append("unknown");
        }
        int i = 0;
        for (String commit : commits) {
            h.append(i++ > 0 ? ", " : "").append(commitLink(options, commit));
        }
        h.append(". Environments: ").append(esc(String.join(", ", environments))).append(".</p>\n");
        h.append("<p class=\"sub\">Throughput and latency are only comparable within one environment; the per-task ")
            .append("costs (WAL, round trips, statements, buffers) are comparable everywhere.</p></header>\n");

        overview(h, options, runs);
        for (Run run : runs) {
            section(h, options, run);
        }
        h.append("</main>\n</body>\n</html>\n");
        return h.toString();
    }

    private static void overview(StringBuilder h, Options options, List<Run> runs) {
        h.append("<section class=\"card\"><h2>Overview</h2>\n<div class=\"scroll\"><table>\n<thead><tr>")
            .append("<th>Run</th><th>Scenario</th><th>Environment</th><th>Commit</th><th>Started</th>")
            .append("<th class=\"n\">Offered/s</th><th class=\"n\">Done/s</th><th class=\"n\">p50 ms</th>")
            .append("<th class=\"n\">p99 ms</th><th class=\"n\">Max ready</th><th class=\"n\">WAL B/task</th>")
            .append("<th class=\"n\">Round trips/task</th><th>Result</th></tr></thead>\n<tbody>\n");
        for (Run run : runs) {
            JsonNode s = run.summary();
            h.append("<tr><td><a href=\"#").append(anchor(run)).append("\">").append(esc(run.name())).append("</a></td><td>")
                .append(esc(run.scenario())).append("</td><td>").append(esc(run.environment())).append("</td><td>")
                .append(commitLink(options, run.commit())).append("</td><td>").append(esc(started(run))).append("</td>");
            if (run.isLoad()) {
                double executed = num(s, "executed");
                double seconds = completionSeconds(s);
                boolean ramp = s.path("steps").isArray() && !s.path("steps").isEmpty();
                double rate = ramp ? 0 : s.path("options").path("rate").asDouble();
                boolean timed = num(s, "p99Ms") > 0;
                h.append(td(rate > 0 ? fmt(rate) : "–"))
                    .append(td(seconds > 0 && !ramp ? fmt(executed / seconds) : "–"))
                    .append(td(timed ? fmt(num(s, "p50Ms")) : "–")).append(td(timed ? fmt(num(s, "p99Ms")) : "–"))
                    .append(td(fmt(num(s, "maxReady"))))
                    .append(td(executed > 0 ? fmt(num(s, "walBytes") / executed) : "–"))
                    .append(td(executed > 0 ? fmt2(num(s, "roundTrips") / executed) : "–"));
            } else {
                JsonNode m = s.path("metrics");
                h.append(td("–")).append(td("–")).append(td("–")).append(td("–")).append(td("–"))
                    .append(td(m.has("all.drain.walBytes") ? fmt(m.path("all.push.walBytes").asDouble()
                        + m.path("all.drain.walBytes").asDouble()) : "–"))
                    .append(td(m.has("all.drain.roundTrips") ? fmt2(m.path("all.push.roundTrips").asDouble()
                        + m.path("all.drain.roundTrips").asDouble()) : "–"));
            }
            h.append("<td>").append(esc(verdict(run))).append("</td></tr>\n");
        }
        h.append("</tbody></table></div></section>\n");
    }

    private static void section(StringBuilder h, Options options, Run run) {
        JsonNode s = run.summary();
        h.append("<section class=\"card\" id=\"").append(anchor(run)).append("\">\n<h2>").append(esc(run.scenario()))
            .append(" <span class=\"muted\">· ").append(esc(run.environment())).append(" · ")
            .append(commitLink(options, run.commit())).append("</span></h2>\n<p class=\"sub\">");
        if (options.bundleUrl() != null) {
            h.append("<a href=\"").append(esc(options.bundleUrl() + "/" + run.name())).append("\">")
                .append(esc(run.name())).append("</a>");
        } else {
            h.append("<code>").append(esc(run.name())).append("</code>");
        }
        h.append(" · started ").append(esc(started(run)));
        JsonNode args = run.meta().path("args");
        if (args.isArray() && !args.isEmpty()) {
            List<String> shown = new ArrayList<>();
            args.forEach(a -> {
                String v = a.asString();
                if (!v.startsWith("--jdbc-url") && !v.startsWith("--user") && !v.startsWith("--password")
                    && !v.startsWith("--out=")) {
                    shown.add(v);
                }
            });
            h.append(" · <code>").append(esc(String.join(" ", shown))).append("</code>");
        }
        h.append("</p>\n");

        if (run.isLoad()) {
            loadKpis(h, run);
            if (s.path("steps").isArray() && !s.path("steps").isEmpty()) {
                ramp(h, s);
            }
            loadCharts(h, run);
            storage(h, s);
        }
        if (s.path("metrics").isObject()) {
            metrics(h, s.path("metrics"));
        }
        JsonNode notes = s.path("notes");
        if (notes.isArray() && !notes.isEmpty()) {
            h.append("<ul class=\"notes\">");
            notes.forEach(n -> h.append("<li>").append(esc(n.asString())).append("</li>"));
            h.append("</ul>\n");
        }
        fingerprint(h, run);
        h.append("</section>\n");
    }

    private static void loadKpis(StringBuilder h, Run run) {
        JsonNode s = run.summary();
        double executed = num(s, "executed");
        double seconds = completionSeconds(s);
        h.append("<div class=\"kpis\">");
        kpi(h, "Completed", fmt(executed), seconds > 0 ? fmt(executed / seconds) + "/s over " + duration(seconds) : "");
        kpi(h, "Latency p50 / p99", fmt(num(s, "p50Ms")) + " / " + fmt(num(s, "p99Ms")) + " ms",
            "p99.9 " + fmt(num(s, "p999Ms")) + " ms, max " + fmt(num(s, "maxMs")) + " ms");
        kpi(h, "Max ready backlog", fmt(num(s, "maxReady")),
            "drained " + fmt2(num(s, "drainSecondsAfterStop")) + " s after stop");
        kpi(h, "Per task", executed > 0 ? fmt(num(s, "walBytes") / executed) + " B WAL" : "–",
            executed > 0 ? fmt2(num(s, "roundTrips") / executed) + " round trips, "
                + fmt2(num(s, "transactions") / executed) + " transactions" : "");
        kpi(h, "Retried / dead letters", fmt(num(s, "retried")) + " / " + fmt(num(s, "deadLettered")),
            "SINGULAR overlaps " + fmt(num(s, "singularOverlaps")));
        h.append("</div>\n");
    }

    private static void ramp(StringBuilder h, JsonNode s) {
        JsonNode steps = s.path("steps");
        String knee = s.path("kneeRate").isNumber() ? fmt(s.path("kneeRate").asDouble()) + "/s" : "not reached";
        h.append("<h3>Ramp: knee ").append(esc(knee)).append("</h3>\n");
        if (s.path("rampStop").isString()) {
            h.append("<p class=\"sub\">Stopped: ").append(esc(s.path("rampStop").asString())).append("</p>\n");
        }
        List<double[]> done = new ArrayList<>();
        List<double[]> offered = new ArrayList<>();
        List<double[]> p99 = new ArrayList<>();
        for (JsonNode step : steps) {
            double rate = step.path("rate").asDouble();
            offered.add(new double[] {rate, rate});
            done.add(new double[] {rate, step.path("completedPerSec").asDouble()});
            p99.add(new double[] {rate, step.path("p99Ms").asDouble()});
        }
        h.append("<div class=\"charts\">");
        chart(h, "Completed per second by offered rate", "offered/s", List.of(
            new Series("completed/s", done), new Series("offered/s", offered)), false);
        chart(h, "p99 latency by offered rate (ms)", "offered/s", List.of(new Series("p99 ms", p99)), false);
        h.append("</div>\n<details><summary>Steps</summary><div class=\"scroll\"><table><thead><tr>")
            .append("<th class=\"n\">Offered/s</th><th class=\"n\">Done/s</th><th class=\"n\">p50 ms</th>")
            .append("<th class=\"n\">p99 ms</th><th class=\"n\">Max ms</th><th class=\"n\">Ready at end</th>")
            .append("<th>Healthy</th></tr></thead><tbody>");
        for (JsonNode step : steps) {
            h.append("<tr>").append(td(fmt(step.path("rate").asDouble())))
                .append(td(fmt(step.path("completedPerSec").asDouble())))
                .append(td(fmt(step.path("p50Ms").asDouble()))).append(td(fmt(step.path("p99Ms").asDouble())))
                .append(td(fmt(step.path("maxMs").asDouble()))).append(td(fmt(step.path("readyAtEnd").asDouble())))
                .append("<td>").append(step.path("healthy").asBoolean() ? "yes" : "<b>no</b>").append("</td></tr>");
        }
        h.append("</tbody></table></div></details>\n");
    }

    private static void loadCharts(StringBuilder h, Run run) {
        List<JsonNode> series = thin(run.series());
        if (series.size() < 2) {
            return;
        }
        h.append("<h3>Over time</h3>\n<div class=\"charts\">");
        if (series.stream().anyMatch(n -> n.path("completedPerSec").asDouble() > 0)) {
            chart(h, "Completed per second", "minutes",
                List.of(new Series("completed/s", points(series, n -> n.path("completedPerSec").asDouble()))), true);
        }
        chart(h, "Latency (ms, per sample)", "minutes", List.of(
            new Series("p99", points(series, n -> n.path("p99Ms").asDouble())),
            new Series("p50", points(series, n -> n.path("p50Ms").asDouble()))), true);
        chart(h, "Ready backlog", "minutes",
            List.of(new Series("ready", points(series, n -> n.path("ready").asDouble()))), true);
        chart(h, "Dead tuples", "minutes",
            List.of(new Series("dead tuples", points(series, n -> n.path("deadTuples").asDouble()))), true);
        chart(h, "run_queue and index size (MiB)", "minutes", List.of(
            new Series("run_queue", points(series, n -> n.path("runQueueBytes").asDouble() / MIB)),
            new Series("indexes", points(series, n -> n.path("indexBytes").asDouble() / MIB))), true);
        chart(h, "Oldest transaction (s)", "minutes",
            List.of(new Series("oldest xact", points(series, n -> n.path("oldestXactSeconds").asDouble()))), true);
        h.append("</div>\n");
    }

    private static final double MIB = 1024.0 * 1024.0;

    private static void storage(StringBuilder h, JsonNode s) {
        JsonNode indexes = s.path("indexes");
        JsonNode tables = s.path("tables");
        if (indexes.isArray() && !indexes.isEmpty()) {
            h.append("<details><summary>Indexes</summary><div class=\"scroll\"><table><thead><tr><th>Index</th>")
                .append("<th class=\"n\">Scans</th><th class=\"n\">Tuples read</th><th class=\"n\">Size at end</th>")
                .append("<th class=\"n\">Peak size</th></tr></thead><tbody>");
            for (JsonNode ix : indexes) {
                h.append("<tr><td><code>").append(esc(ix.path("index").asString())).append("</code></td>")
                    .append(td(fmt(ix.path("scans").asDouble()))).append(td(fmt(ix.path("tuplesRead").asDouble())))
                    .append(td(bytes(ix.path("bytesEnd").asDouble()))).append(td(bytes(ix.path("bytesPeak").asDouble())))
                    .append("</tr>");
            }
            h.append("</tbody></table></div></details>\n");
        }
        if (tables.isArray() && !tables.isEmpty()) {
            h.append("<details><summary>Tables</summary><div class=\"scroll\"><table><thead><tr><th>Table</th>")
                .append("<th class=\"n\">Inserted</th><th class=\"n\">Updated</th><th class=\"n\">HOT</th>")
                .append("<th class=\"n\">Deleted</th><th class=\"n\">Dead at end</th><th class=\"n\">Autovacuums</th>")
                .append("</tr></thead><tbody>");
            for (JsonNode t : tables) {
                h.append("<tr><td><code>").append(esc(t.path("table").asString())).append("</code></td>")
                    .append(td(fmt(t.path("inserted").asDouble()))).append(td(fmt(t.path("updated").asDouble())))
                    .append(td(fmt(t.path("hotUpdated").asDouble()))).append(td(fmt(t.path("deleted").asDouble())))
                    .append(td(fmt(t.path("deadTuplesEnd").asDouble()))).append(td(fmt(t.path("autovacuums").asDouble())))
                    .append("</tr>");
            }
            h.append("</tbody></table></div></details>\n");
        }
    }

    /** Metrics named {@code <group>.<metric>} become one table: a row per group, a column per metric. */
    private static void metrics(StringBuilder h, JsonNode metrics) {
        Map<String, Map<String, Double>> byGroup = new LinkedHashMap<>();
        Set<String> columns = new LinkedHashSet<>();
        for (Map.Entry<String, JsonNode> e : metrics.properties()) {
            String key = e.getKey();
            int dot = key.lastIndexOf('.');
            String group = dot < 0 ? "" : key.substring(0, dot);
            String metric = dot < 0 ? key : key.substring(dot + 1);
            byGroup.computeIfAbsent(group, g -> new TreeMap<>()).put(metric, e.getValue().asDouble());
            columns.add(metric);
        }
        List<String> cols = new ArrayList<>();
        for (String preferred : List.of("walBytes", "walRecords", "roundTrips", "statements", "commits", "btreeInserts",
            "sharedBuffers", "msPerClaim")) {
            if (columns.remove(preferred)) {
                cols.add(preferred);
            }
        }
        cols.addAll(columns);
        h.append("<h3>Per-task cost</h3>\n<div class=\"scroll\"><table><thead><tr><th>Phase</th>");
        for (String c : cols) {
            h.append("<th class=\"n\">").append(esc(c)).append("</th>");
        }
        h.append("</tr></thead><tbody>");
        for (Map.Entry<String, Map<String, Double>> e : byGroup.entrySet()) {
            h.append("<tr><td><code>").append(esc(e.getKey())).append("</code></td>");
            for (String c : cols) {
                Double v = e.getValue().get(c);
                h.append(td(v == null ? "–" : fmt2(v)));
            }
            h.append("</tr>");
        }
        h.append("</tbody></table></div>\n");
    }

    private static void fingerprint(StringBuilder h, Run run) {
        JsonNode f = run.fingerprint();
        h.append("<details><summary>Environment fingerprint</summary><dl class=\"fp\">");
        dt(h, "Commit", run.commit() == null ? "unknown" : run.commit());
        dt(h, "varde-core", text(run.meta(), "vardeCore", "?"));
        if (f != null) {
            dt(h, "Environment", text(f, "environment", "?"));
            dt(h, "CPU", text(f, "cpuModel", "?") + " (" + f.path("cpus").asInt() + " visible)");
            dt(h, "Memory", bytes(f.path("memoryBytes").asDouble()));
            dt(h, "OS", text(f, "os", "?"));
            dt(h, "Java", text(f, "java", "?"));
            dt(h, "Postgres", text(f, "postgres", "?"));
            for (Map.Entry<String, JsonNode> e : f.path("extras").properties()) {
                dt(h, e.getKey(), e.getValue().asString());
            }
            JsonNode settings = f.path("postgresSettings");
            List<String> shown = new ArrayList<>();
            for (String key : List.of("shared_buffers", "max_wal_size", "synchronous_commit", "work_mem",
                "maintenance_work_mem", "effective_cache_size", "random_page_cost", "checkpoint_timeout",
                "wal_level", "full_page_writes")) {
                if (settings.has(key)) {
                    shown.add(key + "=" + settings.path(key).asString());
                }
            }
            JsonNode runSettings = run.summary().path("settings");
            for (String key : List.of("autovacuum", "autovacuum_naptime")) {
                if (runSettings.has(key)) {
                    shown.add(key + "=" + runSettings.path(key).asString());
                }
            }
            if (!shown.isEmpty()) {
                dt(h, "Settings", String.join(", ", shown));
            }
        }
        h.append("</dl></details>\n");
    }

    // ---------------------------------------------------------------- charts

    record Series(String label, List<double[]> points) {}

    /** A line chart as inline SVG; {@code minutes} labels the x axis in minutes from the first point. */
    static void chart(StringBuilder h, String title, String xLabel, List<Series> series, boolean minutes) {
        final int w = 640;
        final int ht = 200;
        final int left = 56;
        final int right = 12;
        final int top = 12;
        final int bottom = 28;
        double xMax = 0;
        double xMin = Double.MAX_VALUE;
        double yMax = 0;
        for (Series s : series) {
            for (double[] p : s.points()) {
                xMin = Math.min(xMin, p[0]);
                xMax = Math.max(xMax, p[0]);
                yMax = Math.max(yMax, p[1]);
            }
        }
        if (xMin == Double.MAX_VALUE) {
            return;
        }
        if (xMax <= xMin) {
            xMax = xMin + 1;
        }
        double yTop = nice(yMax);
        double plotW = w - left - right;
        double plotH = ht - top - bottom;
        double x0 = xMin;
        double xSpan = xMax - xMin;
        h.append("<figure><figcaption>").append(esc(title));
        if (series.size() > 1) {
            for (int i = 0; i < series.size(); i++) {
                h.append(" <span class=\"key\" style=\"--c:").append(PALETTE[i % PALETTE.length]).append("\">")
                    .append(esc(series.get(i).label())).append("</span>");
            }
        }
        h.append("</figcaption><svg viewBox=\"0 0 ").append(w).append(' ').append(ht)
            .append("\" role=\"img\" aria-label=\"").append(esc(title)).append("\">");
        for (int i = 0; i <= 4; i++) {
            double v = yTop * i / 4;
            double y = top + plotH - plotH * i / 4;
            h.append("<line class=\"grid\" x1=\"").append(left).append("\" x2=\"").append(w - right).append("\" y1=\"")
                .append(f1(y)).append("\" y2=\"").append(f1(y)).append("\"/>")
                .append("<text class=\"ax\" x=\"").append(left - 6).append("\" y=\"").append(f1(y + 4))
                .append("\" text-anchor=\"end\">").append(esc(compact(v))).append("</text>");
        }
        for (int i = 0; i <= 5; i++) {
            double xv = x0 + xSpan * i / 5;
            double x = left + plotW * i / 5;
            double shown = minutes ? (xv - x0) / 60 : xv;
            String label = Math.abs(minutes ? xSpan / 60 : xSpan) >= 10 ? compact(Math.rint(shown)) : compact(shown);
            h.append("<text class=\"ax\" x=\"").append(f1(x)).append("\" y=\"").append(ht - 10)
                .append("\" text-anchor=\"middle\">").append(esc(label)).append("</text>");
        }
        h.append("<text class=\"ax\" x=\"").append(w - right).append("\" y=\"").append(ht - 10)
            .append("\" text-anchor=\"end\" dy=\"-12\">").append(esc(xLabel)).append("</text>");
        for (int i = series.size() - 1; i >= 0; i--) {
            StringBuilder d = new StringBuilder();
            for (double[] p : series.get(i).points()) {
                double x = left + plotW * (p[0] - x0) / xSpan;
                double y = top + plotH - plotH * Math.min(p[1], yTop) / yTop;
                d.append(d.length() == 0 ? "M" : "L").append(f1(x)).append(',').append(f1(y));
            }
            h.append("<path class=\"line\" style=\"stroke:").append(PALETTE[i % PALETTE.length]).append("\" d=\"")
                .append(d).append("\"/>");
        }
        h.append("</svg></figure>");
    }

    /** The smallest 1, 2, 2.5 or 5 times a power of ten at or above {@code v}. */
    static double nice(double v) {
        if (v <= 0 || Double.isNaN(v) || Double.isInfinite(v)) {
            return 1;
        }
        double p = Math.pow(10, Math.floor(Math.log10(v)));
        for (double m : new double[] {1, 2, 2.5, 5, 10}) {
            if (m * p >= v) {
                return m * p;
            }
        }
        return 10 * p;
    }

    static List<JsonNode> thin(List<JsonNode> series) {
        if (series.size() <= MAX_POINTS) {
            return series;
        }
        List<JsonNode> out = new ArrayList<>(MAX_POINTS);
        double step = (double) series.size() / MAX_POINTS;
        for (int i = 0; i < MAX_POINTS; i++) {
            out.add(series.get((int) (i * step)));
        }
        out.add(series.get(series.size() - 1));
        return out;
    }

    private static List<double[]> points(List<JsonNode> series, ToDoubleFunction<JsonNode> y) {
        List<double[]> points = new ArrayList<>(series.size());
        for (JsonNode n : series) {
            points.add(new double[] {n.path("t").asDouble(), y.applyAsDouble(n)});
        }
        return points;
    }

    // ---------------------------------------------------------------- helpers

    private static String verdict(Run run) {
        JsonNode s = run.summary();
        if (s.path("kneeRate").isNumber()) {
            return "knee " + fmt(s.path("kneeRate").asDouble()) + "/s";
        }
        if (run.isLoad()) {
            double rate = s.path("options").path("rate").asDouble();
            double seconds = completionSeconds(s);
            if (rate > 0 && seconds > 0) {
                double done = num(s, "executed") / seconds;
                return done >= rate * 0.98 ? "kept up" : "fell behind (" + fmt(100 * done / rate) + "% of offered)";
            }
            return "drained in " + duration(num(s, "drainSecondsAfterStop"));
        }
        return s.path("metrics").isObject() ? s.path("metrics").size() + " metrics" : "";
    }

    /**
     * The seconds the executed tasks took. With a producer that is the measured run plus the drain after it stopped,
     * since {@code executed} counts the tasks drained then too: dividing by the run alone would let a run that fell
     * behind and caught up afterwards look as if it kept up. Without one ({@code --rate=0}) the run is the drain.
     */
    private static double completionSeconds(JsonNode summary) {
        double seconds = num(summary, "seconds");
        boolean produced = summary.path("options").path("rate").asDouble() > 0;
        return seconds > 0 && produced ? seconds + Math.max(0, num(summary, "drainSecondsAfterStop")) : seconds;
    }

    private static String commitLink(Options options, @Nullable String commit) {
        if (commit == null) {
            return "unknown";
        }
        String shortSha = commit.length() > 10 ? commit.substring(0, 10) : commit;
        return "<a href=\"" + esc(options.repo() + "/commit/" + commit) + "\"><code>" + esc(shortSha) + "</code></a>";
    }

    private static String started(Run run) {
        String at = text(run.meta(), "startedAt", "");
        return at.length() >= 16 ? at.substring(0, 16).replace('T', ' ') : at;
    }

    private static String anchor(Run run) {
        return "run-" + run.name().replaceAll("[^A-Za-z0-9_-]", "-");
    }

    private static void kpi(StringBuilder h, String label, String value, String sub) {
        h.append("<div class=\"kpi\"><div class=\"kl\">").append(esc(label)).append("</div><div class=\"kv\">")
            .append(esc(value)).append("</div><div class=\"ks\">").append(esc(sub)).append("</div></div>");
    }

    private static void dt(StringBuilder h, String term, String value) {
        h.append("<dt>").append(esc(term)).append("</dt><dd>").append(esc(value)).append("</dd>");
    }

    private static String td(String value) {
        return "<td class=\"n\">" + esc(value) + "</td>";
    }

    static String text(JsonNode node, String field, String fallback) {
        JsonNode v = node.path(field);
        return v.isMissingNode() || v.isNull() ? fallback : v.asString();
    }

    private static double num(JsonNode node, String field) {
        return node.path(field).asDouble();
    }

    private static String stripSlash(String s) {
        return s.endsWith("/") ? s.substring(0, s.length() - 1) : s;
    }

    static String esc(String s) {
        StringBuilder b = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '<' -> b.append("&lt;");
                case '>' -> b.append("&gt;");
                case '&' -> b.append("&amp;");
                case '"' -> b.append("&quot;");
                case '\'' -> b.append("&#39;");
                default -> b.append(c);
            }
        }
        return b.toString();
    }

    static String fmt(double v) {
        if (Math.abs(v) >= 100 || v == Math.rint(v)) {
            return String.format(Locale.ROOT, "%,.0f", v);
        }
        return String.format(Locale.ROOT, "%,.1f", v);
    }

    private static String fmt2(double v) {
        return Math.abs(v) >= 100 ? fmt(v) : String.format(Locale.ROOT, "%.2f", v);
    }

    private static String f1(double v) {
        return String.format(Locale.ROOT, "%.1f", v);
    }

    /** Axis labels: 1.5k, 2M. */
    static String compact(double v) {
        double a = Math.abs(v);
        if (a >= 1e9) {
            return trim(v / 1e9) + "G";
        }
        if (a >= 1e6) {
            return trim(v / 1e6) + "M";
        }
        if (a >= 1e3) {
            return trim(v / 1e3) + "k";
        }
        return trim(v);
    }

    private static String trim(double v) {
        String s = String.format(Locale.ROOT, "%.2f", v);
        s = s.contains(".") ? s.replaceAll("0+$", "") : s;
        return s.endsWith(".") ? s.substring(0, s.length() - 1) : s;
    }

    private static String bytes(double b) {
        if (b >= 1024 * MIB) {
            return String.format(Locale.ROOT, "%.1f GiB", b / (1024 * MIB));
        }
        if (b >= MIB) {
            return String.format(Locale.ROOT, "%.1f MiB", b / MIB);
        }
        return String.format(Locale.ROOT, "%.0f KiB", b / 1024);
    }

    private static String duration(double seconds) {
        if (seconds >= 3600) {
            return String.format(Locale.ROOT, "%.1f h", seconds / 3600);
        }
        if (seconds >= 120) {
            return String.format(Locale.ROOT, "%.0f min", seconds / 60);
        }
        return String.format(Locale.ROOT, "%.1f s", seconds);
    }

    private static final String CSS = """
        :root{--bg:#fbfbfa;--card:#fff;--fg:#1d1f23;--muted:#6a707c;--border:#e3e4e8;--grid:#ececf0;
        --s1:#2f6fdb;--s2:#d9822b;--s3:#2a9d78;color-scheme:light dark}
        @media (prefers-color-scheme:dark){:root:not([data-theme="light"]){--bg:#121317;--card:#1a1c21;--fg:#e6e8ec;
        --muted:#959cab;--border:#2b2e36;--grid:#262930;--s1:#6ea0f5;--s2:#f0a45d;--s3:#55c49f}}
        :root[data-theme="dark"]{--bg:#121317;--card:#1a1c21;--fg:#e6e8ec;--muted:#959cab;--border:#2b2e36;
        --grid:#262930;--s1:#6ea0f5;--s2:#f0a45d;--s3:#55c49f}
        *{box-sizing:border-box}
        body{margin:0;background:var(--bg);color:var(--fg);font:14px/1.5 system-ui,-apple-system,"Segoe UI",sans-serif}
        main{max-width:1120px;margin:0 auto;padding:24px 16px 64px;display:flex;flex-direction:column;gap:16px}
        h1{font-size:24px;margin:0 0 4px}h2{font-size:17px;margin:0 0 4px}h3{font-size:14px;margin:18px 0 6px}
        a{color:var(--s1)}code{font:12.5px ui-monospace,SFMono-Regular,Menlo,monospace}
        .sub,.muted{color:var(--muted)}.sub{margin:2px 0 10px;font-size:13px;overflow-wrap:anywhere}
        .card{background:var(--card);border:1px solid var(--border);border-radius:10px;padding:16px;min-width:0}
        .scroll{overflow-x:auto}
        table{border-collapse:collapse;width:100%;font-size:12.5px}
        th,td{padding:5px 8px;border-bottom:1px solid var(--border);text-align:left;white-space:nowrap}
        th{color:var(--muted);font-weight:600}.n{text-align:right;font-variant-numeric:tabular-nums}
        .kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:10px;margin:8px 0}
        .kpi{border:1px solid var(--border);border-radius:8px;padding:10px 12px}
        .kl{font-size:11px;text-transform:uppercase;letter-spacing:.05em;color:var(--muted)}
        .kv{font-size:18px;font-weight:650;font-variant-numeric:tabular-nums}.ks{font-size:12px;color:var(--muted)}
        .charts{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,420px),1fr));gap:12px}
        figure{margin:0}figcaption{font-size:12.5px;font-weight:600;margin-bottom:2px}
        svg{width:100%;height:auto;display:block}
        .grid{stroke:var(--grid);stroke-width:1}.ax{fill:var(--muted);font-size:11px}
        .line{fill:none;stroke-width:1.6;stroke-linejoin:round}
        .key{font-weight:400;color:var(--muted);margin-left:8px}
        .key::before{content:"";display:inline-block;width:10px;height:3px;background:var(--c);margin-right:4px;vertical-align:middle}
        details{margin-top:10px}summary{cursor:pointer;color:var(--muted);font-size:13px}
        .fp{display:grid;grid-template-columns:max-content 1fr;gap:2px 14px;font-size:12.5px;margin:8px 0 0}
        .fp dt{color:var(--muted)}.fp dd{margin:0;overflow-wrap:anywhere}
        .notes{font-size:13px;color:var(--muted)}
        """;
}
