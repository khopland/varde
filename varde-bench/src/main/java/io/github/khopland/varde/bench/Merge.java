package io.github.khopland.varde.bench;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;

import org.HdrHistogram.Histogram;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * {@code merge}: combines a split load run into one bundle.
 *
 * <pre>
 *   merge --out=runs/merged runs/producer runs/worker-0 runs/worker-1 ...
 * </pre>
 *
 * <p>The first bundle must be the producer's. The merged {@code summary.json} is the producer's report with
 * executions, retries and SINGULAR overlaps summed over the workers, and latency percentiles taken from the
 * workers' histograms added together. It also lists each worker under {@code workers}. The producer's
 * {@code meta.json}, {@code fingerprint.json}, {@code series.jsonl} and {@code statements.jsonl} are copied, and each
 * worker's series goes to {@code workers/<n>.series.jsonl}.
 */
final class Merge {

    private Merge() {}

    static void run(String[] args) throws IOException {
        Path out = null;
        List<Path> bundles = new ArrayList<>();
        for (String arg : args) {
            if (arg.startsWith("--out=")) {
                out = Path.of(arg.substring("--out=".length()));
            } else if (arg.startsWith("--")) {
                throw new IllegalArgumentException("Unknown merge argument: " + arg);
            } else {
                bundles.add(Path.of(arg));
            }
        }
        if (out == null || bundles.size() < 2) {
            throw new IllegalArgumentException("merge needs --out=<dir>, the producer's bundle and at least one worker's");
        }
        ObjectNode merged = merge(bundles);
        Files.createDirectories(out.resolve("workers"));
        BenchJson.write(out.resolve("summary.json"), merged);
        Path producer = bundles.get(0);
        for (String file : List.of("meta.json", "fingerprint.json", "series.jsonl", "statements.jsonl")) {
            if (Files.exists(producer.resolve(file))) {
                Files.copy(producer.resolve(file), out.resolve(file), StandardCopyOption.REPLACE_EXISTING);
            }
        }
        for (int i = 1; i < bundles.size(); i++) {
            Path series = bundles.get(i).resolve("series.jsonl");
            if (Files.exists(series)) {
                Files.copy(series, out.resolve("workers").resolve((i - 1) + ".series.jsonl"),
                    StandardCopyOption.REPLACE_EXISTING);
            }
        }
        System.out.printf(java.util.Locale.ROOT, "Merged %d worker bundle(s) into %s: executed %d, p50 %.1f ms, p99 %.1f ms%n",
            bundles.size() - 1, out.toAbsolutePath(), merged.get("executed").asLong(), merged.get("p50Ms").asDouble(),
            merged.get("p99Ms").asDouble());
    }

    static ObjectNode merge(List<Path> bundles) {
        JsonNode producerSummary = BenchJson.read(bundles.get(0).resolve("summary.json"));
        if (!(producerSummary instanceof ObjectNode producer) || !"producer".equals(text(producer, "role"))) {
            throw new IllegalArgumentException(bundles.get(0) + " is not a producer bundle");
        }
        String runId = text(producer, "runId");
        Histogram latency = new Histogram(3);
        long executed = 0;
        long retried = 0;
        long deadLettered = 0;
        long overlaps = 0;
        ArrayNode workers = producer.putArray("workers");
        for (Path dir : bundles.subList(1, bundles.size())) {
            JsonNode worker = BenchJson.read(dir.resolve("summary.json"));
            if (!"worker".equals(text(worker, "role"))) {
                throw new IllegalArgumentException(dir + " is not a worker bundle");
            }
            if (!runId.equals(text(worker, "runId"))) {
                throw new IllegalArgumentException(dir + " belongs to run " + text(worker, "runId") + ", not " + runId);
            }
            executed += worker.get("executed").asLong();
            retried += worker.get("retried").asLong();
            deadLettered += worker.path("deadLettered").asLong();
            overlaps += worker.get("singularOverlaps").asLong();
            JsonNode encoded = worker.get("latencyHistogram");
            if (encoded != null && !encoded.isNull()) {
                latency.add(LatencyRecorder.decode(encoded.asString()));
            }
            ObjectNode w = workers.addObject();
            w.put("bundle", dir.toString());
            w.put("nodes", worker.get("nodes").asInt());
            w.put("executed", worker.get("executed").asLong());
            w.put("p99Ms", worker.get("p99Ms").asDouble());
        }
        producer.put("role", "merged");
        producer.put("executed", executed);
        producer.put("retried", retried);
        producer.put("deadLettered", deadLettered);
        producer.put("singularOverlaps", overlaps);
        producer.put("p50Ms", LatencyRecorder.ms(latency, 50));
        producer.put("p95Ms", LatencyRecorder.ms(latency, 95));
        producer.put("p99Ms", LatencyRecorder.ms(latency, 99));
        producer.put("p999Ms", LatencyRecorder.ms(latency, 99.9));
        producer.put("maxMs", LatencyRecorder.maxMs(latency));
        if (latency.getTotalCount() > 0) {
            producer.put("latencyHistogram", LatencyRecorder.encode(latency));
        }
        return producer;
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = node.get(field);
        return value == null || value.isNull() ? "" : value.asString();
    }
}
