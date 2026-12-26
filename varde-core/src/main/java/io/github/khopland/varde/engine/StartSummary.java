package io.github.khopland.varde.engine;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicOptions;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;

/** Says what a node runs, once it does: a topic that is missing here, or set up another way, is easy to see. */
final class StartSummary {

    private static final Sql AT_START = Sql.load("topic/at_start");

    private final VardeEngine engine;

    StartSummary(VardeEngine engine) {
        this.engine = engine;
    }

    private record Stored(int id, boolean paused, int deadLetters) {}

    String text() {
        Map<String, TopicOptions> worked = new TreeMap<>(engine.lifecycle.workerTopics);
        String version = VardeEngine.class.getPackage().getImplementationVersion();
        StringBuilder out = new StringBuilder("Varde ").append(version != null ? version + " " : "").append("is running");
        if (engine.lease.id > 0) {
            out.append(" as node ").append(engine.lease.id).append(" (").append(engine.config.nodeName()).append(')');
        }
        out.append(" in schema \"").append(engine.schema()).append('"');
        if (!engine.config.processingEnabled()) {
            out.append(". It is producer-only: it pushes tasks, and leaves them to nodes that run them");
        } else if (worked.isEmpty()) {
            out.append(". It has no handlers, so it runs no tasks");
        }
        List<List<String>> rows = new ArrayList<>();
        Map<Integer, Stored> stored = stored(worked.keySet().stream().map(engine.topicIds::get).toList());
        worked.forEach((topic, options) -> rows.add(row(topic, options, stored.get(engine.topicIds.get(topic)))));
        append(out, rows);
        TreeSet<String> others = new TreeSet<>(engine.topics.keySet());
        others.removeAll(worked.keySet());
        if (!others.isEmpty() && engine.config.processingEnabled()) {
            TreeSet<String> leftOut = new TreeSet<>(others);
            leftOut.removeIf(topic -> !Objects.requireNonNull(engine.topics.get(topic)).hasWorker());
            others.removeAll(leftOut);
            if (!leftOut.isEmpty()) {
                out.append("\n  Left to other nodes by includeTopics and excludeTopics: ").append(String.join(", ", leftOut));
            }
            if (!others.isEmpty()) {
                out.append("\n  Not handled here: ").append(String.join(", ", others));
            }
        }
        return out.toString();
    }

    private Map<Integer, Stored> stored(List<Integer> topics) {
        if (topics.isEmpty()) {
            return Map.of();
        }
        return engine.tx.auto(conn -> engine.db.sql(AT_START).set("topics", topics).set("most", UnhandledTopics.MOST)
            .list(conn, rs -> new Stored(rs.getInt("id"), rs.getBoolean("paused"), rs.getInt("dead_letters"))))
            .stream().collect(Collectors.toMap(Stored::id, s -> s));
    }

    private List<String> row(String topic, TopicOptions options, @Nullable Stored stored) {
        TopicWorker<?> worker = engine.workers.get(engine.topicIds.get(topic));
        int concurrency = worker != null ? worker.concurrency() : options.concurrency();
        RetryPolicy retry = options.retryPolicy();
        List<String> notes = new ArrayList<>();
        if (stored != null && stored.paused) {
            notes.add("paused");
        }
        if (stored != null && stored.deadLetters > 0) {
            notes.add(UnhandledTopics.count(stored.deadLetters) + (stored.deadLetters == 1 ? " dead letter" : " dead letters"));
        }
        return List.of(topic, options.ordering().name(),
            worker != null && worker.takesBatches() ? concurrency + " batches of " + options.batchSize() : concurrency + " at once",
            retry.budget() != null ? "retries for " + FailureLog.format(retry.budget())
                : retry.maxAttempts() == RetryPolicy.FOREVER ? "retries for ever"
                : retry.maxAttempts() == 1 ? "1 attempt" : retry.maxAttempts() + " attempts",
            String.join(", ", notes));
    }

    /** Appends the rows as a table without lines. */
    private static void append(StringBuilder out, List<List<String>> rows) {
        for (List<String> row : rows) {
            StringBuilder line = new StringBuilder();
            for (int i = 0; i < row.size(); i++) {
                int column = i;
                int width = rows.stream().mapToInt(r -> r.get(column).length()).max().orElse(0);
                line.append("  ").append(row.get(i)).repeat(' ', width - row.get(i).length());
            }
            out.append('\n').append(line.toString().stripTrailing());
        }
    }
}
