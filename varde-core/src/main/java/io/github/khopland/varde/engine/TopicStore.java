package io.github.khopland.varde.engine;

import io.github.khopland.varde.Diagnostic;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeSetupException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.TreeSet;
import org.jspecify.annotations.Nullable;

/** Topics and the options stored with them. */
final class TopicStore {

    static final int REALIGN_BATCH_SIZE = 5_000;

    private static final Sql CREATE = Sql.load("topic/create");
    private static final Sql FIND = Sql.load("topic/find", "lock", "");
    /** Keeps others from changing or deleting it, but not from {@link #referTo referring to} it. */
    private static final Sql LOCK = Sql.load("topic/find", "lock", "FOR NO KEY UPDATE");
    private static final Sql LOCK_TO_DELETE = Sql.load("topic/find", "lock", "FOR UPDATE");
    private static final Sql REFER = Sql.load("topic/find", "lock", "FOR KEY SHARE");
    private static final Sql UPDATE = Sql.load("topic/update");
    private static final Sql REALIGN = Sql.load("topic/realign", "wait", "");
    private static final Sql REALIGN_BATCH = Sql.load("topic/realign", "wait", "SKIP LOCKED");

    private final Db db;
    private final boolean startPaused;

    TopicStore(Db db, boolean startPaused) {
        this.db = db;
        this.startPaused = startPaused;
    }

    /** A stored topic; {@code version} is null until someone declared its options. */
    record Stored(int id, String name, @Nullable Integer version, boolean replaceable, Map<String, String> settings) {
        static Stored read(ResultSet rs) throws SQLException {
            Map<String, String> settings = new TreeMap<>();
            String[] pairs = (String[]) rs.getArray("settings").getArray();
            for (int i = 0; i < pairs.length; i += 2) {
                settings.put(pairs[i], pairs[i + 1]);
            }
            return new Stored(rs.getInt("id"), rs.getString("name"), rs.getObject("settings_version", Integer.class),
                rs.getBoolean("replaceable"), settings);
        }
    }

    @Nullable Stored find(Connection conn, String name) throws SQLException {
        return db.sql(FIND).set("names", List.of(name)).one(conn, Stored::read);
    }

    /** Waits for the transactions that {@link #referTo refer to} it. */
    @Nullable Stored lockToDelete(Connection conn, String name) throws SQLException {
        return read(conn, name, LOCK_TO_DELETE);
    }

    private @Nullable Stored read(Connection conn, String name, Sql sql) throws SQLException {
        return db.sql(sql).set("names", List.of(name)).one(conn, Stored::read);
    }

    /** The id of a topic, which is created with {@code options} if it does not exist. */
    int idOf(Connection conn, String name, @Nullable TopicOptions options) throws SQLException {
        Stored topic = find(conn, name);
        while (topic == null) {
            topic = create(conn, name, options, FIND);
        }
        return topic.id;
    }

    /**
     * The id of a topic that something else than a task will name, and which is created if it does not exist. It can't be
     * deleted before this transaction ends, since whoever deletes it can't see yet that it is in use. A push only asks for
     * {@link #idOf}, as it must not make others wait.
     */
    int referTo(Connection conn, String name) throws SQLException {
        Stored topic = read(conn, name, REFER);
        while (topic == null) {
            topic = create(conn, name, null, REFER);
        }
        return topic.id;
    }

    /** Creates the topic unless another node just did, and reads it. */
    private @Nullable Stored create(Connection conn, String name, @Nullable TopicOptions options, Sql read) throws SQLException {
        try (Db.Results results = db.run(conn, List.of(
                db.sql(CREATE).set("name", name).set("version", options != null ? options.settingsVersion() : null)
                    .set("paused", isPaused(options))
                    .set("settings", HeadersJson.encode(options != null ? settings(options) : Map.of())),
                db.sql(read).set("names", List.of(name))))) {
            results.skip();
            return results.list(Stored::read).stream().findFirst().orElse(null);
        }
    }

    private boolean isPaused(@Nullable TopicOptions options) {
        Boolean own = options != null ? options.startPaused() : null;
        return own != null ? own : startPaused;
    }

    /**
     * Declares a topic. Its options replace the stored ones when their version is higher, and must equal them at the
     * same version.
     */
    int ensure(Connection conn, String name, TopicOptions options) throws SQLException {
        return ensure(conn, name, options, true);
    }

    /** With {@code realign} false, the sweep gives the queued tasks the columns that they need. */
    int ensure(Connection conn, String name, TopicOptions options, boolean realign) throws SQLException {
        Stored topic = read(conn, name, LOCK);
        while (topic == null) {
            topic = create(conn, name, options, LOCK);
        }
        int version = options.settingsVersion();
        if (topic.version != null && version < topic.version) {
            return topic.id;
        }
        TopicRef<?> onDeadLetter = options.onDeadLetter();
        if (onDeadLetter != null) {
            referTo(conn, onDeadLetter.name()); // settle.sql pushes only to a topic that exists
        }
        Map<String, String> wanted = settings(options);
        if (topic.version != null && topic.version == version) {
            List<Diagnostic.Comparison> comparisons = diffComparisons(wanted, topic.settings);
            if (!comparisons.isEmpty()) {
                throw new VardeSetupException(
                    EngineDiagnostics.topicSettingsDriftStartup(name, version, comparisons));
            }
            return topic.id;
        }
        db.sql(UPDATE).set("topic", topic.id).set("version", version).set("paused", isPaused(options))
            .set("settings", HeadersJson.encode(wanted)).update(conn);
        if (realign) {
            realign(conn);
        }
        return topic.id;
    }

    /** How many rows a bounded realign batch updated, and the highest task id it reached. */
    record RealignBatch(int updated, long lastId) {}

    /** Gives all queued tasks the columns that their topic's options need, waiting for locked rows. */
    void realign(Connection conn) throws SQLException {
        db.sql(REALIGN).set("after", 0L).set("limit", null).list(conn, rs -> rs.getInt("updated"));
    }

    /** Realigns up to {@code limit} unlocked tasks after {@code after} in one bounded statement. */
    RealignBatch realignBatch(Connection conn, long after, int limit) throws SQLException {
        return db.sql(REALIGN_BATCH).set("after", after).set("limit", limit)
            .list(conn, rs -> new RealignBatch(rs.getInt("updated"), rs.getLong("last_id"))).getFirst();
    }

    /** Reads topics, as {@link Stored}. */
    Db.Call find(Collection<String> names) {
        return db.sql(FIND).set("names", List.copyOf(names));
    }

    /** How the stored options differ from the ones that this node declares, by topic, as structured comparisons. */
    static Map<String, List<Diagnostic.Comparison>> driftComparisons(Map<String, TopicOptions> declared, List<Stored> found) {
        Map<String, Stored> stored = new TreeMap<>();
        found.forEach(topic -> stored.put(topic.name, topic));
        Map<String, List<Diagnostic.Comparison>> drifts = new TreeMap<>();
        declared.forEach((name, options) -> {
            List<Diagnostic.Comparison> differences = new ArrayList<>();
            Stored topic = stored.get(name);
            if (topic == null) {
                differences.add(new Diagnostic.Comparison("topic row", "Code (this node)", "declared", "Database (stored)", "missing"));
            } else {
                if (topic.version != null && topic.version != options.settingsVersion()) {
                    differences.add(new Diagnostic.Comparison("settings_version", "Code (this node)",
                        Integer.toString(options.settingsVersion()), "Database (stored)", Integer.toString(topic.version)));
                }
                differences.addAll(diffComparisons(settings(options), topic.settings));
            }
            if (!differences.isEmpty()) {
                drifts.put(name, List.copyOf(differences));
            }
        });
        return drifts;
    }

    static String formatComparison(Diagnostic.Comparison c) {
        if ("topic row".equals(c.field())) {
            return "topic row missing in DB";
        }
        if ("settings_version".equals(c.field())) {
            return "settings_version differs (local=" + c.left() + ", db=" + c.right() + ")";
        }
        return c.field() + " (local=" + c.left() + ", db=" + c.right() + ")";
    }

    private static List<Diagnostic.Comparison> diffComparisons(Map<String, String> local, Map<String, String> stored) {
        TreeSet<String> keys = new TreeSet<>(local.keySet());
        keys.addAll(stored.keySet());
        return keys.stream().filter(k -> !Objects.equals(local.get(k), stored.get(k)))
            .map(k -> new Diagnostic.Comparison(k, "Code (this node)", local.get(k), "Database (stored)", stored.get(k)))
            .toList();
    }

    /** The options that the database needs, as they are stored. */
    static Map<String, String> settings(TopicOptions options) {
        RetryPolicy retry = options.retryPolicy();
        Retention keep = options.retention();
        Map<String, String> settings = new TreeMap<>();
        put(settings, "ordering", options.ordering());
        put(settings, "lane_blocking", options.laneBlocking());
        put(settings, "max_concurrency_per_key", options.maxConcurrencyPerKey());
        put(settings, "replaceable", options.replaceable());
        put(settings, "on_dead_letter", options.onDeadLetter() != null ? options.onDeadLetter().name() : null);
        put(settings, "retry_initial_ms", retry.initialDelay().toMillis());
        put(settings, "retry_multiplier", retry.multiplier());
        put(settings, "retry_max_ms", retry.maxDelay().toMillis());
        put(settings, "retry_jitter", retry.jitter());
        put(settings, "retry_max_attempts", retry.maxAttempts());
        put(settings, "retry_budget_ms", retry.budget() != null ? retry.budget().toMillis() : null);
        put(settings, "succeeded_retention_days", days(keep.succeeded()));
        put(settings, "cancelled_retention_days", days(keep.cancelled()));
        put(settings, "expired_retention_days", days(keep.expired()));
        put(settings, "discarded_retention_days", days(keep.discarded()));
        put(settings, "filtered_retention_days", days(keep.filtered()));
        put(settings, "dead_letter_retention_days", days(keep.deadLetters()));
        return settings;
    }

    private static @Nullable Long days(@Nullable Duration retention) {
        return retention != null ? retention.toDays() : null;
    }

    private static void put(Map<String, String> settings, String key, @Nullable Object value) {
        if (value != null) {
            settings.put(key, value.toString());
        }
    }
}
