package io.github.khopland.varde.engine;

import io.github.khopland.varde.DeadLetterAutoRevive;
import io.github.khopland.varde.Diagnostic;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicOptions;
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
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;

/** Topics and the options stored with them. */
final class TopicStore {

    private static final Sql CREATE = Sql.load("topic/create");
    private static final Sql FIND = Sql.load("topic/find", "lock", "");
    private static final Sql LOCK = Sql.load("topic/find", "lock", "FOR UPDATE OF t");
    private static final Sql UPDATE = Sql.load("topic/update");
    private static final Sql LOCK_ALL = Sql.load("topic/lock_all");
    private static final Sql NAMED = Sql.load("topic/named");
    private static final Sql RENAME = Sql.load("topic/rename");
    private static final Sql ADD_ALIASES = Sql.load("topic/add_aliases");
    private static final Sql RETIRE = Sql.load("topic/retire");
    private static final Sql REALIGN = Sql.load("topic/realign");

    private final Db db;
    private final boolean startPaused;

    TopicStore(Db db, boolean startPaused) {
        this.db = db;
        this.startPaused = startPaused;
    }

    /**
     * A stored topic; {@code version} is null until someone declared its options. {@code name} is the one it was looked up by,
     * which may be an alias of {@code storedName}.
     */
    record Stored(
        int id, String name, String storedName, String firstName, @Nullable Integer version, boolean replaceable,
        Map<String, String> settings
    ) {
        static Stored read(ResultSet rs) throws SQLException {
            Map<String, String> settings = new TreeMap<>();
            String[] pairs = (String[]) rs.getArray("settings").getArray();
            for (int i = 0; i < pairs.length; i += 2) {
                settings.put(pairs[i], pairs[i + 1]);
            }
            return new Stored(rs.getInt("id"), rs.getString("name"), rs.getString("stored_name"), rs.getString("first_name"),
                rs.getObject("settings_version", Integer.class), rs.getBoolean("replaceable"), settings);
        }
    }

    @Nullable Stored find(Connection conn, String name) throws SQLException {
        return db.sql(FIND).set("names", List.of(name)).one(conn, Stored::read);
    }

    @Nullable Stored lock(Connection conn, String name) throws SQLException {
        return db.sql(LOCK).set("names", List.of(name)).one(conn, Stored::read);
    }

    /** The id of a topic, which is created with {@code options} if it does not exist. */
    int idOf(Connection conn, String name, @Nullable TopicOptions options) throws SQLException {
        Stored topic = find(conn, name);
        while (topic == null) {
            topic = create(conn, name, options, FIND);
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
    Stored ensure(Connection conn, String name, TopicOptions options) throws SQLException {
        Stored topic = lock(conn, name);
        while (topic == null) {
            topic = create(conn, name, options, LOCK);
        }
        int version = options.settingsVersion();
        if (topic.version != null && version < topic.version) {
            return topic;
        }
        Map<String, String> wanted = settings(options);
        if (topic.version != null && topic.version == version) {
            List<Diagnostic.Comparison> comparisons = diffComparisons(wanted, topic.settings);
            if (!comparisons.isEmpty()) {
                throw new VardeSetupException(
                    EngineDiagnostics.topicSettingsDriftStartup(name, version, comparisons));
            }
            return topic;
        }
        db.sql(UPDATE).set("topic", topic.id).set("version", version).set("paused", isPaused(options))
            .set("settings", HeadersJson.encode(wanted)).update(conn);
        realign(conn);
        return topic;
    }

    /** A topic with its other names. */
    private record Named(int id, String name, Set<String> aliases) {
        static Named read(ResultSet rs) throws SQLException {
            return new Named(rs.getInt("id"), rs.getString("name"), Set.of((String[]) rs.getArray("aliases").getArray()));
        }
    }

    private List<Named> named(Connection conn, String name, List<String> aliases) throws SQLException {
        return db.sql(NAMED).set("names", Stream.concat(Stream.of(name), aliases.stream()).toList()).list(conn, Named::read);
    }

    private static @Nullable Named byName(List<Named> topics, String name) {
        return topics.stream().filter(topic -> topic.name.equals(name)).findFirst().orElse(null);
    }

    /** Whether {@link #adopt} has nothing to do. */
    boolean isAdopted(Connection conn, String name, TopicOptions options) throws SQLException {
        List<String> aliases = options.aliases();
        List<Named> found = named(conn, name, aliases);
        if (found.size() != 1) {
            return false;
        }
        Named topic = found.getFirst();
        return (topic.name.equals(name) || topic.aliases.contains(name)) && !aliases.contains(topic.name)
            && topic.aliases.containsAll(aliases);
    }

    /** Before {@link #adopt}, so that one node at a time does it. */
    void lockAll(Connection conn) throws SQLException {
        db.sql(LOCK_ALL).update(conn);
    }

    /**
     * Makes the aliases that {@code options} declares lead to the topic: renames the one that has such a name, or if there is a
     * topic with the new name already, has the old one merged into it.
     */
    void adopt(Connection conn, String name, TopicOptions options) throws SQLException {
        List<String> aliases = options.aliases();
        List<Named> found = named(conn, name, aliases);
        // A newer version of the application may have renamed it further before this one was started again
        Named renamed = found.stream().filter(other -> other.aliases.contains(name) && !aliases.contains(other.name))
            .findFirst().orElse(null);
        Named topic = renamed != null ? renamed : byName(found, name);
        for (Named other : found) {
            String taken = aliases.stream().filter(other.aliases::contains).findFirst().orElse(null);
            if (taken != null && !other.equals(topic) && !other.name.equals(name) && !aliases.contains(other.name)) {
                throw new VardeSetupException("The topic \"" + name + "\" has the alias \"" + taken + "\", but that is an old name of the "
                    + "topic \"" + other.name + "\".", "If that topic is now \"" + name + "\", add \"" + other.name + "\" to its aliases "
                    + "too. Otherwise remove the alias.");
            }
        }
        Set<String> all = new TreeSet<>(aliases);
        for (String alias : aliases) {
            Named old = byName(found, alias);
            if (old == null) {
                continue;
            }
            if (topic == null) {
                db.sql(RENAME).set("topic", old.id).set("name", name).update(conn);
                VardeEngine.log.info("Renamed the topic \"{}\" to \"{}\", with everything in it", alias, name);
                topic = old;
            } else {
                all.addAll(old.aliases);
            }
        }
        int id = topic != null ? topic.id : idOf(conn, name, options);
        db.sql(ADD_ALIASES).set("topic", id).set("aliases", List.copyOf(all)).update(conn);
        retire(conn);
    }

    /** Has topics merged whose names are aliases of others, as when a producer made one just before the alias was there. */
    void retire(Connection conn) throws SQLException {
        for (Map.Entry<String, String> merged : db.sql(RETIRE).list(conn, rs -> Map.entry(rs.getString(1), rs.getString(2)))) {
            VardeEngine.log.info("The tasks of the topic \"{}\" move to \"{}\"", merged.getKey(), merged.getValue());
        }
    }

    /** Gives queued tasks the columns that their topic's options need, where those changed lately. */
    void realign(Connection conn) throws SQLException {
        db.sql(REALIGN).update(conn);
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

    /** How the stored options differ from the ones that this node declares, by topic. */
    static Map<String, List<String>> drifts(Map<String, TopicOptions> declared, List<Stored> found) {
        Map<String, List<String>> out = new TreeMap<>();
        driftComparisons(declared, found).forEach((name, comparisons) ->
            out.put(name, comparisons.stream().map(TopicStore::formatComparison).toList()));
        return out;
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
        DeadLetterAutoRevive revive = options.deadLetterAutoRevive();
        Map<String, String> settings = new TreeMap<>();
        put(settings, "ordering", options.ordering());
        put(settings, "lane_blocking", options.laneBlocking());
        put(settings, "max_concurrency_per_key", options.maxConcurrencyPerKey());
        put(settings, "replaceable", options.replaceable());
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
        put(settings, "dead_letter_auto_revive_ms", revive != null ? revive.after().toMillis() : null);
        put(settings, "dead_letter_max_revives", revive != null ? revive.maxRevives() : null);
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
