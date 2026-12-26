package io.github.khopland.varde.engine;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/** Finds tasks that wait for a handler which no running node has, as after a handler was renamed or left out of a deploy. */
final class UnhandledTopics {

    /** How long such a task may wait before it is a problem: the node that handles it may just be on its way up. */
    static final Duration PATIENCE = Duration.ofMinutes(1);
    static final int MOST = 1_000;

    private static final Sql FIND = Sql.load("topic/unhandled");

    private final VardeEngine engine;
    private final Set<String> known = new HashSet<>();

    UnhandledTopics(VardeEngine engine) {
        this.engine = engine;
    }

    /** A topic, how many of its tasks are ready, and how long the first has waited. */
    record Unhandled(String topic, int tasks, Duration waited) {
        static Unhandled read(ResultSet rs) throws SQLException {
            return new Unhandled(rs.getString("name"), rs.getInt("tasks"), Duration.ofMillis(rs.getLong("waited_ms")));
        }

        boolean isProblem() {
            return waited.compareTo(PATIENCE) >= 0;
        }

        String describe() {
            return (tasks == 1 ? "1 task waits" : count(tasks) + " tasks wait") + ", but no running node handles this topic";
        }
    }

    static String count(int upToMost) {
        return upToMost < MOST ? Integer.toString(upToMost) : MOST + " or more";
    }

    /** Reads the topics as {@link Unhandled}. */
    Db.Call find() {
        return engine.db.sql(FIND).set("most", MOST);
    }

    /** Warns about each topic once, until it is handled or empty again. A node that starts isn't patient. */
    synchronized void warn(boolean patiently) {
        if (!patiently) {
            known.clear();
        }
        List<Unhandled> found = engine.tx.auto(conn -> find().list(conn, Unhandled::read));
        known.retainAll(found.stream().map(Unhandled::topic).toList());
        String topics = found.stream().filter(t -> (!patiently || t.isProblem()) && known.add(t.topic))
            .map(t -> "\"" + t.topic + "\" (" + count(t.tasks) + ")").collect(Collectors.joining(", "));
        if (!topics.isEmpty()) {
            VardeEngine.log.warn("Tasks wait on topics that no running node handles: {}. If you renamed a handler, give it the old "
                + "name as an alias, with options.aliases(...). If nodes are told which topics to run, with includeTopics or "
                + "excludeTopics, let one of them run "
                + "these. Otherwise start a node that has the handler, or delete the topic", topics);
        }
    }
}
