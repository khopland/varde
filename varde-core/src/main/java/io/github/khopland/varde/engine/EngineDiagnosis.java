package io.github.khopland.varde.engine;

import io.github.khopland.varde.Diagnosis;
import io.github.khopland.varde.Diagnosis.Finding;
import io.github.khopland.varde.Diagnosis.Problem;
import io.github.khopland.varde.Diagnostic;
import io.github.khopland.varde.TaskExplanation;
import io.github.khopland.varde.TaskExplanation.Cause;
import io.github.khopland.varde.TaskExplanation.Reason;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth.IssueKind;
import io.github.khopland.varde.VardeHealth.TopicIssue;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;

/**
 * Finds out what is wrong. It is asked when something is, so it takes none of the engine's database slots, gives each of its
 * checks a chance when another one fails, and gives up on a database that doesn't answer.
 */
final class EngineDiagnosis {

    /**
     * @param time             how long all checks may take together
     * @param openLong         how long a transaction may stay open before it counts as forgotten
     * @param manyTransactions the same for one whose age Postgres doesn't tell, in transactions that have begun since
     */
    record Limits(Duration time, Duration openLong, int manyTransactions) {
        /** At some 1,000 tasks a second, about as many transactions begin in 5 minutes. */
        static final Limits DEFAULT = new Limits(Duration.ofSeconds(10), Duration.ofMinutes(5), 500_000);
    }

    private static final Duration QUERY_TIMEOUT = Duration.ofSeconds(5);
    /** So many failed tasks of a topic are more than a few bad ones. */
    static final int MANY_FAILED = 10;
    private static final int MOST_TOPICS = 50;
    private static final int MOST_BLOCKERS = 6;

    private static final Sql WAITING = Sql.load("admin/waiting");
    private static final Sql FAILING = Sql.load("admin/failing");
    private static final Sql CLEANUP_BLOCKERS = Sql.load("admin/cleanup_blockers");
    private static final Sql SESSIONS = Sql.load("admin/sessions");

    /** What {@link VardeAdmin#explain} may say about a task that waits, the most telling first. The rest is a backlog. */
    private static final List<Cause> CAUSES = List.of(Cause.TOPIC_PAUSED, Cause.NO_NODE, Cause.NO_HANDLER, Cause.KEY_DEAD_LETTER,
        Cause.KEY_SUSPENDED, Cause.KEY_RETRYING, Cause.GATE, Cause.KEY_RUNNING, Cause.KEY_LIMIT, Cause.KEY_QUEUE,
        Cause.NOT_HANDLED_HERE, Cause.NODE_BUSY);

    private final VardeEngine engine;
    private final Limits limits;
    private final EngineTx tx;
    private final VardeAdmin admin;
    /** The topics whose tasks wait, once that has been checked. */
    private final Set<String> waiting = ConcurrentHashMap.newKeySet();
    private volatile boolean answered;

    EngineDiagnosis(VardeEngine engine, Limits limits) {
        this.engine = engine;
        this.limits = limits;
        this.tx = engine.tx.aside(QUERY_TIMEOUT);
        this.admin = new EngineAdmin(engine, tx, null, false);
    }

    private record Check(String of, Supplier<List<Finding>> run) {}

    /** @param error null if there was no time for it */
    private record Failed(Check check, @Nullable RuntimeException error) {}

    Diagnosis diagnose() {
        List<Check> checks = List.of(new Check("why tasks wait", this::waiting), new Check("which topics fail", this::failing),
            new Check("what keeps Postgres from cleaning up", this::cleanup),
            new Check("whether topics keep within their limits", this::topicLimits),
            new Check("whether nodes have the same settings", this::settings));
        Collection<Finding> found = new ConcurrentLinkedQueue<>();
        List<Failed> failed = run(checks, found);
        List<Finding> findings = new ArrayList<>(found);
        List<Finding> pool = pool();
        SQLException silence = answered || pool.isEmpty() ? null : PoolInfo.silence(engine.config.dataSource());
        if (silence != null) { // calls that wait for an answer use up the pool, which is not what is wrong then
            findings.add(noDatabase(silence));
        } else if (!answered && pool.isEmpty()) {
            findings.add(noDatabase(failed.stream().map(Failed::error).filter(Objects::nonNull).findFirst().orElse(null)));
        } else {
            findings.addAll(pool);
            findings.addAll(node());
            findings.addAll(notifications());
            if (!failed.isEmpty()) {
                findings.add(notChecked(failed));
            }
        }
        findings.sort(Comparator.comparing(Finding::problem));
        return new Diagnosis(engine.now(), engine.config.nodeName(), findings);
    }

    /** Runs the checks in a thread that can be left behind, and returns those that failed or took too long. */
    private List<Failed> run(List<Check> checks, Collection<Finding> found) {
        Collection<Check> done = new ConcurrentLinkedQueue<>();
        Collection<Failed> failed = new ConcurrentLinkedQueue<>();
        Thread thread = Thread.ofVirtual().name("varde-diagnose").start(() -> {
            for (Check check : checks) {
                try {
                    found.addAll(check.run.get());
                } catch (RuntimeException e) {
                    VardeEngine.log.debug("Could not check {}: {}", check.of, e.toString());
                    failed.add(new Failed(check, e));
                }
                done.add(check);
                if (Thread.currentThread().isInterrupted()) {
                    return;
                }
            }
        });
        try {
            thread.join(limits.time);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        List<Check> unfinished = new ArrayList<>(checks);
        unfinished.removeAll(List.copyOf(done));
        List<Failed> all = new ArrayList<>(failed);
        unfinished.forEach(check -> all.add(new Failed(check, null)));
        thread.interrupt(); // gives its connection back to the pool, as a broken one if it is in the middle of a query
        return all;
    }

    private <R> List<R> list(Db.Call call, Db.Row<R> row) {
        List<R> rows = tx.auto(conn -> call.list(conn, row));
        answered = true;
        return rows;
    }

    // ---- this node ----

    private Finding noDatabase(@Nullable Exception error) {
        return new Finding(Problem.DATABASE, noAnswer(error, limits.time),
            "Check that Postgres is running, has room for more connections, and can be reached from here. This node goes on by itself "
            + "once it gets an answer, so there is no need to restart it.", null, null, null);
    }

    /** @param error of the first check that failed, or null if none was done within {@code time} */
    static String noAnswer(@Nullable Exception error, Duration time) {
        SQLException unreachable = TransientSql.unreachable(error);
        return "This node gets no answer from the database"
            + (unreachable != null ? ": " + unreachable.getMessage() : error != null ? ": " + error.getMessage() : " within " + time(time));
    }

    private List<Finding> node() {
        if (engine.isHealthy()) {
            return List.of();
        }
        String message = engine.isLifecycleActive() && !engine.isStopping()
            ? engine.lease.isFenced()
                ? "This node has lost its lease, because its heartbeats didn't reach the database. It runs nothing until one does, and "
                    + "other nodes take over its tasks"
                : "This node's last heartbeat failed. It stops running tasks if none succeeds for " + time(engine.config.nodeLease())
            : "This node " + (engine.lifecycle.started ? "has stopped" : "has not been started") + ", so it runs no tasks";
        return List.of(new Finding(Problem.NODE_DOWN, message, "Look for warnings and errors from Varde in this node's log. A node that "
            + "lost its lease goes on by itself, so there is no need to restart it.", null, null, engine.lease.lastHeartbeatAt));
    }

    private List<Finding> pool() {
        return engine.tx.waits.recent().map(waits -> {
            String message = waits.calls() + (waits.calls() == 1 ? " database call" : " database calls")
                + " of this node had to wait for a connection in the last "
                + time(ConnectionWaits.MEMORY) + ", for up to " + time(waits.longest())
                + PoolInfo.usage(engine.config.dataSource()).map(usage -> ". " + usage).orElse("");
            String advice = "Find out what keeps connections for long, such as a handler that calls something slow inside a transaction. "
                + "Otherwise make the pool larger (maximumPoolSize, or spring.datasource.hikari.maximum-pool-size), or give Varde a data "
                + "source of its own.";
            int maxPool = PoolInfo.maximumSize(engine.config.dataSource()).orElse(0);
            Diagnostic diag = EngineDiagnostics.poolWaiting(message, waits.calls(), maxPool, null);
            return new Finding(Problem.POOL_TOO_SMALL, message, advice, null, null, null, diag);
        }).stream().toList();
    }

    private List<Finding> notifications() {
        WakeUpBus bus = engine.lifecycle.bus;
        WakeUpBus.Deaf deaf = bus != null ? bus.deaf() : null;
        if (deaf == null) {
            return List.of();
        }
        String message = "This node doesn't hear when other nodes push tasks, so it finds those only when it polls. " + deaf.why();
        Diagnostic diag = EngineDiagnostics.listenDeaf(message, null);
        return List.of(new Finding(Problem.NO_NOTIFICATIONS, message, deaf.advice() + ".", null, null, null, diag));
    }

    private static Finding notChecked(List<Failed> failed) {
        String why = failed.stream().map(Failed::error).filter(Objects::nonNull).map(RuntimeException::getMessage).findFirst()
            .map(error -> ": " + error).orElse(", as it got no answer in time");
        return new Finding(Problem.NOT_CHECKED, "Varde could not check " + failed.stream().map(f -> f.check.of).collect(Collectors.joining(", "))
            + why, "Try again. If it keeps happening, look at what else is listed here, and at what the database is busy with.", null, null, null);
    }

    // ---- topics ----

    private record Waiting(String topic, int tasks, int running, long taskId, Instant since) {
        static Waiting read(ResultSet rs) throws SQLException {
            return new Waiting(rs.getString("name"), rs.getInt("tasks"), rs.getInt("running"), rs.getLong("task_id"),
                Db.time(rs, "waiting_since"));
        }

        /** {@code 3 tasks wait on "mail", the longest for 5 min (task 17)}. */
        String describe(Instant now) {
            return UnhandledTopics.count(tasks) + (tasks == 1 ? " task waits" : " tasks wait") + " on \"" + topic + "\", "
                + (tasks == 1 ? "" : "the longest ") + "for " + time(Duration.between(since, now)) + " (task " + taskId + ")";
        }
    }

    private List<Finding> waiting() {
        List<Waiting> topics = list(engine.db.sql(WAITING).set("most", UnhandledTopics.MOST).set("topics", MOST_TOPICS)
            .set("patience_ms", UnhandledTopics.PATIENCE.toMillis()), Waiting::read);
        List<Finding> findings = new ArrayList<>();
        List<Waiting> withoutNode = new ArrayList<>();
        for (Waiting topic : topics) {
            waiting.add(topic.topic);
            // One that has just been claimed has waited all the same, so the topic has a backlog
            List<Reason> reasons = admin.explain(topic.taskId).map(TaskExplanation::reasons).orElse(List.of());
            Reason reason = reasons.stream().filter(r -> CAUSES.contains(r.cause()))
                .min(Comparator.comparingInt(r -> CAUSES.indexOf(r.cause()))).orElse(null);
            if (reason != null && reason.cause() == Cause.NO_NODE) {
                withoutNode.add(topic);
            } else {
                findings.add(finding(topic, reason));
            }
        }
        if (!withoutNode.isEmpty()) {
            Waiting first = withoutNode.getFirst();
            findings.add(new Finding(Problem.NO_NODE, "No node that runs tasks is running"
                + (engine.config.processingEnabled() ? "" : ", and this one is producer-only") + ". " + first.describe(engine.now())
                + (withoutNode.size() == 1 ? "" : withoutNode.size() == 2 ? ". So do those of 1 other topic"
                    : ". So do those of " + (withoutNode.size() - 1) + " other topics"),
                "Start the application that runs the tasks. If it is running, look in its log for why Varde did not start, and check that "
                + "it uses this database and is not producer-only (varde.mode, or Varde.Builder.producerOnly()).", null, null, first.since));
        }
        return findings;
    }

    private Finding finding(Waiting topic, @Nullable Reason reason) {
        String waits = topic.describe(engine.now());
        String name = "\"" + topic.topic + "\"";
        Cause cause = reason != null ? reason.cause() : Cause.NOTHING;
        String because = reason != null ? reason.message() : "";
        Long other = reason != null ? reason.taskId() : null;
        return switch (cause) {
            case TOPIC_PAUSED -> new Finding(Problem.TOPIC_PAUSED, waits + ". " + because,
                "Resume the topic when what it was paused for is over.", topic.topic, null, reason != null ? reason.at() : null);
            case NO_HANDLER -> {
                String msg = waits + ". Nodes are running, but none of them runs it";
                String advice = "If the handler was renamed, give it the old name with options.aliases(\"" + topic.topic
                    + "\"). If the nodes that have the handler are told which topics to run (varde.worker.include-topics and "
                    + "exclude-topics), let one of them run it. Otherwise start a node that has the handler, or delete the topic "
                    + "if nobody needs it any more. ClusterAdmin.nodes() lists which topics each node runs.";
                Diagnostic diag = EngineDiagnostics.noHandler(topic.topic, msg, engine.lifecycle.workerTopics.keySet(), topic.since);
                yield new Finding(Problem.NO_HANDLER, msg, advice, topic.topic, null, topic.since, diag);
            }
            case KEY_DEAD_LETTER -> new Finding(Problem.KEY_BLOCKED, waits + ". " + because,
                "Look at why task " + other + " failed. Revive it once that is fixed, or discard it to let the others go on without it.",
                topic.topic, other, topic.since);
            case KEY_SUSPENDED -> new Finding(Problem.KEY_BLOCKED, waits + ". " + because,
                "Resume task " + other + " when what it was suspended for is over, or cancel it.", topic.topic, other, topic.since);
            case KEY_RETRYING -> new Finding(Problem.KEY_BLOCKED, waits + ". " + because,
                "Look at why task " + other + " fails. The others of its key go on once it succeeds or is out of attempts. Run it now "
                + "if the cause is gone, or cancel it.", topic.topic, other, topic.since);
            case GATE -> new Finding(Problem.GATE, waits + ". " + because,
                "If the topic has a rate limit, it may be too low for what comes in. If its handler has a circuit breaker, that is open "
                + "because what it calls fails, so look at the errors of the topic's latest tasks.", topic.topic, topic.taskId, topic.since);
            case KEY_RUNNING, KEY_LIMIT, KEY_QUEUE -> backlog(topic, waits + ". " + because,
                "Few tasks of the same key run at a time, whatever the number of nodes. If most tasks have that key, spread them over "
                + "more keys, raise maxConcurrencyPerKey if the topic is FAIR, or make the handler faster.");
            case NOT_HANDLED_HERE -> backlog(topic, waits + ", while " + running(topic) + ". " + because,
                "Open the dashboard of a node that handles " + name + ", or call diagnose() there.");
            case NODE_BUSY -> backlog(topic, waits + ", while " + running(topic) + ". " + because, MORE_ROOM);
            default -> backlog(topic, waits + ", while " + running(topic) + ". More come in than are handled", MORE_ROOM);
        };
    }

    private static final String MORE_ROOM = "See how long its tasks take, and what the handler spends that time on. If the database and "
        + "what the handler calls can take more, raise the topic's concurrency or start another node.";

    private static Finding backlog(Waiting topic, String message, String advice) {
        return new Finding(Problem.BACKLOG, message, advice, topic.topic, topic.taskId, topic.since);
    }

    private static String running(Waiting topic) {
        return topic.running == 0 ? "none of its tasks runs" : topic.running == 1 ? "1 runs" : topic.running + " run";
    }

    private List<Finding> failing() {
        return list(engine.db.sql(FAILING).set("most", UnhandledTopics.MOST).set("least", MANY_FAILED).set("topics", MOST_TOPICS), rs -> {
            String topic = rs.getString("name");
            Instant since = Db.instant(rs, "failing_since");
            return new Finding(Problem.FAILING, UnhandledTopics.count(rs.getInt("tasks")) + " tasks of \"" + topic
                + "\" have failed and wait for another attempt"
                + (since != null ? ". The first of them failed " + time(Duration.between(since, engine.now())) + " ago" : ""),
                "Look at the errors of one of them. If something that the handler calls is down, they succeed by themselves once it is up "
                + "again. Pause the topic if that takes long, so that they don't run out of attempts.", topic, rs.getLong("task_id"), since);
        });
    }

    private List<Finding> topicLimits() {
        List<TopicIssue> issues = new ArrayList<>();
        new EngineHealth(engine).addPolicyIssues(admin, issues);
        // Why the tasks of a topic wait has been said before
        return issues.stream().filter(issue -> issue.kind() != IssueKind.IDLE_TIME || !waiting.contains(issue.topic())).map(issue -> {
            boolean all = issue.topic().equals(TopicIssue.ALL_TOPICS);
            return new Finding(Problem.HEALTH_LIMIT, (all ? "All topics together" : "\"" + issue.topic() + "\"") + ": " + issue.detail(),
                (issue.kind() == IssueKind.FAILURE_RATE ? "Look at the errors of the topic's latest tasks."
                    : "See whether tasks come in faster than they are handled, or many of them wait for a later time.")
                + " The limit itself is the application's own: " + (all ? "maxTotalQueueSize." : "the topic's healthPolicy."),
                all ? null : issue.topic(), null, null);
        }).toList();
    }

    private List<Finding> settings() {
        var declared = new EngineHealth(engine).declared();
        Map<String, List<Diagnostic.Comparison>> drifts =
            TopicStore.driftComparisons(declared, list(engine.topicStore.find(declared.keySet()), TopicStore.Stored::read));
        return drifts.entrySet().stream().map(topic -> {
            String summary = topic.getValue().stream().map(TopicStore::formatComparison).collect(Collectors.joining(", "));
            Diagnostic diag = EngineDiagnostics.topicSettingsDriftRuntime(topic.getKey(), topic.getValue());
            return new Finding(Problem.SETTINGS_DIFFER, "This node's options of \"" + topic.getKey()
                + "\" are not the ones that are stored, which other nodes may use: " + summary,
                "This is normal while a new version is rolled out. If it lasts, run the same version of the application on every node. A "
                + "topic whose options change needs a higher settingsVersion.", topic.getKey(), null, null, diag);
        }).toList();
    }

    // ---- Postgres ----

    private record Blocker(
        String kind, @Nullable Integer pid, @Nullable String user, @Nullable String name, @Nullable String state,
        @Nullable String database, @Nullable Instant since, Duration open, int transactions, boolean hidden
    ) {
        static Blocker read(ResultSet rs) throws SQLException {
            return new Blocker(rs.getString("kind"), rs.getObject("pid", Integer.class), rs.getString("username"), rs.getString("name"),
                rs.getString("state"), rs.getString("database"), Db.instant(rs, "since"), Duration.ofMillis(rs.getLong("open_ms")),
                rs.getInt("transactions"), rs.getBoolean("hidden"));
        }

        /** {@code session 4711 (user kari, psql)}. */
        String session() {
            String who = (user != null ? "user " + user : "") + (user != null && name != null ? ", " : "") + (name != null ? name : "");
            return "session " + pid + (who.isEmpty() ? "" : " (" + who + ")");
        }
    }

    private record Sessions(String user, int hidden, long deadRows) {}

    private List<Finding> cleanup() {
        Sessions sessions = list(engine.db.sql(SESSIONS),
            rs -> new Sessions(rs.getString("username"), rs.getInt("hidden"), rs.getLong("dead_rows"))).getFirst();
        List<Blocker> blockers = list(engine.db.sql(CLEANUP_BLOCKERS).set("open_ms", limits.openLong.toMillis())
            .set("transactions", limits.manyTransactions).set("most", MOST_BLOCKERS), Blocker::read);
        List<Finding> findings = new ArrayList<>();
        Blocker unclear = null;
        for (Blocker blocker : blockers) {
            if (blocker.hidden && blocker.transactions < limits.manyTransactions) {
                unclear = unclear == null ? blocker : unclear;
            } else {
                findings.add(finding(blocker, sessions.deadRows));
            }
        }
        if (sessions.hidden > 0) {
            String hiddenMsg = "The database user " + sessions.user + " may not see what "
                + (sessions.hidden == 1 ? "1 session" : sessions.hidden + " sessions") + " of other users do, so Varde can't tell how long "
                + "their transactions have been open. One that stays open keeps Postgres from cleaning up"
                + (unclear == null ? "" : ". The oldest is that of " + unclear.session() + ", since which " + count(unclear.transactions)
                    + (unclear.transactions == 1 ? " transaction has begun" : " transactions have begun"));
            String hiddenAdvice = "Run GRANT pg_read_all_stats TO " + sessions.user + " as an administrator of the database. Until then, a transaction "
                + "is listed here only once " + count(limits.manyTransactions) + " others have begun after it.";
            Diagnostic diag = EngineDiagnostics.cleanupBlocked(hiddenMsg, hiddenAdvice, null, true, null);
            findings.add(new Finding(Problem.NOT_CHECKED, hiddenMsg, hiddenAdvice, null, null, null, diag));
        }
        return findings;
    }

    private Finding finding(Blocker blocker, long deadRows) {
        String age = blocker.since != null ? "for " + time(blocker.open) : "while " + count(blocker.transactions) + " transactions began";
        String elsewhere = blocker.database != null ? " in the database " + blocker.database : "";
        String message = switch (blocker.kind) {
            case "PREPARED" -> "The prepared transaction '" + blocker.name + "' of user " + blocker.user + elsewhere + " has been open " + age;
            case "SLOT" -> "A standby that uses the replication slot " + blocker.name + " has kept an old snapshot " + age;
            case "STANDBY" -> "The standby " + blocker.name + " has kept an old snapshot " + age;
            default -> capitalized(blocker.session()) + " has had a transaction open " + age + elsewhere
                + (blocker.state != null ? ", and is " + (blocker.state.equals("active") ? "running a query" : blocker.state) + " now" : "");
        };
        String advice = switch (blocker.kind) {
            case "PREPARED" -> "Run ROLLBACK PREPARED " + literal(blocker.name) + " or COMMIT PREPARED " + literal(blocker.name) + elsewhere
                + ", and find out why the transaction manager that prepared it did not.";
            case "SLOT" -> "If the standby is gone, run SELECT pg_drop_replication_slot(" + literal(blocker.name) + "). Otherwise end the long query "
                + "or transaction on it.";
            case "STANDBY" -> "End the long query or transaction on the standby, or turn off its hot_standby_feedback.";
            default -> "See what it does with SELECT query FROM pg_stat_activity WHERE pid = " + blocker.pid + ", and end it with SELECT "
                + "pg_terminate_backend(" + blocker.pid + ") if it can be ended. " + ("active".equals(blocker.state)
                    ? "Run long reports on a replica without hot_standby_feedback, or set transaction_timeout (from Postgres 17 on)."
                    : "Set idle_in_transaction_session_timeout for that user to keep it from happening again.");
        };
        String fullMsg = message + ". Until it ends, Postgres can't remove the rows of tasks that finish, and "
            + "tasks start later the longer it lasts. The queue has " + count(deadRows) + " such rows now";
        Diagnostic diag = EngineDiagnostics.cleanupBlocked(fullMsg, advice,
            "SESSION".equals(blocker.kind) && blocker.pid != null ? blocker.pid.longValue() : null, false, blocker.since);
        return new Finding(Problem.CLEANUP_BLOCKED, fullMsg, advice, null, null, blocker.since, diag);
    }

    private static String literal(@Nullable String text) {
        return "'" + String.valueOf(text).replace("'", "''") + "'";
    }

    private static String capitalized(String text) {
        return Character.toUpperCase(text.charAt(0)) + text.substring(1);
    }

    private static String count(long number) {
        return String.format(Locale.ROOT, "%,d", number);
    }

    private static String time(Duration duration) {
        return FailureLog.format(duration.isNegative() ? Duration.ZERO : duration);
    }
}
