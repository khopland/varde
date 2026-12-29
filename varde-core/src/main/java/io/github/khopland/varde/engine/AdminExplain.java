package io.github.khopland.varde.engine;

import io.github.khopland.varde.TaskExplanation;
import io.github.khopland.varde.TaskExplanation.Cause;
import io.github.khopland.varde.TaskExplanation.Reason;
import io.github.khopland.varde.VardeAdmin.TaskSummary;
import io.github.khopland.varde.extension.InternalTopic;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;

/** Builds {@link TaskExplanation} for a task from database state and this node's local worker state. */
final class AdminExplain {

    private static final Sql EXPLAIN = Sql.load("admin/explain");
    /** So many of the tasks ahead of one are counted. */
    private static final int MOST_AHEAD = 10_000;

    private final EngineAdmin admin;

    AdminExplain(EngineAdmin admin) {
        this.admin = admin;
    }

    Optional<TaskExplanation> explain(long taskId) {
        @SuppressWarnings("ArrayRecordComponent")
        record Row(String topic, boolean ready, Reason reason) {}
        List<Row> rows = admin.list(admin.db.sql(EXPLAIN).set("task", taskId).set("most", MOST_AHEAD), rs ->
            new Row(rs.getString("topic"), rs.getBoolean("ready"), reason(rs))); // NOTHING is always there, as the last cause
        if (rows.isEmpty()) {
            return admin.find(taskId).map(task -> new TaskExplanation(taskId, task.topic(), List.of(finished(task))));
        }
        String topic = rows.getFirst().topic;
        List<Reason> reasons = new ArrayList<>(rows.stream().map(Row::reason).sorted(Comparator.comparing(Reason::cause)).toList());
        Reason nothing = reasons.removeLast();
        if (rows.getFirst().ready) {
            addReasonsOnThisNode(topic, reasons);
        }
        return Optional.of(new TaskExplanation(taskId, topic, reasons.isEmpty() ? List.of(nothing) : reasons));
    }

    private void addReasonsOnThisNode(String topic, List<Reason> reasons) {
        TopicWorker<?> worker = admin.engine.workers.values().stream().filter(w -> w.topic.equals(topic)).findFirst().orElse(null);
        if (worker == null) {
            if (reasons.stream().noneMatch(r -> r.cause() == Cause.NO_NODE || r.cause() == Cause.NO_HANDLER)) {
                InternalTopic<?> registered = admin.engine.topics.get(topic);
                String here = !admin.engine.config.processingEnabled() ? "This node is producer-only"
                    : registered != null && registered.hasWorker() ? "This node's includeTopics and excludeTopics leave the topic out"
                    : "This node has no handler for the topic";
                reasons.add(new Reason(Cause.NOT_HANDLED_HERE, here + ", and other nodes run its tasks. Ask one of them whether a rate "
                    + "limit or its concurrency holds it back", null, null));
            }
            return;
        }
        worker.gatedUntil().ifPresent(until -> reasons.add(new Reason(Cause.GATE,
            "A claim gate, such as a rate limit, holds back the topic on this node, which looks again at " + until, null, until)));
        if (worker.isFull()) {
            reasons.add(new Reason(Cause.NODE_BUSY,
                "This node runs as many tasks of the topic as its concurrency allows: " + worker.inFlight.get(), null, null));
        }
    }

    private static Reason reason(ResultSet rs) throws SQLException {
        Cause cause = Cause.valueOf(rs.getString("cause"));
        Long task = Db.id(rs, "task");
        Instant at = Db.instant(rs, "at");
        long number = rs.getLong("number");
        String node = rs.getString("node");
        String detail = rs.getString("detail");
        String because = detail != null ? ": " + detail : "";
        String other = "Task " + task + " of the same key ";
        String message = switch (cause) {
            case RUNNING -> "Node " + node + " runs it, attempt " + number;
            case NODE_LOST -> "Node " + (node != null ? node : "that is gone") + " had it and stopped, so another node takes it over";
            case SUSPENDED -> "It is suspended" + because;
            case TOPIC_PAUSED -> "The topic is paused" + (node != null ? " by " + node : "") + because;
            case NO_NODE -> "No node that runs tasks is running";
            case NO_HANDLER -> "No running node handles the topic. If its handler was renamed, keep the old topic name in its TopicRef. If "
                + "the nodes that have it are told which topics to run, with includeTopics or excludeTopics, none of them runs this one";
            case SCHEDULED -> detail != null ? "It waits for the signal '" + detail + "', until " + at : number > 0 ? "It has failed " + number + (number == 1 ? " time" : " times") + ", and is tried again at " + at
                : "It is due at " + at;
            case KEY_RUNNING -> other + "runs on node " + node;
            case KEY_RETRYING -> other + "comes first, and "
                + (detail != null ? "waits for the signal '" + detail + "', until " : "is tried again at ") + at;
            case KEY_SUSPENDED -> other + "is suspended, which blocks the key" + because;
            case KEY_DEAD_LETTER -> other + "is a dead letter, which blocks the key until it is revived or discarded";
            case KEY_LIMIT -> "As many tasks of the same key run as maxConcurrencyPerKey allows: " + number;
            case KEY_QUEUE -> ahead(number) + " of the same key ahead of it, from task " + task + " on";
            case QUEUE -> ahead(number) + " of the topic ahead of it";
            case NOTHING -> "Nothing holds it back, so a node is about to take it";
            case FINISHED, NOT_HANDLED_HERE, GATE, NODE_BUSY -> throw new IllegalStateException(cause + " is not from the database");
        };
        return new Reason(cause, message, task, cause == Cause.RUNNING || cause == Cause.KEY_RUNNING ? null : at);
    }

    private static String ahead(long tasks) {
        return tasks >= MOST_AHEAD ? "There are " + MOST_AHEAD + " tasks or more" : tasks == 1 ? "There is 1 task" : "There are " + tasks + " tasks";
    }

    private static Reason finished(TaskSummary task) {
        String error = task.lastError() != null ? ": " + task.lastError() : "";
        return new Reason(Cause.FINISHED, task.state().equals("dead_letter")
            ? "It failed for good at " + task.completedAt() + " and is a dead letter" + error
            : "It finished at " + task.completedAt() + " with the outcome " + task.state() + error, null, task.completedAt());
    }
}
