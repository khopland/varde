package io.github.khopland.varde.junit;

import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import io.github.khopland.varde.AttemptError;
import io.github.khopland.varde.CompletedTask;
import io.github.khopland.varde.DeadLetterTask;
import io.github.khopland.varde.QueuedTask;
import io.github.khopland.varde.TaskExplanation;
import io.github.khopland.varde.TaskSummary;
import io.github.khopland.varde.TopicInfo;
import io.github.khopland.varde.TopicQueueSnapshot;
import io.github.khopland.varde.VardeAdmin;

import org.jspecify.annotations.Nullable;

/**
 * Lazily formats a concise snapshot of Varde database state and captured pushes for assertion failures.
 */
final class VardeDiagnostics {

    private static final int MAX_QUEUED = 10;
    private static final int MAX_DEAD_LETTERS = 5;
    private static final int MAX_OUTCOMES = 10;
    private static final int MAX_ATTEMPT_ERRORS = 5;
    private static final int MAX_LINEAGE = 20;
    private static final int MAX_CAPTURED = 15;
    private static final int MAX_ERROR_CHARS = 240;

    private VardeDiagnostics() {}

    static String format(
        VardeAdmin admin,
        @Nullable VardeTester tester,
        @Nullable String focusTopic,
        @Nullable TaskSummary focusTask
    ) {
        StringBuilder sb = new StringBuilder(512);
        sb.append("\n--- Varde State Snapshot ---");
        try {
            appendQueueOverview(sb, admin, focusTopic);
            if (focusTask != null) {
                appendTaskDetails(sb, admin, focusTask);
            }
            if (focusTopic != null && focusTask == null) {
                appendTopicTasks(sb, admin, focusTopic);
            }
            if (tester != null) {
                appendCapturedPushes(sb, tester);
            }
        } catch (RuntimeException e) {
            sb.append("\n(could not collect full Varde diagnostics: ")
                .append(e.getClass().getSimpleName()).append(": ").append(e.getMessage()).append(')');
        }
        sb.append("\n----------------------------");
        return sb.toString();
    }

    private static void appendQueueOverview(StringBuilder sb, VardeAdmin admin, @Nullable String focusTopic) {
        List<TopicQueueSnapshot> snapshots = admin.cluster().queueSnapshots();
        Map<String, TopicInfo> infoByName = new HashMap<>();
        for (TopicInfo info : admin.cluster().topics()) {
            infoByName.put(info.name(), info);
        }
        sb.append("\nQueue overview:");
        boolean anyPrinted = false;
        for (TopicQueueSnapshot snap : snapshots) {
            boolean isFocus = snap.topic().equals(focusTopic);
            boolean nonEmpty = snap.ready() > 0 || snap.active() > 0 || snap.scheduled() > 0
                || snap.suspended() > 0 || snap.deadLetter() > 0;
            TopicInfo info = infoByName.get(snap.topic());
            boolean paused = info != null && info.paused();
            if (!isFocus && !nonEmpty && !paused) {
                continue;
            }
            anyPrinted = true;
            sb.append("\n  ").append(snap.topic())
                .append(": ready=").append(snap.ready())
                .append(", active=").append(snap.active())
                .append(", scheduled=").append(snap.scheduled())
                .append(", suspended=").append(snap.suspended())
                .append(", dead_letter=").append(snap.deadLetter());
            if (info != null && info.paused()) {
                sb.append(" [PAUSED");
                if (info.pausedReason() != null) {
                    sb.append(": ").append(truncate(info.pausedReason()));
                }
                sb.append(']');
            }
        }
        if (!anyPrinted) {
            sb.append("\n  (all queues empty)");
        }
    }

    private static void appendTaskDetails(StringBuilder sb, VardeAdmin admin, TaskSummary task) {
        if ("ready".equals(task.state()) || "active".equals(task.state())
            || "scheduled".equals(task.state()) || "suspended".equals(task.state())) {
            admin.explain(task.taskId()).ifPresent(explanation -> {
                sb.append("\nExplanation for ").append(task.topic()).append('/').append(task.identifier())
                    .append(" (taskId=").append(task.taskId()).append("):");
                for (TaskExplanation.Reason reason : explanation.reasons()) {
                    sb.append("\n  - [").append(reason.cause()).append("] ").append(reason.message());
                }
            });
        }

        List<AttemptError> errors = admin.attemptErrors(task.taskId());
        if (!errors.isEmpty()) {
            int shown = Math.min(errors.size(), MAX_ATTEMPT_ERRORS);
            sb.append("\nAttempt errors for ").append(task.topic()).append('/').append(task.identifier())
                .append(" (taskId=").append(task.taskId()).append(", showing ").append(shown)
                .append('/').append(errors.size()).append(", newest first):");
            for (int i = 0; i < shown; i++) {
                AttemptError err = errors.get(i);
                sb.append("\n  #").append(err.attempt()).append(" [").append(err.kind()).append("] ")
                    .append(truncate(err.error()));
            }
        }

        List<TaskSummary> lineage = admin.lineage(task.taskId(), MAX_LINEAGE);
        if (!lineage.isEmpty()) {
            long rootId = task.rootId() != null ? task.rootId() : task.taskId();
            sb.append("\nLineage (rootId=").append(rootId).append(", ").append(lineage.size()).append(" task(s)):");
            for (TaskSummary node : lineage) {
                sb.append("\n  #").append(node.taskId()).append(' ').append(node.topic()).append('/')
                    .append(node.identifier()).append(" [").append(node.state()).append(']');
                if (node.parentId() != null) {
                    sb.append(" (parent=#").append(node.parentId()).append(')');
                }
                if (node.lastError() != null) {
                    sb.append(" error=").append(truncate(node.lastError()));
                }
            }
        }
    }

    private static void appendTopicTasks(StringBuilder sb, VardeAdmin admin, String topic) {
        var topicAdmin = admin.topic(topic);
        List<QueuedTask> queued = topicAdmin.queuedTasks(null, 0, MAX_QUEUED);
        if (!queued.isEmpty()) {
            sb.append("\nQueued on '").append(topic).append("' (showing ").append(queued.size()).append("):");
            for (QueuedTask q : queued) {
                sb.append("\n  #").append(q.taskId()).append(' ').append(q.identifier())
                    .append(" [").append(q.state().name().toLowerCase(Locale.ROOT)).append(']')
                    .append(" (claims=").append(q.claims()).append(", failures=").append(q.failures()).append(')');
            }
        }
        List<DeadLetterTask> dead = topicAdmin.deadLetters(MAX_DEAD_LETTERS);
        if (!dead.isEmpty()) {
            sb.append("\nDead letters on '").append(topic).append("' (showing ").append(dead.size()).append("):");
            for (DeadLetterTask d : dead) {
                sb.append("\n  #").append(d.taskId()).append(' ').append(d.identifier())
                    .append(" (claims=").append(d.claims()).append(", failures=").append(d.failures()).append(')');
                if (d.lastError() != null) {
                    sb.append(" error=").append(truncate(d.lastError()));
                }
            }
        }
        List<CompletedTask> outcomes = topicAdmin.recentOutcomes(MAX_OUTCOMES);
        if (!outcomes.isEmpty()) {
            sb.append("\nRecent outcomes on '").append(topic).append("' (showing ").append(outcomes.size()).append("):");
            for (CompletedTask c : outcomes) {
                sb.append("\n  #").append(c.taskId()).append(' ').append(c.identifier())
                    .append(" [").append(c.outcome().name().toLowerCase(Locale.ROOT)).append(']')
                    .append(" (claims=").append(c.claims()).append(", failures=").append(c.failures()).append(')');
                if (c.lastError() != null) {
                    sb.append(" detail=").append(truncate(c.lastError()));
                }
            }
        }
    }

    private static void appendCapturedPushes(StringBuilder sb, VardeTester tester) {
        List<VardeTester.CapturedPush<?>> captured = tester.captured();
        if (captured.isEmpty()) {
            sb.append("\nCaptured pushes: (none)");
            return;
        }
        int total = captured.size();
        int start = Math.max(0, total - MAX_CAPTURED);
        sb.append("\nCaptured pushes (").append(total);
        if (start > 0) {
            sb.append(", showing last ").append(total - start);
        }
        sb.append("):");
        for (int i = start; i < total; i++) {
            VardeTester.CapturedPush<?> push = captured.get(i);
            sb.append("\n  ").append(push.topicName()).append('/').append(push.draft().identifier())
                .append(" (").append(push.result().status()).append(')');
        }
    }

    static String truncate(@Nullable String text) {
        if (text == null) {
            return "<null>";
        }
        String oneLine = text.replace('\n', ' ').replace('\r', ' ');
        if (oneLine.length() <= MAX_ERROR_CHARS) {
            return oneLine;
        }
        return oneLine.substring(0, MAX_ERROR_CHARS) + "...";
    }
}
