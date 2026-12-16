package io.github.khopland.varde.ui;

import java.util.List;

import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;
import org.jspecify.annotations.Nullable;

/** Zero-dependency JSON encoders for {@link VardeUiServer} API responses. */
final class UiJson {

    private UiJson() {}

    record TopicRow(
        String name,
        String ordering,
        long ready,
        long active,
        long scheduled,
        long deadLetter,
        boolean paused
    ) {}

    record FamilyKeyRow(String key, boolean active, java.time.Instant updatedAt) {}

    record FamilyRow(String name, List<FamilyKeyRow> keys) {}

    static String families(List<FamilyRow> rows) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < rows.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            FamilyRow f = rows.get(i);
            List<String> activeKeys = f.keys().stream()
                .filter(FamilyKeyRow::active)
                .map(FamilyKeyRow::key)
                .toList();
            sb.append("{\"name\":").append(quote(f.name()))
                .append(",\"activeKeys\":").append(stringList(activeKeys))
                .append(",\"keys\":[");
            for (int j = 0; j < f.keys().size(); j++) {
                if (j > 0) {
                    sb.append(',');
                }
                FamilyKeyRow k = f.keys().get(j);
                sb.append("{\"key\":").append(quote(k.key()))
                    .append(",\"active\":").append(k.active())
                    .append(",\"updatedAt\":").append(quote(k.updatedAt().toString()))
                    .append('}');
            }
            sb.append("]}");
        }
        return sb.append(']').toString();
    }

    static String health(VardeHealth h) {
        return "{\"status\":" + quote(h.status().name())
            + ",\"nodeId\":" + h.nodeId()
            + ",\"running\":" + h.running()
            + ",\"fenced\":" + h.fenced()
            + ",\"lastHeartbeatOk\":" + h.lastHeartbeatOk()
            + ",\"missingPartitions\":" + stringList(h.missingPartitions())
            + ",\"topicConfigDrifts\":" + stringList(h.topicConfigDrifts())
            + "}";
    }

    static String topics(List<TopicRow> rows) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < rows.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            TopicRow r = rows.get(i);
            sb.append("{\"name\":").append(quote(r.name()))
                .append(",\"ordering\":").append(quote(r.ordering()))
                .append(",\"ready\":").append(r.ready())
                .append(",\"active\":").append(r.active())
                .append(",\"scheduled\":").append(r.scheduled())
                .append(",\"deadLetter\":").append(r.deadLetter())
                .append(",\"paused\":").append(r.paused())
                .append('}');
        }
        return sb.append(']').toString();
    }

    static String attempts(List<VardeAdmin.AttemptError> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            VardeAdmin.AttemptError a = list.get(i);
            sb.append("{\"attempt\":").append(a.attempt())
                .append(",\"failedAt\":").append(quote(a.failedAt().toString()))
                .append(",\"node\":").append(a.node() != null ? quote(a.node()) : "null")
                .append(",\"kind\":").append(quote(a.kind().name()))
                .append(",\"error\":").append(a.error() != null ? quote(a.error()) : "null")
                .append('}');
        }
        return sb.append(']').toString();
    }

    record DeadLetterRow(long taskId, String identifier, int failures, java.time.Instant deadAt, @Nullable String lastError) {}

    static String deadLetterRows(List<DeadLetterRow> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            DeadLetterRow d = list.get(i);
            sb.append("{\"taskId\":").append(d.taskId())
                .append(",\"identifier\":").append(quote(d.identifier()))
                .append(",\"failures\":").append(d.failures())
                .append(",\"deadAt\":").append(quote(d.deadAt().toString()))
                .append(",\"lastError\":").append(d.lastError() != null ? quote(d.lastError()) : "null")
                .append('}');
        }
        return sb.append(']').toString();
    }

    static String outcomes(List<VardeAdmin.CompletedTask> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            VardeAdmin.CompletedTask o = list.get(i);
            sb.append("{\"taskId\":").append(o.taskId())
                .append(",\"identifier\":").append(quote(o.identifier()))
                .append(",\"outcome\":").append(quote(o.outcome().name()))
                .append(",\"failures\":").append(o.failures())
                .append(",\"completedAt\":").append(quote(o.completedAt().toString()))
                .append(",\"lastError\":").append(o.lastError() != null ? quote(o.lastError()) : "null")
                .append('}');
        }
        return sb.append(']').toString();
    }

    static String outcomeCounts(VardeAdmin.OutcomeCounts counts) {
        StringBuilder sb = new StringBuilder("{\"total\":").append(counts.total());
        counts.counts().forEach((outcome, n) -> sb.append(',').append(quote(outcome.name())).append(':').append(n));
        return sb.append('}').toString();
    }

    static String nodes(List<VardeAdmin.NodeInfo> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            VardeAdmin.NodeInfo n = list.get(i);
            sb.append("{\"id\":").append(n.id())
                .append(",\"name\":").append(quote(n.name()))
                .append(",\"alive\":").append(n.alive())
                .append(",\"startedAt\":").append(quote(n.startedAt().toString()))
                .append(",\"heartbeatAt\":").append(quote(n.heartbeatAt().toString()))
                .append(",\"expiresAt\":").append(quote(n.expiresAt().toString()))
                .append(",\"stoppedAt\":").append(n.stoppedAt() != null ? quote(n.stoppedAt().toString()) : "null")
                .append('}');
        }
        return sb.append(']').toString();
    }

    static String queuedTasks(List<VardeAdmin.QueuedTask> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            VardeAdmin.QueuedTask t = list.get(i);
            sb.append("{\"taskId\":").append(t.taskId())
                .append(",\"identifier\":").append(quote(t.identifier()))
                .append(",\"state\":").append(quote(t.state().name()))
                .append(",\"priority\":").append(t.priority())
                .append(",\"claims\":").append(t.claims())
                .append(",\"failures\":").append(t.failures())
                .append(",\"runAt\":").append(quote(t.runAt().toString()))
                .append(",\"node\":").append(t.nodeName() != null ? quote(t.nodeName()) : "null")
                .append(",\"progress\":").append(t.progress() != null ? t.progress().toString() : "null")
                .append(",\"cancelRequested\":").append(t.cancelRequestedAt() != null)
                .append('}');
        }
        return sb.append(']').toString();
    }

    static String taskSummaries(List<VardeAdmin.TaskSummary> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            VardeAdmin.TaskSummary t = list.get(i);
            sb.append("{\"taskId\":").append(t.taskId())
                .append(",\"topic\":").append(quote(t.topic()))
                .append(",\"identifier\":").append(quote(t.identifier()))
                .append(",\"state\":").append(quote(t.state()))
                .append(",\"claims\":").append(t.claims())
                .append(",\"failures\":").append(t.failures())
                .append(",\"createdAt\":").append(quote(t.createdAt().toString()))
                .append(",\"completedAt\":").append(t.completedAt() != null ? quote(t.completedAt().toString()) : "null")
                .append('}');
        }
        return sb.append(']').toString();
    }

    static String quote(String s) {
        StringBuilder sb = new StringBuilder(s.length() + 4);
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        return sb.append('"').toString();
    }

    private static String stringList(List<String> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(quote(list.get(i)));
        }
        return sb.append(']').toString();
    }
}
