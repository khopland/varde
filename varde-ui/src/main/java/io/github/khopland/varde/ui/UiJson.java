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
            appendTaskSummary(sb, list.get(i));
        }
        return sb.append(']').toString();
    }

    static String taskDetail(VardeAdmin.TaskSummary summary, UiQueries.@Nullable TaskPayload payload) {
        StringBuilder sb = new StringBuilder("{\"summary\":");
        appendTaskSummary(sb, summary);
        sb.append(",\"payload\":");
        if (payload == null) {
            sb.append("null");
        } else {
            sb.append("{\"contentType\":").append(quote(payload.contentType()))
                .append(",\"payloadText\":").append(optQuote(payload.payloadText()))
                .append(",\"payloadBytes\":").append(payload.payloadBytes())
                .append(",\"payloadTruncated\":").append(payload.payloadTruncated())
                .append(",\"headers\":").append(payload.headersJson())
                .append(",\"batchId\":").append(payload.batchId() != null ? payload.batchId() : "null")
                .append(",\"checkpoints\":[");
            for (int i = 0; i < payload.checkpoints().size(); i++) {
                if (i > 0) sb.append(',');
                UiQueries.CheckpointRow c = payload.checkpoints().get(i);
                sb.append("{\"seq\":").append(c.seq())
                    .append(",\"name\":").append(quote(c.name()))
                    .append(",\"valueType\":").append(optQuote(c.valueType()))
                    .append(",\"contentType\":").append(quote(c.contentType()))
                    .append(",\"createdAt\":").append(quote(c.createdAt().toString()))
                    .append('}');
            }
            sb.append("]}");
        }
        return sb.append('}').toString();
    }

    static String capabilities(UiQueries.Capabilities c) {
        return "{\"flow\":" + c.flow()
            + ",\"feed\":" + c.feed()
            + ",\"recurring\":" + c.recurring()
            + ",\"writable\":" + c.writable()
            + "}";
    }

    static String snapshots(List<VardeAdmin.TopicQueueSnapshot> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) sb.append(',');
            VardeAdmin.TopicQueueSnapshot s = list.get(i);
            sb.append("{\"topic\":").append(quote(s.topic()))
                .append(",\"ready\":").append(s.ready())
                .append(",\"active\":").append(s.active())
                .append(",\"scheduled\":").append(s.scheduled())
                .append(",\"deadLetter\":").append(s.deadLetter())
                .append(",\"failing\":").append(s.failing())
                .append(",\"oldestReadyAt\":").append(optInstant(s.oldestReadyAt()))
                .append(",\"oldestFailingAt\":").append(optInstant(s.oldestFailingAt()))
                .append(",\"takenAt\":").append(quote(s.takenAt().toString()))
                .append('}');
        }
        return sb.append(']').toString();
    }

    static String indexStats(List<VardeAdmin.IndexStats> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) sb.append(',');
            VardeAdmin.IndexStats s = list.get(i);
            sb.append("{\"name\":").append(quote(s.name()))
                .append(",\"sizeBytes\":").append(s.sizeBytes())
                .append(",\"estimatedBloat\":").append(s.estimatedBloat())
                .append(",\"valid\":").append(s.valid())
                .append('}');
        }
        return sb.append(']').toString();
    }

    static String rateLimits(List<VardeAdmin.RateLimitOverride> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) sb.append(',');
            appendRateLimit(sb, list.get(i));
        }
        return sb.append(']').toString();
    }

    static String rateLimit(VardeAdmin.RateLimitOverride r) {
        StringBuilder sb = new StringBuilder();
        appendRateLimit(sb, r);
        return sb.toString();
    }

    static String preview(long count, List<VardeAdmin.TaskSummary> samples) {
        return "{\"count\":" + count + ",\"samples\":" + taskSummaries(samples) + "}";
    }

    static String batches(List<UiQueries.BatchSummaryRow> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) sb.append(',');
            appendBatch(sb, list.get(i));
        }
        return sb.append(']').toString();
    }

    static String batchDetail(UiQueries.BatchSummaryRow batch, List<UiQueries.BatchChildRow> children) {
        StringBuilder sb = new StringBuilder("{\"batch\":");
        appendBatch(sb, batch);
        sb.append(",\"children\":[");
        for (int i = 0; i < children.size(); i++) {
            if (i > 0) sb.append(',');
            UiQueries.BatchChildRow c = children.get(i);
            sb.append("{\"taskId\":").append(c.taskId())
                .append(",\"topic\":").append(quote(c.topic()))
                .append(",\"identifier\":").append(quote(c.identifier()))
                .append(",\"state\":").append(quote(c.state()))
                .append(",\"failures\":").append(c.failures())
                .append(",\"createdAt\":").append(quote(c.createdAt().toString()))
                .append(",\"completedAt\":").append(optInstant(c.completedAt()))
                .append(",\"lastError\":").append(optQuote(c.lastError()))
                .append('}');
        }
        return sb.append("]}").toString();
    }

    static String flowRuns(List<UiQueries.FlowRunRow> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) sb.append(',');
            appendFlowRun(sb, list.get(i));
        }
        return sb.append(']').toString();
    }

    static String flowRunDetail(UiQueries.FlowRunDetail d) {
        StringBuilder sb = new StringBuilder("{\"run\":");
        appendFlowRun(sb, d.run());
        sb.append(",\"inputText\":").append(optQuote(d.inputText()))
            .append(",\"outputText\":").append(optQuote(d.outputText()))
            .append(",\"events\":[");
        for (int i = 0; i < d.events().size(); i++) {
            if (i > 0) sb.append(',');
            UiQueries.FlowEventRow e = d.events().get(i);
            sb.append("{\"generation\":").append(e.generation())
                .append(",\"branchPath\":").append(quote(e.branchPath()))
                .append(",\"seq\":").append(e.seq())
                .append(",\"kind\":").append(quote(e.kind()))
                .append(",\"name\":").append(quote(e.name()))
                .append(",\"status\":").append(quote(e.status()))
                .append(",\"attempt\":").append(e.attempt())
                .append(",\"valueType\":").append(optQuote(e.valueType()))
                .append(",\"payloadText\":").append(optQuote(e.payloadText()))
                .append(",\"errorJson\":").append(e.errorJson() != null ? e.errorJson() : "null")
                .append(",\"durationMs\":").append(e.durationMs() != null ? e.durationMs() : "null")
                .append(",\"createdAt\":").append(quote(e.createdAt().toString()))
                .append('}');
        }
        sb.append("],\"state\":[");
        for (int i = 0; i < d.state().size(); i++) {
            if (i > 0) sb.append(',');
            UiQueries.FlowStateRow s = d.state().get(i);
            sb.append("{\"stateKey\":").append(quote(s.stateKey()))
                .append(",\"contentType\":").append(quote(s.contentType()))
                .append(",\"payloadText\":").append(optQuote(s.payloadText()))
                .append(",\"updatedAt\":").append(quote(s.updatedAt().toString()))
                .append('}');
        }
        sb.append("],\"signals\":[");
        for (int i = 0; i < d.signals().size(); i++) {
            if (i > 0) sb.append(',');
            UiQueries.FlowSignalRow s = d.signals().get(i);
            sb.append("{\"id\":").append(s.id())
                .append(",\"signalName\":").append(quote(s.signalName()))
                .append(",\"dedupKey\":").append(optQuote(s.dedupKey()))
                .append(",\"contentType\":").append(quote(s.contentType()))
                .append(",\"payloadText\":").append(optQuote(s.payloadText()))
                .append(",\"receivedAt\":").append(quote(s.receivedAt().toString()))
                .append(",\"consumedAt\":").append(optInstant(s.consumedAt()))
                .append(",\"consumedSeq\":").append(s.consumedSeq() != null ? s.consumedSeq() : "null")
                .append('}');
        }
        sb.append("],\"children\":");
        sb.append(flowRuns(d.children()));
        return sb.append('}').toString();
    }

    static String feeds(List<UiQueries.FeedSummaryRow> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) sb.append(',');
            appendFeedSummary(sb, list.get(i));
        }
        return sb.append(']').toString();
    }

    static String feedDetail(UiQueries.FeedDetail d) {
        StringBuilder sb = new StringBuilder("{\"summary\":");
        appendFeedSummary(sb, d.summary());
        sb.append(",\"partitions\":[");
        for (int i = 0; i < d.partitions().size(); i++) {
            if (i > 0) sb.append(',');
            UiQueries.FeedPartitionRow p = d.partitions().get(i);
            sb.append("{\"partitionName\":").append(quote(p.partitionName()))
                .append(",\"cursorValue\":").append(optQuote(p.cursorValue()))
                .append(",\"version\":").append(p.version())
                .append(",\"paused\":").append(p.paused())
                .append(",\"itemsIngested\":").append(p.itemsIngested())
                .append(",\"itemsRejected\":").append(p.itemsRejected())
                .append(",\"failures\":").append(p.failures())
                .append(",\"failingSince\":").append(optInstant(p.failingSince()))
                .append(",\"lastError\":").append(optQuote(p.lastError()))
                .append(",\"lastPolledAt\":").append(optInstant(p.lastPolledAt()))
                .append(",\"lastMovedAt\":").append(optInstant(p.lastMovedAt()))
                .append('}');
        }
        sb.append("],\"replays\":[");
        for (int i = 0; i < d.replays().size(); i++) {
            if (i > 0) sb.append(',');
            UiQueries.FeedReplayRow r = d.replays().get(i);
            sb.append("{\"id\":").append(quote(r.id()))
                .append(",\"partitionName\":").append(quote(r.partitionName()))
                .append(",\"fromCursor\":").append(quote(r.fromCursor()))
                .append(",\"toCursor\":").append(quote(r.toCursor()))
                .append(",\"currentCursor\":").append(quote(r.currentCursor()))
                .append(",\"status\":").append(quote(r.status()))
                .append(",\"itemsReplayed\":").append(r.itemsReplayed())
                .append(",\"createdAt\":").append(quote(r.createdAt().toString()))
                .append(",\"finishedAt\":").append(optInstant(r.finishedAt()))
                .append('}');
        }
        sb.append("],\"history\":[");
        for (int i = 0; i < d.history().size(); i++) {
            if (i > 0) sb.append(',');
            UiQueries.FeedHistoryRow h = d.history().get(i);
            sb.append("{\"id\":").append(h.id())
                .append(",\"partitionName\":").append(optQuote(h.partitionName()))
                .append(",\"action\":").append(quote(h.action()))
                .append(",\"detail\":").append(optQuote(h.detail()))
                .append(",\"occurredAt\":").append(quote(h.occurredAt().toString()))
                .append('}');
        }
        return sb.append("]}").toString();
    }

    static String schedules(List<UiQueries.ScheduleRow> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) sb.append(',');
            UiQueries.ScheduleRow s = list.get(i);
            sb.append("{\"name\":").append(quote(s.name()))
                .append(",\"topicName\":").append(quote(s.topicName()))
                .append(",\"identifier\":").append(quote(s.identifier()))
                .append(",\"cronExpr\":").append(optQuote(s.cronExpr()))
                .append(",\"intervalMs\":").append(s.intervalMs() != null ? s.intervalMs() : "null")
                .append(",\"zoneId\":").append(quote(s.zoneId()))
                .append(",\"paused\":").append(s.paused())
                .append(",\"nextFireAt\":").append(quote(s.nextFireAt().toString()))
                .append(",\"lastFiredAt\":").append(optInstant(s.lastFiredAt()))
                .append(",\"updatedAt\":").append(quote(s.updatedAt().toString()))
                .append('}');
        }
        return sb.append(']').toString();
    }

    private static void appendTaskSummary(StringBuilder sb, VardeAdmin.TaskSummary t) {
        sb.append("{\"taskId\":").append(t.taskId())
            .append(",\"topic\":").append(quote(t.topic()))
            .append(",\"identifier\":").append(quote(t.identifier()))
            .append(",\"state\":").append(quote(t.state()))
            .append(",\"claims\":").append(t.claims())
            .append(",\"failures\":").append(t.failures())
            .append(",\"parentId\":").append(t.parentId() != null ? t.parentId() : "null")
            .append(",\"rootId\":").append(t.rootId() != null ? t.rootId() : "null")
            .append(",\"createdAt\":").append(quote(t.createdAt().toString()))
            .append(",\"completedAt\":").append(optInstant(t.completedAt()))
            .append(",\"lastError\":").append(optQuote(t.lastError()))
            .append(",\"progress\":").append(t.progress() != null ? t.progress() : "null")
            .append(",\"progressMessage\":").append(optQuote(t.progressMessage()))
            .append('}');
    }

    private static void appendRateLimit(StringBuilder sb, VardeAdmin.RateLimitOverride r) {
        sb.append("{\"topic\":").append(quote(r.topic()))
            .append(",\"permits\":").append(r.permits())
            .append(",\"perMs\":").append(r.per().toMillis())
            .append(",\"burst\":").append(r.burst())
            .append(",\"updatedAt\":").append(quote(r.updatedAt().toString()))
            .append('}');
    }

    private static void appendBatch(StringBuilder sb, UiQueries.BatchSummaryRow b) {
        sb.append("{\"batchId\":").append(b.batchId())
            .append(",\"createdAt\":").append(quote(b.createdAt().toString()))
            .append(",\"finishedAt\":").append(optInstant(b.finishedAt()))
            .append(",\"result\":").append(optQuote(b.result()))
            .append(",\"total\":").append(b.total())
            .append(",\"pending\":").append(b.pending())
            .append(",\"succeeded\":").append(b.succeeded())
            .append(",\"filtered\":").append(b.filtered())
            .append(",\"cancelled\":").append(b.cancelled())
            .append(",\"expired\":").append(b.expired())
            .append(",\"discarded\":").append(b.discarded())
            .append(",\"deadLettered\":").append(b.deadLettered())
            .append(",\"onCompleted\":").append(b.onCompleted() != null ? b.onCompleted() : "null")
            .append(",\"onExhausted\":").append(b.onExhausted() != null ? b.onExhausted() : "null")
            .append(",\"onDiscarded\":").append(b.onDiscarded() != null ? b.onDiscarded() : "null")
            .append(",\"onCancelled\":").append(b.onCancelled() != null ? b.onCancelled() : "null")
            .append('}');
    }

    private static void appendFlowRun(StringBuilder sb, UiQueries.FlowRunRow r) {
        sb.append("{\"id\":").append(quote(r.id()))
            .append(",\"workflowName\":").append(quote(r.workflowName()))
            .append(",\"businessKey\":").append(quote(r.businessKey()))
            .append(",\"status\":").append(quote(r.status()))
            .append(",\"workflowVersion\":").append(r.workflowVersion())
            .append(",\"generation\":").append(r.generation())
            .append(",\"failedActivations\":").append(r.failedActivations())
            .append(",\"parentRunId\":").append(optQuote(r.parentRunId()))
            .append(",\"cancelRequested\":").append(r.cancelRequested())
            .append(",\"errorJson\":").append(r.errorJson() != null ? r.errorJson() : "null")
            .append(",\"createdAt\":").append(quote(r.createdAt().toString()))
            .append(",\"updatedAt\":").append(quote(r.updatedAt().toString()))
            .append(",\"finishedAt\":").append(optInstant(r.finishedAt()))
            .append('}');
    }

    private static void appendFeedSummary(StringBuilder sb, UiQueries.FeedSummaryRow f) {
        sb.append("{\"feedName\":").append(quote(f.feedName()))
            .append(",\"paused\":").append(f.paused())
            .append(",\"skipFailing\":").append(f.skipFailing())
            .append(",\"partitionCount\":").append(f.partitionCount())
            .append(",\"pausedPartitions\":").append(f.pausedPartitions())
            .append(",\"failingPartitions\":").append(f.failingPartitions())
            .append(",\"itemsIngested\":").append(f.itemsIngested())
            .append(",\"itemsRejected\":").append(f.itemsRejected())
            .append(",\"lastPolledAt\":").append(optInstant(f.lastPolledAt()))
            .append(",\"lastMovedAt\":").append(optInstant(f.lastMovedAt()))
            .append(",\"updatedAt\":").append(quote(f.updatedAt().toString()))
            .append('}');
    }

    private static String optQuote(@Nullable String s) {
        return s != null ? quote(s) : "null";
    }

    private static String optInstant(java.time.@Nullable Instant i) {
        return i != null ? quote(i.toString()) : "null";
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
