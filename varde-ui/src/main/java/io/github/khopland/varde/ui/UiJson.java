package io.github.khopland.varde.ui;

import java.time.Instant;
import java.util.List;

import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;
import org.jspecify.annotations.Nullable;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/** Jackson-backed JSON encoders for {@link VardeUiServer} API responses. */
final class UiJson {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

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

    record FamilyKeyRow(String key, boolean active, Instant updatedAt) {}

    record FamilyRow(String name, List<FamilyKeyRow> keys) {}

    record DeadLetterRow(long taskId, String identifier, int failures, Instant deadAt, @Nullable String lastError) {}

    static String families(List<FamilyRow> rows) {
        ArrayNode arr = MAPPER.createArrayNode();
        for (FamilyRow f : rows) {
            ObjectNode obj = arr.addObject();
            obj.put("name", f.name());
            ArrayNode activeKeys = obj.putArray("activeKeys");
            ArrayNode keys = obj.putArray("keys");
            for (FamilyKeyRow k : f.keys()) {
                if (k.active()) {
                    activeKeys.add(k.key());
                }
                keys.addObject()
                    .put("key", k.key())
                    .put("active", k.active())
                    .put("updatedAt", k.updatedAt().toString());
            }
        }
        return write(arr);
    }

    static String health(VardeHealth h) {
        ObjectNode obj = MAPPER.createObjectNode();
        obj.put("status", h.status().name());
        obj.put("nodeId", h.nodeId());
        obj.put("running", h.running());
        obj.put("fenced", h.fenced());
        obj.put("lastHeartbeatOk", h.lastHeartbeatOk());
        ArrayNode missing = obj.putArray("missingPartitions");
        for (String p : h.missingPartitions()) missing.add(p);
        ArrayNode drifts = obj.putArray("topicConfigDrifts");
        for (String d : h.topicConfigDrifts()) drifts.add(d);
        return write(obj);
    }

    static String topics(List<TopicRow> rows) {
        ArrayNode arr = MAPPER.createArrayNode();
        for (TopicRow r : rows) {
            arr.addObject()
                .put("name", r.name())
                .put("ordering", r.ordering())
                .put("ready", r.ready())
                .put("active", r.active())
                .put("scheduled", r.scheduled())
                .put("deadLetter", r.deadLetter())
                .put("paused", r.paused());
        }
        return write(arr);
    }

    static String attempts(List<VardeAdmin.AttemptError> list) {
        ArrayNode arr = MAPPER.createArrayNode();
        for (VardeAdmin.AttemptError a : list) {
            ObjectNode obj = arr.addObject();
            obj.put("attempt", a.attempt());
            obj.put("failedAt", a.failedAt().toString());
            putOptString(obj, "node", a.node());
            obj.put("kind", a.kind().name());
            putOptString(obj, "error", a.error());
        }
        return write(arr);
    }

    static String deadLetterRows(List<DeadLetterRow> list) {
        ArrayNode arr = MAPPER.createArrayNode();
        for (DeadLetterRow d : list) {
            ObjectNode obj = arr.addObject();
            obj.put("taskId", d.taskId());
            obj.put("identifier", d.identifier());
            obj.put("failures", d.failures());
            obj.put("deadAt", d.deadAt().toString());
            putOptString(obj, "lastError", d.lastError());
        }
        return write(arr);
    }

    static String outcomes(List<VardeAdmin.CompletedTask> list) {
        ArrayNode arr = MAPPER.createArrayNode();
        for (VardeAdmin.CompletedTask o : list) {
            ObjectNode obj = arr.addObject();
            obj.put("taskId", o.taskId());
            obj.put("identifier", o.identifier());
            obj.put("outcome", o.outcome().name());
            obj.put("failures", o.failures());
            obj.put("completedAt", o.completedAt().toString());
            putOptString(obj, "lastError", o.lastError());
        }
        return write(arr);
    }

    static String outcomeCounts(VardeAdmin.OutcomeCounts counts) {
        ObjectNode obj = MAPPER.createObjectNode();
        obj.put("total", counts.total());
        counts.counts().forEach((outcome, n) -> obj.put(outcome.name(), n));
        return write(obj);
    }

    static String nodes(List<VardeAdmin.NodeInfo> list) {
        ArrayNode arr = MAPPER.createArrayNode();
        for (VardeAdmin.NodeInfo n : list) {
            ObjectNode obj = arr.addObject();
            obj.put("id", n.id());
            obj.put("name", n.name());
            obj.put("alive", n.alive());
            obj.put("startedAt", n.startedAt().toString());
            obj.put("heartbeatAt", n.heartbeatAt().toString());
            obj.put("expiresAt", n.expiresAt().toString());
            putOptInstant(obj, "stoppedAt", n.stoppedAt());
        }
        return write(arr);
    }

    static String queuedTasks(List<VardeAdmin.QueuedTask> list) {
        ArrayNode arr = MAPPER.createArrayNode();
        for (VardeAdmin.QueuedTask t : list) {
            ObjectNode obj = arr.addObject();
            obj.put("taskId", t.taskId());
            obj.put("identifier", t.identifier());
            obj.put("state", t.state().name());
            obj.put("priority", t.priority());
            obj.put("claims", t.claims());
            obj.put("failures", t.failures());
            obj.put("runAt", t.runAt().toString());
            putOptString(obj, "node", t.nodeName());
            putOptInt(obj, "progress", t.progress());
            obj.put("cancelRequested", t.cancelRequestedAt() != null);
        }
        return write(arr);
    }

    static String taskSummaries(List<VardeAdmin.TaskSummary> list) {
        ArrayNode arr = MAPPER.createArrayNode();
        for (VardeAdmin.TaskSummary t : list) {
            arr.add(taskSummaryNode(t));
        }
        return write(arr);
    }

    static String taskDetail(VardeAdmin.TaskSummary summary, UiQueries.@Nullable TaskPayload payload) {
        ObjectNode root = MAPPER.createObjectNode();
        root.set("summary", taskSummaryNode(summary));
        if (payload == null) {
            root.putNull("payload");
        } else {
            ObjectNode p = root.putObject("payload");
            p.put("contentType", payload.contentType());
            putOptString(p, "payloadText", payload.payloadText());
            p.put("payloadBytes", payload.payloadBytes());
            p.put("payloadTruncated", payload.payloadTruncated());
            p.set("headers", parseRawJson(payload.headersJson()));
            putOptLong(p, "batchId", payload.batchId());
            putOptInt(p, "priority", payload.priority());
            putOptInstant(p, "runAt", payload.runAt());
            putOptString(p, "lockedBy", payload.lockedBy());
            ArrayNode cps = p.putArray("checkpoints");
            for (UiQueries.CheckpointRow c : payload.checkpoints()) {
                ObjectNode cp = cps.addObject();
                cp.put("seq", c.seq());
                cp.put("name", c.name());
                putOptString(cp, "valueType", c.valueType());
                cp.put("contentType", c.contentType());
                cp.put("createdAt", c.createdAt().toString());
            }
        }
        return write(root);
    }

    static String capabilities(UiQueries.Capabilities c) {
        ObjectNode obj = MAPPER.createObjectNode();
        obj.put("flow", c.flow());
        obj.put("feed", c.feed());
        obj.put("recurring", c.recurring());
        obj.put("writable", c.writable());
        return write(obj);
    }

    static String snapshots(List<VardeAdmin.TopicQueueSnapshot> list) {
        ArrayNode arr = MAPPER.createArrayNode();
        for (VardeAdmin.TopicQueueSnapshot s : list) {
            ObjectNode obj = arr.addObject();
            obj.put("topic", s.topic());
            obj.put("ready", s.ready());
            obj.put("active", s.active());
            obj.put("scheduled", s.scheduled());
            obj.put("deadLetter", s.deadLetter());
            obj.put("failing", s.failing());
            putOptInstant(obj, "oldestReadyAt", s.oldestReadyAt());
            putOptInstant(obj, "oldestFailingAt", s.oldestFailingAt());
            obj.put("takenAt", s.takenAt().toString());
        }
        return write(arr);
    }

    static String indexStats(List<VardeAdmin.IndexStats> list) {
        ArrayNode arr = MAPPER.createArrayNode();
        for (VardeAdmin.IndexStats s : list) {
            arr.addObject()
                .put("name", s.name())
                .put("sizeBytes", s.sizeBytes())
                .put("estimatedBloat", s.estimatedBloat())
                .put("valid", s.valid());
        }
        return write(arr);
    }

    static String rateLimits(List<VardeAdmin.RateLimitOverride> list) {
        ArrayNode arr = MAPPER.createArrayNode();
        for (VardeAdmin.RateLimitOverride r : list) {
            arr.add(rateLimitNode(r));
        }
        return write(arr);
    }

    static String rateLimit(VardeAdmin.RateLimitOverride r) {
        return write(rateLimitNode(r));
    }

    static String preview(long count, List<VardeAdmin.TaskSummary> samples) {
        ObjectNode root = MAPPER.createObjectNode();
        root.put("count", count);
        ArrayNode arr = root.putArray("samples");
        for (VardeAdmin.TaskSummary t : samples) {
            arr.add(taskSummaryNode(t));
        }
        return write(root);
    }

    static String batches(List<UiQueries.BatchSummaryRow> list) {
        ArrayNode arr = MAPPER.createArrayNode();
        for (UiQueries.BatchSummaryRow b : list) {
            arr.add(batchNode(b));
        }
        return write(arr);
    }

    static String batchDetail(UiQueries.BatchSummaryRow batch, List<UiQueries.BatchChildRow> children) {
        ObjectNode root = MAPPER.createObjectNode();
        root.set("batch", batchNode(batch));
        ArrayNode arr = root.putArray("children");
        for (UiQueries.BatchChildRow c : children) {
            ObjectNode obj = arr.addObject();
            obj.put("taskId", c.taskId());
            obj.put("topic", c.topic());
            obj.put("identifier", c.identifier());
            obj.put("state", c.state());
            obj.put("failures", c.failures());
            obj.put("createdAt", c.createdAt().toString());
            putOptInstant(obj, "completedAt", c.completedAt());
            putOptString(obj, "lastError", c.lastError());
        }
        return write(root);
    }

    static String flowRuns(List<UiQueries.FlowRunRow> list) {
        ArrayNode arr = MAPPER.createArrayNode();
        for (UiQueries.FlowRunRow r : list) {
            arr.add(flowRunNode(r));
        }
        return write(arr);
    }

    static String flowRunDetail(UiQueries.FlowRunDetail d) {
        ObjectNode root = MAPPER.createObjectNode();
        root.set("run", flowRunNode(d.run()));
        putOptString(root, "inputText", d.inputText());
        putOptString(root, "outputText", d.outputText());
        ArrayNode events = root.putArray("events");
        for (UiQueries.FlowEventRow e : d.events()) {
            ObjectNode obj = events.addObject();
            obj.put("generation", e.generation());
            obj.put("branchPath", e.branchPath());
            obj.put("seq", e.seq());
            obj.put("kind", e.kind());
            obj.put("name", e.name());
            obj.put("status", e.status());
            obj.put("attempt", e.attempt());
            putOptString(obj, "valueType", e.valueType());
            putOptString(obj, "payloadText", e.payloadText());
            putOptRawJson(obj, "errorJson", e.errorJson());
            putOptInt(obj, "durationMs", e.durationMs());
            obj.put("createdAt", e.createdAt().toString());
        }
        ArrayNode state = root.putArray("state");
        for (UiQueries.FlowStateRow s : d.state()) {
            ObjectNode obj = state.addObject();
            obj.put("stateKey", s.stateKey());
            obj.put("contentType", s.contentType());
            putOptString(obj, "payloadText", s.payloadText());
            obj.put("updatedAt", s.updatedAt().toString());
        }
        ArrayNode signals = root.putArray("signals");
        for (UiQueries.FlowSignalRow s : d.signals()) {
            ObjectNode obj = signals.addObject();
            obj.put("id", s.id());
            obj.put("signalName", s.signalName());
            putOptString(obj, "dedupKey", s.dedupKey());
            obj.put("contentType", s.contentType());
            putOptString(obj, "payloadText", s.payloadText());
            obj.put("receivedAt", s.receivedAt().toString());
            putOptInstant(obj, "consumedAt", s.consumedAt());
            putOptInt(obj, "consumedSeq", s.consumedSeq());
        }
        ArrayNode children = root.putArray("children");
        for (UiQueries.FlowRunRow c : d.children()) {
            children.add(flowRunNode(c));
        }
        return write(root);
    }

    static String feeds(List<UiQueries.FeedSummaryRow> list) {
        ArrayNode arr = MAPPER.createArrayNode();
        for (UiQueries.FeedSummaryRow f : list) {
            arr.add(feedSummaryNode(f));
        }
        return write(arr);
    }

    static String feedDetail(UiQueries.FeedDetail d) {
        ObjectNode root = MAPPER.createObjectNode();
        root.set("summary", feedSummaryNode(d.summary()));
        ArrayNode partitions = root.putArray("partitions");
        for (UiQueries.FeedPartitionRow p : d.partitions()) {
            ObjectNode obj = partitions.addObject();
            obj.put("partitionName", p.partitionName());
            putOptString(obj, "cursorValue", p.cursorValue());
            obj.put("version", p.version());
            obj.put("paused", p.paused());
            obj.put("itemsIngested", p.itemsIngested());
            obj.put("itemsRejected", p.itemsRejected());
            obj.put("failures", p.failures());
            putOptInstant(obj, "failingSince", p.failingSince());
            putOptString(obj, "lastError", p.lastError());
            putOptInstant(obj, "lastPolledAt", p.lastPolledAt());
            putOptInstant(obj, "lastMovedAt", p.lastMovedAt());
        }
        ArrayNode replays = root.putArray("replays");
        for (UiQueries.FeedReplayRow r : d.replays()) {
            ObjectNode obj = replays.addObject();
            obj.put("id", r.id());
            obj.put("partitionName", r.partitionName());
            obj.put("fromCursor", r.fromCursor());
            obj.put("toCursor", r.toCursor());
            obj.put("currentCursor", r.currentCursor());
            obj.put("status", r.status());
            obj.put("itemsReplayed", r.itemsReplayed());
            obj.put("createdAt", r.createdAt().toString());
            putOptInstant(obj, "finishedAt", r.finishedAt());
        }
        ArrayNode history = root.putArray("history");
        for (UiQueries.FeedHistoryRow h : d.history()) {
            ObjectNode obj = history.addObject();
            obj.put("id", h.id());
            putOptString(obj, "partitionName", h.partitionName());
            obj.put("action", h.action());
            putOptString(obj, "detail", h.detail());
            obj.put("occurredAt", h.occurredAt().toString());
        }
        return write(root);
    }

    static String schedules(List<UiQueries.ScheduleRow> list) {
        ArrayNode arr = MAPPER.createArrayNode();
        for (UiQueries.ScheduleRow s : list) {
            ObjectNode obj = arr.addObject();
            obj.put("name", s.name());
            obj.put("topicName", s.topicName());
            obj.put("identifier", s.identifier());
            putOptString(obj, "cronExpr", s.cronExpr());
            putOptLong(obj, "intervalMs", s.intervalMs());
            obj.put("zoneId", s.zoneId());
            obj.put("paused", s.paused());
            obj.put("nextFireAt", s.nextFireAt().toString());
            putOptInstant(obj, "lastFiredAt", s.lastFiredAt());
            obj.put("updatedAt", s.updatedAt().toString());
        }
        return write(arr);
    }

    static String quote(String s) {
        return MAPPER.writeValueAsString(s);
    }

    private static ObjectNode taskSummaryNode(VardeAdmin.TaskSummary t) {
        ObjectNode obj = MAPPER.createObjectNode();
        obj.put("taskId", t.taskId());
        obj.put("topic", t.topic());
        obj.put("identifier", t.identifier());
        obj.put("state", t.state());
        obj.put("claims", t.claims());
        obj.put("failures", t.failures());
        putOptLong(obj, "parentId", t.parentId());
        putOptLong(obj, "rootId", t.rootId());
        obj.put("createdAt", t.createdAt().toString());
        putOptInstant(obj, "completedAt", t.completedAt());
        putOptString(obj, "lastError", t.lastError());
        putOptInt(obj, "progress", t.progress());
        putOptString(obj, "progressMessage", t.progressMessage());
        return obj;
    }

    private static ObjectNode rateLimitNode(VardeAdmin.RateLimitOverride r) {
        return MAPPER.createObjectNode()
            .put("topic", r.topic())
            .put("permits", r.permits())
            .put("perMs", r.per().toMillis())
            .put("burst", r.burst())
            .put("updatedAt", r.updatedAt().toString());
    }

    private static ObjectNode batchNode(UiQueries.BatchSummaryRow b) {
        ObjectNode obj = MAPPER.createObjectNode();
        obj.put("batchId", b.batchId());
        obj.put("createdAt", b.createdAt().toString());
        putOptInstant(obj, "finishedAt", b.finishedAt());
        putOptString(obj, "result", b.result());
        obj.put("total", b.total());
        obj.put("pending", b.pending());
        obj.put("succeeded", b.succeeded());
        obj.put("filtered", b.filtered());
        obj.put("cancelled", b.cancelled());
        obj.put("expired", b.expired());
        obj.put("discarded", b.discarded());
        obj.put("deadLettered", b.deadLettered());
        putOptLong(obj, "onCompleted", b.onCompleted());
        putOptLong(obj, "onExhausted", b.onExhausted());
        putOptLong(obj, "onDiscarded", b.onDiscarded());
        putOptLong(obj, "onCancelled", b.onCancelled());
        return obj;
    }

    private static ObjectNode flowRunNode(UiQueries.FlowRunRow r) {
        ObjectNode obj = MAPPER.createObjectNode();
        obj.put("id", r.id());
        obj.put("workflowName", r.workflowName());
        obj.put("businessKey", r.businessKey());
        obj.put("status", r.status());
        obj.put("workflowVersion", r.workflowVersion());
        obj.put("generation", r.generation());
        obj.put("failedActivations", r.failedActivations());
        putOptString(obj, "parentRunId", r.parentRunId());
        obj.put("cancelRequested", r.cancelRequested());
        putOptRawJson(obj, "errorJson", r.errorJson());
        obj.put("createdAt", r.createdAt().toString());
        obj.put("updatedAt", r.updatedAt().toString());
        putOptInstant(obj, "finishedAt", r.finishedAt());
        return obj;
    }

    private static ObjectNode feedSummaryNode(UiQueries.FeedSummaryRow f) {
        ObjectNode obj = MAPPER.createObjectNode();
        obj.put("feedName", f.feedName());
        obj.put("paused", f.paused());
        obj.put("skipFailing", f.skipFailing());
        obj.put("partitionCount", f.partitionCount());
        obj.put("pausedPartitions", f.pausedPartitions());
        obj.put("failingPartitions", f.failingPartitions());
        obj.put("itemsIngested", f.itemsIngested());
        obj.put("itemsRejected", f.itemsRejected());
        putOptInstant(obj, "lastPolledAt", f.lastPolledAt());
        putOptInstant(obj, "lastMovedAt", f.lastMovedAt());
        obj.put("updatedAt", f.updatedAt().toString());
        return obj;
    }

    private static void putOptString(ObjectNode obj, String field, @Nullable String value) {
        if (value != null) obj.put(field, value);
        else obj.putNull(field);
    }

    private static void putOptInstant(ObjectNode obj, String field, @Nullable Instant value) {
        if (value != null) obj.put(field, value.toString());
        else obj.putNull(field);
    }

    private static void putOptInt(ObjectNode obj, String field, @Nullable Integer value) {
        if (value != null) obj.put(field, value);
        else obj.putNull(field);
    }

    private static void putOptLong(ObjectNode obj, String field, @Nullable Long value) {
        if (value != null) obj.put(field, value);
        else obj.putNull(field);
    }

    private static void putOptRawJson(ObjectNode obj, String field, @Nullable String rawJson) {
        if (rawJson == null) {
            obj.putNull(field);
        } else {
            obj.set(field, parseRawJson(rawJson));
        }
    }

    private static JsonNode parseRawJson(String rawJson) {
        try {
            return MAPPER.readTree(rawJson);
        } catch (JacksonException e) {
            return MAPPER.getNodeFactory().stringNode(rawJson);
        }
    }

    private static String write(JsonNode node) {
        return MAPPER.writeValueAsString(node);
    }
}
