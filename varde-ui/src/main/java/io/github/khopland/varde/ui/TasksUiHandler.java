package io.github.khopland.varde.ui;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;

import io.github.khopland.varde.AdminHistory;
import io.github.khopland.varde.JsonPatch;
import io.github.khopland.varde.ReproOptions;
import io.github.khopland.varde.ReproRedactor;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeException;
import tools.jackson.databind.JsonNode;

import org.jspecify.annotations.Nullable;

/**
 * Everything but workflows and what only a running {@code VardeFeeds} can do: topics, tasks, batches, nodes, schedules, and
 * the feeds that are in the database.
 */
final class TasksUiHandler implements UiEndpoint {

    private static final Instant OPEN_END = Instant.parse("9999-01-01T00:00:00Z");
    private static final Duration DEFAULT_OUTCOMES_WINDOW = Duration.ofDays(7);
    /** The most of the outcome history one request scans, back from where it starts reading. */
    private static final Duration MAX_OUTCOMES_WINDOW = Duration.ofDays(31);
    private static final Duration CAPABILITIES_TTL = Duration.ofSeconds(30);

    private final Varde varde;
    private final DataSource dataSource;
    private final UiFeeds feeds;
    private final boolean flows;
    private final boolean feedAdmin;
    private final ReproRedactor reproRedactor;
    private final boolean allowUnredactedRepro;
    private final AtomicReference<@Nullable CompletableFuture<List<UiJson.TopicRow>>> topicsInFlight = new AtomicReference<>();
    private volatile @Nullable FoundTables foundTables;

    /** The optional tables that are there. */
    record Tables(boolean feed, boolean recurring) {}

    private record FoundTables(Tables tables, long readAtNanos) {}

    TasksUiHandler(
        Varde varde, DataSource dataSource, boolean flows, boolean feedAdmin,
        ReproRedactor reproRedactor, boolean allowUnredactedRepro
    ) {
        this.varde = varde;
        this.dataSource = dataSource;
        this.feeds = new UiFeeds(dataSource, varde);
        this.flows = flows;
        this.feedAdmin = feedAdmin;
        this.reproRedactor = reproRedactor;
        this.allowUnredactedRepro = allowUnredactedRepro;
    }

    private VardeAdmin admin() {
        return varde.admin().withQueryTimeout(VardeUiServer.ADMIN_QUERY_TIMEOUT);
    }

    /** Which modules have tables. Those found stay; the missing ones are looked for again after a while. */
    private Tables tables() {
        FoundTables found = foundTables;
        if (found != null && ((found.tables().feed() && found.tables().recurring())
            || System.nanoTime() - found.readAtNanos() < CAPABILITIES_TTL.toNanos())) {
            return found.tables();
        }
        Tables read = UiQueries.findTables(dataSource, varde.schema());
        foundTables = new FoundTables(read, System.nanoTime());
        return read;
    }

    @Override
    public @Nullable UiAnswer get(UiCall call) {
        VardeAdmin admin = admin();
        return switch (call.route()) {
            case "capabilities" -> UiAnswer.ok(UiJson.capabilities(new UiQueries.Capabilities(flows, tables().feed(), tables().recurring(),
                feedAdmin, call.user().mayChange(), call.user().seesPayloads(), call.user().name())));
            case "health" -> UiAnswer.ok(UiJson.health(varde.health()));
            case "diagnose" -> UiAnswer.ok(UiJson.diagnosis(admin.diagnose()));
            case "history" -> history(admin.history(), call);
            case "topics" -> UiAnswer.ok(UiJson.topics(topicSummaries()));
            case "snapshots" -> UiAnswer.ok(UiJson.snapshots(admin.cluster().queueSnapshots()));
            case "index-stats" -> UiAnswer.ok(UiJson.indexStats(admin.cluster().indexStats()));
            case "concurrencies" -> UiAnswer.ok(UiJson.write(admin.cluster().concurrencies()));
            case "rate-limits" -> UiAnswer.ok(UiJson.rateLimits(admin.cluster().rateLimits()));
            case "nodes" -> UiAnswer.ok(UiJson.nodes(admin.cluster().nodes()));
            case "schedules" -> UiAnswer.ok(tables().recurring() ? UiJson.schedules(UiQueries.listSchedules(dataSource)) : "[]");
            case "batches" -> {
                String before = call.param("before");
                yield UiAnswer.ok(UiJson.batches(admin.batches().list("true".equals(call.param("running")),
                    before == null ? null : Long.valueOf(before), call.limit(100))));
            }
            case "batches/*" -> found(admin.batches().get(call.id()).map(UiJson::batch));
            case "feeds" -> UiAnswer.ok(tables().feed() ? feeds.list() : "[]");
            case "feeds/*" -> found(tables().feed() ? Optional.ofNullable(feeds.detail(call.name())) : Optional.empty());
            case "tasks/*" -> call.name().equals("search") ? search(call) : found(admin.find(call.id())
                .map(task -> UiJson.taskDetail(task, UiQueries.loadTaskPayload(dataSource, call.id()), call.user().seesPayloads())));
            case "tasks/*/lineage" -> UiAnswer.ok(UiJson.taskSummaries(admin.lineage(call.id(), call.limit(500))));
            case "tasks/*/explain" -> found(admin.explain(call.id()).map(UiJson::explanation));
            case "tasks/*/attempts" -> UiAnswer.ok(UiJson.attempts(admin.attemptErrors(call.id()), call.user().seesPayloads()));
            case "tasks/*/repro" -> exportRepro(admin, call);
            case "topics/*/preview" -> {
                VardeAdmin.SelectorScope scope =
                    VardeAdmin.SelectorScope.valueOf(call.param("scope", "dead_letter").toUpperCase(Locale.ROOT));
                VardeAdmin.Selector tasks = selector(call, 20);
                long count = admin.count(scope, tasks);
                yield UiAnswer.ok(UiJson.preview(count, count > 0 ? admin.preview(scope, tasks) : List.of()));
            }
            case "topics/*/dead-letters/decode-check" -> decodeCheck(admin, call);
            case "topics/*/dead-letters/groups" -> UiAnswer.ok(UiJson.write(
                admin.topic(call.name()).deadLetterGroups(call.limit(100))));
            case "topics/*/dead-letters" -> {
                if (call.param("errorSignature") != null) {
                    List<UiJson.DeadLetterRow> rows = admin.query(VardeAdmin.SelectorScope.DEAD_LETTER, selector(call, 50), true)
                        .stream()
                        .map(t -> new UiJson.DeadLetterRow(t.taskId(), t.identifier(), t.failures(),
                            Objects.requireNonNullElse(t.completedAt(), t.createdAt()), t.lastError()))
                        .toList();
                    yield UiAnswer.ok(UiJson.deadLetterRows(rows));
                }
                yield UiAnswer.ok(UiJson.deadLetterRows(
                    UiQueries.listDeadLetterSummaries(dataSource, call.name(), call.limit(50))));
            }
            case "topics/*/outcomes" -> outcomes(call);
            case "topics/*/tasks" -> {
                String state = call.param("state");
                yield UiAnswer.ok(UiJson.queuedTasks(admin.topic(call.name()).queuedTasks(
                    state == null ? null : VardeAdmin.QueueState.valueOf(state.toUpperCase(Locale.ROOT)),
                    Long.parseLong(call.param("after", "0")), call.limit(50))));
            }
            default -> null;
        };
    }

    private static UiAnswer found(Optional<String> json) {
        return json.map(UiAnswer::ok).orElse(UiAnswer.NOT_FOUND);
    }

    private UiAnswer exportRepro(VardeAdmin admin, UiCall call) {
        if (!call.user().seesPayloads()) {
            return UiAnswer.error(403, "forbidden");
        }
        boolean unredacted = "none".equalsIgnoreCase(call.param("redact"));
        if (unredacted && !allowUnredactedRepro) {
            return UiAnswer.error(403, "unredacted_repro_disabled");
        }
        ReproOptions options = unredacted
            ? ReproOptions.unredacted()
            : ReproOptions.defaults().withRedactor(reproRedactor);
        return admin.exportRepro(call.id(), options)
            .map(bundle -> UiAnswer.ok(UiJson.write(new ReproExportDto(
                bundle.suggestedFileName(),
                bundle.redaction().profile(),
                bundle.redaction().redactedPaths(),
                bundle.toJson()
            ))))
            .orElse(UiAnswer.NOT_FOUND);
    }

    record ReproExportDto(String fileName, String redactionProfile, List<String> redactedPaths, String bundleJson) {}

    /** What was done by hand to a {@code task}, to a {@code topic}, or to anything. */
    private static UiAnswer history(AdminHistory history, UiCall call) {
        String task = call.param("task");
        String topic = call.param("topic");
        String page = call.param("before");
        Long before = page == null ? null : Long.valueOf(page);
        int limit = call.limit(50);
        return UiAnswer.ok(UiJson.actions(task != null ? history.ofTask(Long.parseLong(task), before, limit)
            : topic != null ? history.ofTopic(topic, before, limit) : history.latest(before, limit)));
    }

    private UiAnswer search(UiCall call) {
        String identifier = call.param("identifier");
        return identifier == null ? UiAnswer.error(400, "missing identifier")
            : UiAnswer.ok(UiJson.taskSummaries(admin().searchByIdentifier(identifier, call.limit(50))));
    }

    private UiAnswer outcomes(UiCall call) {
        String outcome = call.param("outcome");
        Instant beforeAt = call.instant("beforeAt");
        VardeAdmin.OutcomeCursor before = beforeAt == null ? null : new VardeAdmin.OutcomeCursor(beforeAt,
            Long.parseLong(call.param("beforeId", Long.toString(Long.MAX_VALUE))));
        Instant to = call.instant("to");
        Instant anchor = Instant.now();
        if (to != null && to.isBefore(anchor)) {
            anchor = to;
        }
        if (beforeAt != null && beforeAt.isBefore(anchor)) {
            anchor = beforeAt;
        }
        return UiAnswer.ok(UiJson.outcomes(admin().topic(call.name()).outcomes(
            outcomesFrom(call.instant("from"), anchor, DEFAULT_OUTCOMES_WINDOW), Objects.requireNonNullElse(to, OPEN_END),
            outcome == null ? null : VardeAdmin.Outcome.valueOf(outcome.toUpperCase(Locale.ROOT)), before, call.limit(50))));
    }

    /** Where a scan of outcomes that reads back from {@code anchor} ends. */
    static Instant outcomesFrom(@Nullable Instant asked, Instant anchor, Duration defaultWindow) {
        if (asked == null) {
            return anchor.minus(defaultWindow);
        }
        Instant earliest = anchor.minus(MAX_OUTCOMES_WINDOW);
        return asked.isBefore(earliest) ? earliest : asked;
    }

    /** A bulk action changes at most 500 tasks for each request; the dashboard repeats it until none is left. */
    @Override
    public @Nullable UiAnswer post(UiCall call) {
        String by = call.user().name();
        VardeAdmin admin = admin().by(by);
        return switch (call.route()) {
            case "dead-letters/*/revive" -> UiAnswer.done("revived", admin.tasks(call.id()).revive());
            case "dead-letters/*/revive-with-payload" -> reviveWithPayload(admin, call);
            case "dead-letters/*/discard" -> UiAnswer.done("discarded", admin.tasks(call.id()).discard(call.reason(), by));
            case "tasks/*/cancel" -> UiAnswer.done("cancelled", admin.tasks(call.id()).cancel());
            case "tasks/*/suspend" -> UiAnswer.done("suspended", admin.tasks(call.id()).suspend(call.reason()));
            case "tasks/*/resume" -> UiAnswer.done("resumed", admin.tasks(call.id()).resume());
            case "tasks/*/run-now" -> UiAnswer.done("promoted", admin.tasks(call.id()).runNow());
            case "batches/*/cancel" -> UiAnswer.done("cancelled", admin.batches().cancel(call.id()));
            case "topics/*/dead-letters/revive" -> reviveBulk(admin, call);
            case "topics/*/dead-letters/patch-preview" -> patchPreview(admin, call);
            case "topics/*/dead-letters/revive-with-patch" -> reviveWithPatch(admin, call);
            case "topics/*/dead-letters/discard" ->
                UiAnswer.done("discarded", admin.tasks(selector(call, 500)).discard(call.reason(), by));
            case "topics/*/tasks/cancel" -> UiAnswer.done("cancelled", admin.tasks(selector(call, 500)).cancel());
            case "topics/*/tasks/suspend" -> UiAnswer.done("suspended", admin.tasks(selector(call, 500)).suspend(call.reason()));
            case "topics/*/tasks/resume" -> UiAnswer.done("resumed", admin.tasks(selector(call, 500)).resume());
            case "topics/*/pause" -> UiAnswer.done("paused", admin.topic(call.name()).pause(call.reason(), by));
            case "topics/*/resume" -> UiAnswer.done("resumed", admin.topic(call.name()).resume());
            case "topics/*/delete" -> deleteTopic(admin, call.name());
            case "topics/*/concurrency" -> UiAnswer.ok(UiJson.write(
                admin.topic(call.name()).setConcurrency(number(call, "perNode"), number(call, "cluster"))));
            case "topics/*/concurrency/clear" -> UiAnswer.done("cleared", admin.topic(call.name()).clearConcurrency());
            case "topics/*/rate-limit" -> setRateLimit(admin, call);
            case "topics/*/rate-limit/clear" -> UiAnswer.done("cleared", admin.topic(call.name()).clearRateLimit());
            case "schedules/*/pause" -> UiAnswer.done("paused", UiQueries.setSchedulePaused(dataSource, call.name(), true));
            case "schedules/*/resume" -> UiAnswer.done("resumed", UiQueries.setSchedulePaused(dataSource, call.name(), false));
            case "schedules/*/run-now" -> UiAnswer.done("fired", UiQueries.runScheduleNow(dataSource, varde, call.name()));
            default -> pauseFeed(call);
        };
    }

    /** Revives a dead letter with the payload in the body, for those who may see and change payloads. */
    private static UiAnswer reviveWithPayload(VardeAdmin admin, UiCall call) {
        if (!call.user().seesPayloads()) {
            return UiAnswer.error(403, "forbidden");
        }
        String payload = call.body();
        try {
            return found(admin.reviveWithPayload(call.id(), call.param("contentType", "json"),
                    payload == null ? null : payload.getBytes(StandardCharsets.UTF_8))
                .map(id -> UiJson.write(Map.of("taskId", id))));
        } catch (IllegalArgumentException e) {
            return UiAnswer.error(400, Objects.requireNonNullElse(e.getMessage(), "bad_request"));
        }
    }

    /** Whether the payloads of the dead letters that the parameters pick decode, changing nothing. */
    private static UiAnswer decodeCheck(VardeAdmin admin, UiCall call) {
        try {
            return UiAnswer.ok(UiJson.decodeChecks(admin.checkDecode(selector(call, 500)), call.user().seesPayloads()));
        } catch (IllegalStateException e) {
            return UiAnswer.error(409, "unknown_codec");
        }
    }

    private static UiAnswer reviveBulk(VardeAdmin admin, UiCall call) {
        try {
            VardeAdmin.ReviveOptions options = reviveOptions(call);
            VardeAdmin.ReviveResult result = admin.tasks(selector(call, 500)).revive(options);
            return UiAnswer.ok(UiJson.write(Map.of(
                "revived", result.revived(),
                "nextRunAt", result.nextRunAt(),
                "skippedTaskIds", result.skippedTaskIds()
            )));
        } catch (IllegalArgumentException e) {
            return UiAnswer.error(400, Objects.requireNonNullElse(e.getMessage(), "bad_request"));
        }
    }

    private static UiAnswer patchPreview(VardeAdmin admin, UiCall call) {
        if (!call.user().seesPayloads()) {
            return UiAnswer.error(403, "forbidden");
        }
        try {
            JsonPatch patch = parsePatch(call.body());
            VardeAdmin.PatchPreview preview = admin.previewPatch(selector(call, 200), patch);
            return UiAnswer.ok(UiJson.write(preview));
        } catch (IllegalArgumentException e) {
            return UiAnswer.error(400, Objects.requireNonNullElse(e.getMessage(), "bad_request"));
        } catch (IllegalStateException e) {
            return UiAnswer.error(409, Objects.requireNonNullElse(e.getMessage(), "unknown_codec"));
        }
    }

    private static UiAnswer reviveWithPatch(VardeAdmin admin, UiCall call) {
        if (!call.user().seesPayloads()) {
            return UiAnswer.error(403, "forbidden");
        }
        try {
            JsonPatch patch = parsePatch(call.body());
            String modeParam = call.param("mode", "SKIP_INVALID");
            VardeAdmin.PatchFailureMode mode = VardeAdmin.PatchFailureMode.valueOf(modeParam.toUpperCase(Locale.ROOT));
            VardeAdmin.ReviveResult result = admin.reviveWithPatch(selector(call, 200), patch, mode, reviveOptions(call));
            return UiAnswer.ok(UiJson.write(Map.of(
                "revived", result.revived(),
                "nextRunAt", result.nextRunAt(),
                "skippedTaskIds", result.skippedTaskIds()
            )));
        } catch (IllegalArgumentException e) {
            return UiAnswer.error(400, Objects.requireNonNullElse(e.getMessage(), "bad_request"));
        } catch (IllegalStateException e) {
            return UiAnswer.error(409, Objects.requireNonNullElse(e.getMessage(), "unknown_codec"));
        }
    }

    private static VardeAdmin.ReviveOptions reviveOptions(UiCall call) {
        String rateParam = call.param("ratePerSecond");
        if (rateParam == null || rateParam.isBlank()) {
            return VardeAdmin.ReviveOptions.immediate();
        }
        double rate = Double.parseDouble(rateParam);
        int burst = Integer.parseInt(call.param("burst", "1"));
        Instant startAt = call.instant("startAt");
        return new VardeAdmin.ReviveOptions(rate, burst, startAt);
    }

    private static JsonPatch parsePatch(@Nullable String body) {
        if (body == null || body.isBlank()) {
            throw new IllegalArgumentException("JSON patch body is required");
        }
        JsonNode root = UiJson.readTree(body);
        JsonNode opsNode = root.isArray() ? root : root.get("operations");
        if (opsNode == null || !opsNode.isArray() || opsNode.isEmpty()) {
            throw new IllegalArgumentException("Patch must be a non-empty JSON array of operations");
        }
        List<JsonPatch.Op> ops = new java.util.ArrayList<>(opsNode.size());
        for (JsonNode item : opsNode) {
            String rawOp = item.has("op") ? item.get("op").asString() : item.has("kind") ? item.get("kind").asString() : null;
            if (rawOp == null || rawOp.isBlank()) {
                throw new IllegalArgumentException("Each patch operation requires 'op'");
            }
            JsonPatch.Kind kind = JsonPatch.Kind.valueOf(rawOp.trim().toUpperCase(Locale.ROOT).replace('-', '_'));
            String path = item.has("path") ? item.get("path").asString() : null;
            if (path == null) {
                throw new IllegalArgumentException("Each patch operation requires 'path'");
            }
            String from = item.has("from") && !item.get("from").isNull() ? item.get("from").asString() : null;
            String valueJson = item.has("valueJson") && !item.get("valueJson").isNull()
                ? item.get("valueJson").asString()
                : item.has("value") ? UiJson.write(item.get("value")) : null;
            ops.add(new JsonPatch.Op(kind, path, from, valueJson));
        }
        return new JsonPatch(ops);
    }

    private static UiAnswer deleteTopic(VardeAdmin admin, String topic) {
        try {
            return found(admin.topic(topic).delete().map(deleted ->
                UiJson.deletedTopic(new UiJson.DeletedTopicDto(true, deleted.deadLetters(), deleted.outcomes()))));
        } catch (VardeAdmin.TopicInUseException e) {
            return UiAnswer.error(409, Objects.requireNonNullElse(e.getMessage(), "topic_in_use"));
        }
    }

    private static @Nullable Integer number(UiCall call, String name) {
        String value = call.param(name);
        return value != null ? Integer.valueOf(value) : null;
    }

    private static UiAnswer setRateLimit(VardeAdmin admin, UiCall call) {
        String permits = call.param("permits");
        String perMs = call.param("perMs");
        if (permits == null || perMs == null) {
            return UiAnswer.error(400, "missing permits or perMs");
        }
        return UiAnswer.ok(UiJson.rateLimit(admin.topic(call.name()).setRateLimit(Integer.parseInt(permits),
            Duration.ofMillis(Long.parseLong(perMs)), Integer.parseInt(call.param("burst", permits)), call.user().name(), null)));
    }

    private @Nullable UiAnswer pauseFeed(UiCall call) {
        FeedPath feed = FeedPath.of(call.path());
        if (feed == null || !(feed.action().equals("pause") || feed.action().equals("resume"))) {
            return null;
        }
        boolean pause = feed.action().equals("pause");
        return UiAnswer.done(feed.action() + "d", feeds.pause(feed, pause, call.reason(), call.user().name()));
    }

    private static VardeAdmin.Selector selector(UiCall call, int defaultLimit) {
        VardeAdmin.Selector.Builder b = VardeAdmin.Selector.builder(call.name()).limit(call.limit(defaultLimit));
        String identifier = call.param("identifier");
        if (identifier != null) {
            b.identifier(identifier);
        }
        String state = call.param("state");
        if (state != null) {
            b.state(VardeAdmin.QueueState.valueOf(state.toUpperCase(Locale.ROOT)));
        }
        String outcome = call.param("outcome");
        if (outcome != null) {
            b.outcome(VardeAdmin.Outcome.valueOf(outcome.toUpperCase(Locale.ROOT)));
        }
        String error = call.param("errorContains");
        if (error != null) {
            b.errorContains(error);
        }
        String errorSignature = call.param("errorSignature");
        if (errorSignature != null) {
            b.errorSignature(errorSignature);
        }
        Instant from = call.instant("from");
        Instant to = call.instant("to");
        if (from != null || to != null) {
            b.completedBetween(from, to);
        }
        String after = call.param("afterTaskId");
        if (after != null) {
            b.afterTaskId(Long.parseLong(after));
        }
        return b.build();
    }

    /** Browser tabs that ask at the same time share one query. */
    private List<UiJson.TopicRow> topicSummaries() {
        while (true) {
            CompletableFuture<List<UiJson.TopicRow>> existing = topicsInFlight.get();
            if (existing != null) {
                try {
                    return existing.get();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new VardeException("Interrupted while listing topics", e);
                } catch (ExecutionException e) {
                    if (e.getCause() instanceof RuntimeException re) {
                        throw re;
                    }
                    if (e.getCause() instanceof Error err) {
                        throw err;
                    }
                    throw new VardeException("Failed to list topics", e.getCause());
                }
            }
            CompletableFuture<List<UiJson.TopicRow>> created = new CompletableFuture<>();
            if (topicsInFlight.compareAndSet(null, created)) {
                try {
                    List<UiJson.TopicRow> rows = UiQueries.listTopicSummaries(dataSource);
                    created.complete(rows);
                    return rows;
                } catch (Throwable t) {
                    created.completeExceptionally(t);
                    throw t;
                } finally {
                    topicsInFlight.compareAndSet(created, null);
                }
            }
        }
    }
}
