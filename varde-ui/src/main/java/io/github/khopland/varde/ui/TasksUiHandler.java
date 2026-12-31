package io.github.khopland.varde.ui;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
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
import io.github.khopland.varde.ExportOptions;
import io.github.khopland.varde.TaskExport;
import io.github.khopland.varde.TaskSelector;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;

/**
 * Everything the dashboard asks for: topics, tasks, batches, nodes and schedules.
 */
final class TasksUiHandler {

    private static final Instant OPEN_END = Instant.parse("9999-01-01T00:00:00Z");
    private static final String DEAD_LETTER = "DEAD_LETTER";
    private static final Duration DEFAULT_OUTCOMES_WINDOW = Duration.ofDays(7);
    /** The most of the outcome history one request scans, back from where it starts reading. */
    private static final Duration MAX_OUTCOMES_WINDOW = Duration.ofDays(31);
    private static final Duration CAPABILITIES_TTL = Duration.ofSeconds(30);

    private final Varde varde;
    private final DataSource dataSource;
    private final AtomicReference<@Nullable CompletableFuture<List<UiJson.TopicRow>>> topicsInFlight = new AtomicReference<>();
    private final AtomicReference<@Nullable CachedTable> foundSchedules = new AtomicReference<>();
    private final AtomicReference<@Nullable CachedTable> foundRateLimits = new AtomicReference<>();

    private record CachedTable(boolean found, long readAtNanos) {}

    TasksUiHandler(Varde varde, DataSource dataSource) {
        this.varde = varde;
        this.dataSource = dataSource;
    }

    private VardeAdmin admin() {
        return varde.admin().withQueryTimeout(VardeUiServer.ADMIN_QUERY_TIMEOUT);
    }

    /** Whether {@code varde-recurring} has its table. If not, it is looked for again after a while. */
    private boolean hasSchedules() {
        return hasOptionalTable(foundSchedules, "schedule");
    }

    /** Whether {@code varde-ratelimit} has its table. If not, it is looked for again after a while. */
    private boolean hasRateLimits() {
        return hasOptionalTable(foundRateLimits, "rate_limit_override");
    }

    private boolean hasOptionalTable(AtomicReference<@Nullable CachedTable> cache, String table) {
        CachedTable last = cache.get();
        if (last != null && (last.found() || System.nanoTime() - last.readAtNanos() < CAPABILITIES_TTL.toNanos())) {
            return last.found();
        }
        boolean found = UiQueries.hasTable(dataSource, varde.schema(), table);
        cache.set(new CachedTable(found, System.nanoTime()));
        return found;
    }

    /** Null if there is nothing at that path. */
    @Nullable UiAnswer get(UiCall call) {
        VardeAdmin admin = admin();
        return switch (call.route()) {
            case "capabilities" -> UiAnswer.json(new UiQueries.Capabilities(hasSchedules(),
                call.user().mayChange(), call.user().seesPayloads(), call.user().name()));
            case "health" -> UiAnswer.json(varde.health());
            case "diagnose" -> UiAnswer.json(admin.diagnose());
            case "history" -> history(admin.history(), call);
            case "topics" -> UiAnswer.json(topicSummaries());
            case "snapshots" -> UiAnswer.json(admin.cluster().queueSnapshots());
            case "index-stats" -> UiAnswer.json(admin.cluster().indexStats());
            case "concurrencies" -> UiAnswer.json(admin.cluster().concurrencies());
            case "rate-limits" -> UiAnswer.json(hasRateLimits() ? UiQueries.listRateLimits(dataSource) : List.of());
            case "nodes" -> UiAnswer.json(admin.cluster().nodes());
            case "schedules" -> UiAnswer.json(hasSchedules() ? UiQueries.listSchedules(dataSource) : List.of());
            case "batches" -> {
                String before = call.param("before");
                yield UiAnswer.json(admin.batches().list("true".equals(call.param("running")),
                    before == null ? null : Long.valueOf(before), call.limit(100)));
            }
            case "batches/*" -> found(admin.batches().get(call.id()).map(UiJson::write));
            case "tasks/*" -> call.name().equals("search") ? search(call) : found(admin.find(call.id())
                .map(task -> UiJson.taskDetail(task, UiQueries.loadTaskPayload(dataSource, call.id()), call.user().seesPayloads())));
            case "tasks/*/lineage" -> UiAnswer.json(admin.lineage(call.id(), call.limit(500)));
            case "tasks/*/explain" -> found(admin.explain(call.id()).map(UiJson::write));
            case "tasks/*/attempts" -> UiAnswer.json(admin.attemptErrors(call.id()));
            case "tasks/*/export" -> exportTask(admin, call);
            case "topics/*/preview" -> {
                VardeAdmin.SelectorScope scope =
                    VardeAdmin.SelectorScope.valueOf(call.param("scope", "dead_letter").toUpperCase(Locale.ROOT));
                TaskSelector tasks = selector(call, 20);
                long count = admin.count(scope, tasks);
                yield UiAnswer.ok(UiJson.preview(count, count > 0 ? admin.preview(scope, tasks) : List.of()));
            }
            case "topics/*/dead-letters/decode-check" -> decodeCheck(admin, call);
            case "topics/*/dead-letters/groups" -> UiAnswer.json(
                admin.topic(call.name()).deadLetterGroups(call.limit(100)));
            case "topics/*/dead-letters" -> {
                if (call.param("errorSignature") != null) {
                    List<UiJson.DeadLetterRow> rows = admin.query(VardeAdmin.SelectorScope.DEAD_LETTER, selector(call, 50), true)
                        .stream()
                        .map(t -> new UiJson.DeadLetterRow(t.taskId(), t.identifier(), t.failures(),
                            Objects.requireNonNullElse(t.completedAt(), t.createdAt()), t.lastError()))
                        .toList();
                    yield UiAnswer.json(rows);
                }
                yield UiAnswer.json(UiQueries.listDeadLetterSummaries(dataSource, call.name(), call.limit(50)));
            }
            case "topics/*/outcomes" -> outcomes(call);
            case "finished" -> finished(call);
            case "tasks" -> queued(admin, call);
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

    /** What was done by hand to a {@code task}, to a {@code topic}, or to anything. */
    private static UiAnswer history(AdminHistory history, UiCall call) {
        String task = call.param("task");
        String topic = call.param("topic");
        String page = call.param("before");
        Long before = page == null ? null : Long.valueOf(page);
        int limit = call.limit(50);
        return UiAnswer.json(task != null ? history.ofTask(Long.parseLong(task), before, limit)
            : topic != null ? history.ofTopic(topic, before, limit) : history.latest(before, limit));
    }

    private UiAnswer search(UiCall call) {
        String identifier = call.param("identifier");
        return identifier == null ? UiAnswer.error(400, "missing identifier")
            : UiAnswer.json(admin().searchByIdentifier(identifier, call.limit(50)));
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
        return UiAnswer.json(admin().topic(call.name()).outcomes(
            outcomesFrom(call.instant("from"), anchor, DEFAULT_OUTCOMES_WINDOW), Objects.requireNonNullElse(to, OPEN_END),
            outcome == null ? null : VardeAdmin.Outcome.valueOf(outcome.toUpperCase(Locale.ROOT)), before, call.limit(50)));
    }

    /** What finished last in all topics: dead letters however old they are, and the others of the last days. */
    private UiAnswer finished(UiCall call) {
        List<String> outcomes = List.of(call.param("outcome", DEAD_LETTER).toUpperCase(Locale.ROOT).split(",", -1));
        for (String outcome : outcomes) {
            if (!outcome.equals(DEAD_LETTER)) {
                VardeAdmin.Outcome.valueOf(outcome); // throws for one that does not exist
            }
        }
        Instant from = outcomes.contains(DEAD_LETTER) ? Instant.EPOCH : Instant.now().minus(DEFAULT_OUTCOMES_WINDOW);
        return UiAnswer.json(UiQueries.listLatestFinished(dataSource, outcomes, from, call.limit(50)));
    }

    /** The oldest tasks in the queue, of all topics that have any. One request reads the topics in turn, on one connection. */
    private UiAnswer queued(VardeAdmin admin, UiCall call) {
        String name = call.param("state");
        VardeAdmin.QueueState state = name == null ? null : VardeAdmin.QueueState.valueOf(name.toUpperCase(Locale.ROOT));
        int limit = call.limit(50);
        return UiAnswer.ok(UiJson.queuedTasks(topicSummaries().stream()
            .filter(topic -> inState(topic, state) > 0)
            .flatMap(topic -> admin.topic(topic.name()).queuedTasks(state, 0L, limit).stream())
            .sorted(Comparator.comparingLong(VardeAdmin.QueuedTask::taskId))
            .limit(limit)
            .toList()));
    }

    private static long inState(UiJson.TopicRow topic, VardeAdmin.@Nullable QueueState state) {
        return switch (state) {
            case null -> topic.ready() + topic.active() + topic.scheduled() + topic.suspended();
            case READY -> topic.ready();
            case ACTIVE -> topic.active();
            case SCHEDULED -> topic.scheduled();
            case SUSPENDED -> topic.suspended();
        };
    }

    /** Where a scan of outcomes that reads back from {@code anchor} ends. */
    static Instant outcomesFrom(@Nullable Instant asked, Instant anchor, Duration defaultWindow) {
        if (asked == null) {
            return anchor.minus(defaultWindow);
        }
        Instant earliest = anchor.minus(MAX_OUTCOMES_WINDOW);
        return asked.isBefore(earliest) ? earliest : asked;
    }

    /**
     * Null if there is no such action. Only called for a user who may change things. A bulk action changes at most 500
     * tasks for each request; the dashboard repeats it until none is left.
     */
    @Nullable UiAnswer post(UiCall call) {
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
            case "topics/*/dead-letters/discard" ->
                UiAnswer.done("discarded", admin.tasks(selector(call, 500)).discard(call.reason(), by));
            case "topics/*/tasks/cancel" -> UiAnswer.done("cancelled", admin.tasks(selector(call, 500)).cancel());
            case "topics/*/tasks/suspend" -> UiAnswer.done("suspended", admin.tasks(selector(call, 500)).suspend(call.reason()));
            case "topics/*/tasks/resume" -> UiAnswer.done("resumed", admin.tasks(selector(call, 500)).resume());
            case "topics/*/pause" -> UiAnswer.done("paused", admin.topic(call.name()).pause(call.reason(), by));
            case "topics/*/resume" -> UiAnswer.done("resumed", admin.topic(call.name()).resume());
            case "topics/*/delete" -> deleteTopic(admin, call.name());
            case "topics/*/concurrency" -> setConcurrency(admin, call);
            case "topics/*/concurrency/clear" -> UiAnswer.done("cleared", admin.topic(call.name()).clearConcurrency());
            case "topics/*/rate-limit" -> setRateLimit(call);
            case "topics/*/rate-limit/clear" -> hasRateLimits()
                ? UiAnswer.done("cleared", UiQueries.clearRateLimit(dataSource, varde, call.name()))
                : UiAnswer.error(404, "rate_limits_unavailable");
            case "schedules/*/pause" -> UiAnswer.done("paused", UiQueries.setSchedulePaused(dataSource, call.name(), true));
            case "schedules/*/resume" -> UiAnswer.done("resumed", UiQueries.setSchedulePaused(dataSource, call.name(), false));
            case "schedules/*/run-now" -> UiAnswer.done("fired", UiQueries.runScheduleNow(dataSource, varde, call.name()));
            default -> null;
        };
    }

    private static UiAnswer setConcurrency(VardeAdmin admin, UiCall call) {
        VardeAdmin.ConcurrencyOverride.Spec spec = VardeAdmin.ConcurrencyOverride.Spec.builder()
            .perNode(optionalInt(call, "perNode"))
            .globalMax(optionalInt(call, "globalMax"))
            .batchSize(optionalInt(call, "batchSize"))
            .build();
        return UiAnswer.json(admin.topic(call.name()).setConcurrency(spec));
    }

    private static @Nullable Integer optionalInt(UiCall call, String name) {
        String raw = call.param(name);
        if (raw == null || raw.isBlank()) {
            return null;
        }
        return Integer.parseInt(raw.strip());
    }

    /** Exports a self-contained repro bundle for one task, for users permitted to see payloads. */
    private static UiAnswer exportTask(VardeAdmin admin, UiCall call) {
        if (!call.user().seesPayloads()) {
            return UiAnswer.error(403, "forbidden");
        }
        ExportOptions.Builder opts = ExportOptions.builder();
        if ("true".equals(call.param("omitPayload"))) {
            opts.omitPayload();
        }
        if ("true".equals(call.param("redactAllHeaders"))) {
            opts.redactAllHeaders();
        }
        String redactHeaders = call.param("redactHeaders");
        if (redactHeaders != null) {
            for (String header : redactHeaders.split(",", -1)) {
                String trimmed = header.strip();
                if (!trimmed.isEmpty()) {
                    opts.redactHeader(trimmed);
                }
            }
        }
        if ("true".equals(call.param("omitOnce"))) {
            opts.omitOnceResults();
        }
        if ("true".equals(call.param("omitSignals"))) {
            opts.omitSignals();
        }
        if ("true".equals(call.param("omitTraces"))) {
            opts.omitErrorTraces();
        }
        return found(admin.exportTask(call.id(), opts.build()).map(TaskExport::toJson));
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
                "nextRunAt", result.nextRunAt()
            )));
        } catch (IllegalArgumentException e) {
            return UiAnswer.error(400, Objects.requireNonNullElse(e.getMessage(), "bad_request"));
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
        return VardeAdmin.ReviveOptions.atRate(rate, burst).withStartAt(startAt);
    }

    private static UiAnswer deleteTopic(VardeAdmin admin, String topic) {
        try {
            return found(admin.topic(topic).delete().map(deleted ->
                UiJson.write(new UiJson.DeletedTopicDto(true, deleted.deadLetters(), deleted.outcomes()))));
        } catch (VardeAdmin.TopicInUseException e) {
            return UiAnswer.error(409, Objects.requireNonNullElse(e.getMessage(), "topic_in_use"));
        }
    }

    private UiAnswer setRateLimit(UiCall call) {
        if (!hasRateLimits()) {
            return UiAnswer.error(404, "rate_limits_unavailable");
        }
        String permits = call.param("permits");
        String perMs = call.param("perMs");
        if (permits == null || perMs == null) {
            return UiAnswer.error(400, "missing permits or perMs");
        }
        return UiAnswer.json(UiQueries.setRateLimit(dataSource, varde, call.name(),
            Integer.parseInt(permits), Long.parseLong(perMs), Integer.parseInt(call.param("burst", permits)), call.user().name()));
    }

    private static TaskSelector selector(UiCall call, int defaultLimit) {
        TaskSelector.Builder b = TaskSelector.builder(call.name()).limit(call.limit(defaultLimit));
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
