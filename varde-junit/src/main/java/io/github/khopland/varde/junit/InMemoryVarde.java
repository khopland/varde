package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Predicate;

import io.github.khopland.varde.BatchDraft;
import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.BatchResult;
import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeAdmin.Outcome;
import io.github.khopland.varde.VardeHealth;

import org.jspecify.annotations.Nullable;

/**
 * A {@link Varde} that keeps its queue in memory and runs handlers on the calling thread, on a clock the
 * test moves: for testing a topology of topics ({@code ORDERS -> PAYMENTS -> SHIPMENTS}) in milliseconds,
 * with no database.
 *
 * <pre>{@code
 * InMemoryVarde varde = InMemoryVarde.builder()
 *     .topic(ORDERS, options, orders::handle)        // handlers may task.push(...) to the next topic
 *     .topic(PAYMENTS, singular, payments::handle)
 *     .producerTopic(SHIPMENTS)                       // pushed to, not processed here
 *     .build();
 *
 * varde.push(TaskDraft.of(ORDERS, "order-1", order));
 * varde.drain();                                      // runs everything, jumping the clock past delays and backoffs
 *
 * varde.assertSucceeded(PAYMENTS, "order-1");
 * assertThat(varde.pushedIdentifiers(SHIPMENTS)).containsExactly("order-1");
 * }</pre>
 *
 * <p>It follows the queue rules Postgres enforces: priority then id order; {@link Insertion#COALESCE} merging
 * into a never-claimed task (keeping its payload, taking the highest priority, the earliest run time and the
 * newest TTL); {@code dedupKey} returning the queued task; {@link Ordering#SINGULAR} running one task per
 * identifier at a time, holding later tasks behind one that is waiting to retry (and behind a dead letter with
 * {@code blockLaneOnDeadLetter}); TTL expiry; and every {@link Decision}, with the topic's {@link RetryPolicy}
 * (attempts, budget, backoff, classification) applied as the engine applies it. Children pushed with
 * {@link Task#push} are enqueued only when their parent succeeds, with {@code parentId}/{@code rootId} set.
 *
 * <p>What it does not do, so use {@link VardeExtension} for these:
 * <ul>
 *   <li>Transactions: {@link Task#onCommit} hooks are not run (they are counted in
 *       {@link #skippedCommitHooks()}), and {@link #on(Connection)} pushes are never rolled back.</li>
 *   <li>Concurrency: tasks run one after another on the thread that calls {@link #drain()} or
 *       {@link #runReady()}, so {@code concurrency} only sets how many tasks one claim takes.</li>
 *   <li>Fan-in batches ({@link #pushBatch}), {@code TopicExtension}s, observers, retry jitter (backoff is
 *       exact), deadlines and most of {@link #admin()} (the supported methods are listed there).</li>
 * </ul>
 *
 * <p>Payloads are passed by reference unless a codec is found for their type ({@code String}, {@code byte[]},
 * or anything {@link Builder#codecs} resolves), in which case they are encoded on push and decoded on claim,
 * as in production. The instance is thread-safe, but meant to be driven from the test thread.
 */
public final class InMemoryVarde implements Varde {

    /** Where the clock starts unless {@link Builder#startAt} says otherwise. */
    public static final Instant DEFAULT_START = Instant.parse("2030-01-01T00:00:00Z");

    private static final String UNSUPPORTED = " is not supported by InMemoryVarde; test it with VardeExtension";
    private static final Comparator<Row> CLAIM_ORDER =
        Comparator.comparingInt((Row r) -> -r.priority).thenComparingLong(r -> r.id);

    private final Map<String, Topic<?>> topics;
    private final Map<String, TopicRef<?>> knownTopics = new LinkedHashMap<>();
    private final PayloadCodecs codecs;
    private final int maxExecutions;
    private final TreeMap<Long, Row> queue = new TreeMap<>();
    private final TreeMap<Long, Dead> dead = new TreeMap<>();
    private final TreeMap<Long, Done> done = new TreeMap<>();
    private final List<Captured> captured = new ArrayList<>();
    private final Set<String> paused = new HashSet<>();
    private final Admin admin = new Admin();
    private Instant now;
    private long nextId = 1;
    private int skippedCommitHooks;
    private boolean started;
    private boolean closed;

    private InMemoryVarde(Builder builder) {
        this.topics = Collections.unmodifiableMap(new LinkedHashMap<>(builder.topics));
        List<PayloadCodecs> resolvers = new ArrayList<>(builder.codecs);
        resolvers.add(PayloadCodecs.builtIn());
        this.codecs = PayloadCodecs.chain(resolvers);
        this.maxExecutions = builder.maxExecutions;
        this.now = builder.start;
        for (Topic<?> topic : topics.values()) {
            knownTopics.put(topic.ref.name(), topic.ref);
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    // -- clock ----------------------------------------------------------------------------------

    /** The current time on this instance's clock. */
    public synchronized Instant now() {
        return now;
    }

    /** This instance's clock, for handlers and test code that should share it. */
    public InstantSource clock() {
        return this::now;
    }

    /**
     * Moves the clock forward and expires tasks whose TTL passed. Tasks that became due are not run until
     * {@link #runReady()} or {@link #drain()}.
     */
    public synchronized void advanceClock(Duration delta) {
        Objects.requireNonNull(delta, "delta");
        if (delta.isNegative()) {
            throw new IllegalArgumentException("delta must be >= 0");
        }
        now = now.plus(delta);
        expireDue();
    }

    // -- running --------------------------------------------------------------------------------

    /**
     * Runs every task that is due now, on every processed topic, until none is left; does not move the
     * clock. Returns how many task executions ran.
     */
    public synchronized int runReady() {
        return run(_ -> true, false);
    }

    /**
     * Runs every processed topic until nothing runnable is left, moving the clock to the next delayed or
     * retrying task whenever nothing is due. Dead letters, paused topics and tasks held behind a dead letter
     * stay as they are.
     *
     * @throws AssertionError after {@link Builder#maxExecutions} executions (a retry loop that never ends)
     */
    public synchronized void drain() {
        run(_ -> true, true);
    }

    /**
     * Like {@link #drain()} for {@code topic} only; tasks it pushes to other topics wait there. Returns the
     * topic's stats afterwards.
     */
    public synchronized VardeAdmin.TopicStats drain(TopicRef<?> topic) {
        String name = Objects.requireNonNull(topic, "topic").name();
        requireWorker(name);
        run(name::equals, true);
        return admin.stats(name);
    }

    /**
     * Claims once on {@code topic}, as one worker would, and runs what it got: up to {@code batchSize} tasks
     * for a batch handler, {@code min(batchSize, concurrency)} for a task handler. Returns how many ran.
     */
    public synchronized int runNext(TopicRef<?> topic) {
        String name = Objects.requireNonNull(topic, "topic").name();
        return runOnce(requireWorker(name));
    }

    private int run(Predicate<String> which, boolean moveClock) {
        int executions = 0;
        while (true) {
            boolean ran = false;
            for (Topic<?> topic : topics.values()) {
                if (!topic.hasWorker() || !which.test(topic.ref.name())) {
                    continue;
                }
                int n = runOnce(topic);
                if (n > 0) {
                    ran = true;
                    executions += n;
                    if (executions > maxExecutions) {
                        throw new AssertionError("InMemoryVarde ran " + executions + " task executions without settling"
                            + " (a task that retries forever?); raise Builder.maxExecutions if that many is expected");
                    }
                }
            }
            if (ran) {
                continue;
            }
            if (!moveClock) {
                return executions;
            }
            Instant next = null;
            for (Row row : queue.values()) {
                Topic<?> topic = topics.get(row.topic);
                if (row.active || topic == null || !topic.hasWorker() || paused.contains(row.topic)
                    || !which.test(row.topic) || !row.runAt.isAfter(now)) {
                    continue;
                }
                if (next == null || row.runAt.isBefore(next)) {
                    next = row.runAt;
                }
            }
            if (next == null) {
                return executions;
            }
            now = next;
            expireDue();
        }
    }

    private Topic<?> requireWorker(String name) {
        Topic<?> topic = topics.get(name);
        if (topic == null || !topic.hasWorker()) {
            throw new IllegalArgumentException("Topic '" + name + "' has no handler on this InMemoryVarde");
        }
        return topic;
    }

    private <T> int runOnce(Topic<T> topic) {
        List<Row> claimed = claim(topic);
        if (claimed.isEmpty()) {
            return 0;
        }
        List<Handle<T>> handles = new ArrayList<>(claimed.size());
        Map<Long, Decision> decisions = new LinkedHashMap<>();
        for (Row row : claimed) {
            row.active = true;
            row.claims++;
            try {
                handles.add(new Handle<>(topic, row, topic.decode(row, codecs)));
            } catch (RuntimeException e) {
                decisions.put(row.id, Decision.deadLetter(e));
            }
        }
        if (!handles.isEmpty()) {
            if (topic.single != null) {
                for (Handle<T> handle : handles) {
                    decisions.put(handle.id(), handleOne(topic, topic.single, handle));
                }
            } else {
                decisions.putAll(handleBatch(topic, Objects.requireNonNull(topic.batch), handles));
            }
        }
        for (Row row : claimed) {
            Decision decision = Objects.requireNonNull(decisions.get(row.id));
            Handle<T> handle = null;
            for (Handle<T> h : handles) {
                if (h.id() == row.id) {
                    handle = h;
                }
            }
            apply(topic, row, decision, handle);
        }
        return claimed.size();
    }

    private <T> Decision handleOne(Topic<T> topic, TaskHandler<T> handler, Handle<T> handle) {
        Decision decision;
        try {
            decision = Objects.requireNonNull(handler.handle(handle), "handler returned null Decision");
        } catch (VirtualMachineError e) {
            throw e;
        } catch (Throwable t) {
            decision = topic.classifyFailure(t);
        }
        return topic.classifyDecision(decision);
    }

    private <T> Map<Long, Decision> handleBatch(Topic<T> topic, BatchHandler<T> handler, List<Handle<T>> handles) {
        Map<Long, Decision> out = new LinkedHashMap<>();
        List<Task<T>> tasks = Collections.unmodifiableList(new ArrayList<>(handles));
        try {
            Map<Long, Decision> returned = handler.handle(tasks);
            for (Handle<T> h : handles) {
                Decision d = returned == null ? null : returned.get(h.id());
                out.put(h.id(), topic.classifyDecision(d != null ? d : Decision.success()));
            }
        } catch (VirtualMachineError e) {
            throw e;
        } catch (Throwable t) {
            for (Handle<T> h : handles) {
                out.put(h.id(), topic.classifyFailure(t));
            }
        }
        return out;
    }

    private List<Row> claim(Topic<?> topic) {
        expireDue();
        String name = topic.ref.name();
        if (paused.contains(name)) {
            return List.of();
        }
        List<Row> ready = new ArrayList<>();
        for (Row row : queue.values()) {
            if (row.topic.equals(name) && !row.active && !row.runAt.isAfter(now)) {
                ready.add(row);
            }
        }
        ready.sort(CLAIM_ORDER);
        int limit = topic.claimLimit();
        if (topic.options.ordering() == Ordering.FIFO) {
            return List.copyOf(ready.subList(0, Math.min(limit, ready.size())));
        }
        List<Row> picked = new ArrayList<>();
        Set<String> lanes = new HashSet<>();
        for (Row q : ready) {
            if (picked.size() >= limit) {
                break;
            }
            if (lanes.contains(q.identifier) || singularBlocked(topic, q)) {
                continue;
            }
            lanes.add(q.identifier);
            picked.add(q);
        }
        return picked;
    }

    /** A SINGULAR task waits while its lane has a running task, an earlier task waiting to retry, or (optionally) a dead letter. */
    private boolean singularBlocked(Topic<?> topic, Row q) {
        for (Row o : queue.values()) {
            if (o == q || !o.topic.equals(q.topic) || !o.identifier.equals(q.identifier)) {
                continue;
            }
            if (o.active) {
                return true;
            }
            if (o.runAt.isAfter(now) && o.claims > 0 && CLAIM_ORDER.compare(o, q) < 0) {
                return true;
            }
        }
        if (topic.options.blockLaneOnDeadLetter()) {
            for (Dead d : dead.values()) {
                if (d.row.topic.equals(q.topic) && d.row.identifier.equals(q.identifier)) {
                    return true;
                }
            }
        }
        return false;
    }

    private <T> void apply(Topic<T> topic, Row row, Decision decision, @Nullable Handle<T> handle) {
        switch (decision) {
            case Decision.Success _ -> {
                finish(row, Outcome.SUCCEEDED, null);
                if (handle != null) {
                    skippedCommitHooks += handle.hooks;
                    Long root = row.rootId != null ? row.rootId : row.id;
                    for (List<? extends TaskDraft<?>> group : handle.staged) {
                        pushGroup(group, row.id, root);
                    }
                }
            }
            case Decision.Filtered f -> finish(row, Outcome.FILTERED, f.reason());
            case Decision.Cancelled _ -> finish(row, Outcome.CANCELLED, null);
            case Decision.Later l -> {
                row.active = false;
                row.runAt = now.plus(l.delay());
            }
            case Decision.Retry r -> fail(topic, row, r.counted() ? RetryPolicy.FailureKind.COUNTED
                : RetryPolicy.FailureKind.NOT_COUNTED, r.retryAfter(), formatError(r.cause()));
            case Decision.DeadLetter d -> fail(topic, row, RetryPolicy.FailureKind.DEAD_LETTER, null, formatError(d.cause()));
        }
    }

    private void fail(Topic<?> topic, Row row, RetryPolicy.FailureKind kind, @Nullable Duration retryAfter, String error) {
        RetryPolicy policy = topic.options.retryPolicy();
        boolean counted = kind != RetryPolicy.FailureKind.NOT_COUNTED;
        int failures = counted ? row.failures + 1 : row.failures;
        Instant firstFailedAt = row.firstFailedAt;
        if (counted && firstFailedAt == null) {
            firstFailedAt = now;
        }
        Duration budget = policy.budget();
        boolean overBudget = budget != null && firstFailedAt != null && !now.isBefore(firstFailedAt.plus(budget));
        boolean isDead = kind == RetryPolicy.FailureKind.DEAD_LETTER
            || (kind == RetryPolicy.FailureKind.COUNTED && (failures >= policy.maxAttempts() || overBudget));
        if (isDead) {
            queue.remove(row.id);
            row.active = false;
            row.failures = failures;
            row.lastError = error;
            dead.put(row.id, new Dead(row, now));
            return;
        }
        Duration delay = retryAfter != null ? retryAfter : backoff(policy, failures);
        row.active = false;
        row.failures = failures;
        row.firstFailedAt = firstFailedAt;
        row.lastError = error;
        row.runAt = now.plus(delay);
    }

    /** The policy's exponential backoff for the {@code failures}-th failure, without jitter. */
    static Duration backoff(RetryPolicy policy, int failures) {
        double initial = policy.initialDelay().toNanos();
        double max = policy.maxDelay().toNanos();
        int exponent = Math.min(60, Math.max(0, failures - 1));
        double raw = policy.multiplier() <= 1.0 ? initial : initial * Math.pow(policy.multiplier(), exponent);
        return Duration.ofNanos((long) Math.max(0, Math.min(max, raw)));
    }

    private void finish(Row row, Outcome outcome, @Nullable String lastError) {
        queue.remove(row.id);
        row.active = false;
        done.put(row.id, new Done(row, outcome, now, lastError));
    }

    private void expireDue() {
        for (Row row : List.copyOf(queue.values())) {
            if (!row.active && row.expiresAt != null && !row.expiresAt.isAfter(now)) {
                finish(row, Outcome.EXPIRED, null);
            }
        }
    }

    private static String formatError(Throwable t) {
        String message = t.getMessage();
        return t.getClass().getName() + (message != null ? ": " + message : "");
    }

    // -- pushing --------------------------------------------------------------------------------

    @Override
    public synchronized <T> PushResult push(TaskDraft<T> draft) {
        return pushGroup(List.of(Objects.requireNonNull(draft, "draft")), null, null).getFirst();
    }

    @Override
    public synchronized <T> List<PushResult> pushAll(List<TaskDraft<T>> drafts) {
        Objects.requireNonNull(drafts, "drafts");
        if (drafts.isEmpty()) {
            return List.of();
        }
        return pushGroup(drafts, null, null);
    }

    @Override
    public BatchResult pushBatch(BatchDraft batch) {
        throw new UnsupportedOperationException("pushBatch" + UNSUPPORTED);
    }

    @Override
    public synchronized int cancelPending(TopicRef<?> topic, String identifier) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(identifier, "identifier");
        int cancelled = 0;
        for (Row row : List.copyOf(queue.values())) {
            if (row.topic.equals(topic.name()) && row.identifier.equals(identifier) && row.claims == 0 && !row.active) {
                finish(row, Outcome.CANCELLED, null);
                cancelled++;
            }
        }
        return cancelled;
    }

    /** Pushes go straight to the in-memory queue; the connection is not used, and nothing is rolled back. */
    @Override
    public Pusher on(Connection connection) {
        Objects.requireNonNull(connection, "connection");
        return new Pusher() {
            @Override
            public <T> PushResult push(TaskDraft<T> draft) {
                return InMemoryVarde.this.push(draft);
            }

            @Override
            public <T> List<PushResult> pushAll(List<TaskDraft<T>> drafts) {
                return InMemoryVarde.this.pushAll(drafts);
            }

            @Override
            public BatchResult pushBatch(BatchDraft batch) {
                return InMemoryVarde.this.pushBatch(batch);
            }

            @Override
            public int cancelPending(TopicRef<?> topic, String identifier) {
                return InMemoryVarde.this.cancelPending(topic, identifier);
            }

            @Override
            public void afterCommit() {}
        };
    }

    /** One {@code pushAll}: same topic; COALESCE drafts for one identifier collapse, the latest payload winning. */
    private List<PushResult> pushGroup(List<? extends TaskDraft<?>> drafts, @Nullable Long parentId, @Nullable Long rootId) {
        TopicRef<?> ref = drafts.getFirst().topic();
        for (TaskDraft<?> draft : drafts) {
            if (!draft.topic().name().equals(ref.name())) {
                throw new IllegalArgumentException("pushAll requires all drafts to target the same topic");
            }
        }
        knownTopics.putIfAbsent(ref.name(), ref);
        List<PushResult> results = new ArrayList<>(drafts.size());
        for (TaskDraft<?> draft : drafts) {
            results.add(pushOne(draft, parentId, rootId));
            captured.add(new Captured(ref.name(), draft));
        }
        return List.copyOf(results);
    }

    private PushResult pushOne(TaskDraft<?> draft, @Nullable Long parentId, @Nullable Long rootId) {
        String topic = draft.topic().name();
        Instant runAt = draft.runAt() != null ? draft.runAt()
            : draft.delay() != null ? now.plus(draft.delay()) : now;
        Instant expiresAt = draft.ttl() != null ? now.plus(draft.ttl()) : null;

        String dedupKey = draft.dedupKey();
        if (dedupKey != null) {
            for (Row row : queue.values()) {
                if (row.topic.equals(topic) && dedupKey.equals(row.dedupKey)) {
                    return new PushResult(row.id, PushResult.Status.DEDUPLICATED);
                }
            }
        } else if (draft.insertion() == Insertion.COALESCE) {
            for (Row row : queue.values()) {
                if (row.topic.equals(topic) && row.identifier.equals(draft.identifier()) && row.coalescable
                    && row.claims == 0 && !row.active) {
                    // As in Postgres: highest priority, earliest run time, and the newest payload, headers and TTL
                    row.priority = Math.max(row.priority, draft.priority());
                    row.runAt = runAt.isBefore(row.runAt) ? runAt : row.runAt;
                    row.expiresAt = expiresAt;
                    row.headers = Map.copyOf(draft.headers());
                    if (parentId != null) {
                        row.parentId = parentId;
                        row.rootId = rootId;
                    }
                    encodeInto(row, draft);
                    return new PushResult(row.id, PushResult.Status.COALESCED);
                }
            }
        }
        Row row = new Row(nextId++, topic, draft.identifier(), now);
        row.priority = draft.priority();
        row.runAt = runAt;
        row.expiresAt = expiresAt;
        row.coalescable = dedupKey == null && draft.insertion() == Insertion.COALESCE;
        row.dedupKey = dedupKey;
        row.headers = Map.copyOf(draft.headers());
        row.parentId = parentId;
        row.rootId = rootId;
        encodeInto(row, draft);
        queue.put(row.id, row);
        return new PushResult(row.id, PushResult.Status.ENQUEUED);
    }

    @SuppressWarnings("unchecked")
    private void encodeInto(Row row, TaskDraft<?> draft) {
        PayloadCodec<Object> codec = (PayloadCodec<Object>) codecs.codecFor(draft.topic().payloadType());
        Object payload = draft.payload();
        if (codec == null) {
            row.encoded = false;
            row.contentType = "object";
            row.payload = payload;
        } else {
            row.encoded = true;
            row.contentType = codec.contentType();
            row.payload = payload != null ? codec.encode(payload) : null;
        }
    }

    // -- inspection & assertions ----------------------------------------------------------------

    /** Every draft pushed to {@code topic} (by the test or by handlers that succeeded), in push order. */
    @SuppressWarnings("unchecked")
    public synchronized <T> List<TaskDraft<T>> pushed(TopicRef<T> topic) {
        List<TaskDraft<T>> out = new ArrayList<>();
        for (Captured c : captured) {
            if (c.topic.equals(topic.name())) {
                out.add((TaskDraft<T>) c.draft);
            }
        }
        return out;
    }

    /** Identifiers of {@link #pushed} drafts, in push order. */
    public synchronized List<String> pushedIdentifiers(TopicRef<?> topic) {
        List<String> out = new ArrayList<>();
        for (Captured c : captured) {
            if (c.topic.equals(topic.name())) {
                out.add(c.draft.identifier());
            }
        }
        return out;
    }

    /** Payloads of {@link #pushed} drafts, in push order. */
    public synchronized <T> List<@Nullable T> pushedPayloads(TopicRef<T> topic) {
        List<@Nullable T> out = new ArrayList<>();
        for (TaskDraft<T> d : pushed(topic)) {
            out.add(d.payload());
        }
        return out;
    }

    /** Asserts that exactly {@code expectedCount} drafts were pushed to {@code topic}. */
    public void assertPushed(TopicRef<?> topic, int expectedCount) {
        List<String> idents = pushedIdentifiers(topic);
        if (idents.size() != expectedCount) {
            throw new AssertionError("Expected " + expectedCount + " push(es) to '" + topic.name()
                + "', but got " + idents.size() + (idents.isEmpty() ? "" : " (identifiers: " + idents + ")"));
        }
    }

    /** Asserts that nothing was pushed to {@code topic}. */
    public void assertNothingPushed(TopicRef<?> topic) {
        assertPushed(topic, 0);
    }

    /** Forgets the drafts {@link #pushed} reports; the queue is unchanged. */
    public synchronized void clearCaptured() {
        captured.clear();
    }

    /**
     * The latest task {@code identifier} on {@code topic}, with its state: {@code ready}, {@code active},
     * {@code scheduled}, {@code dead_letter}, {@code succeeded}, {@code cancelled}, {@code expired},
     * {@code discarded} or {@code filtered}.
     */
    public synchronized Optional<VardeAdmin.TaskSummary> findTask(TopicRef<?> topic, String identifier) {
        for (VardeAdmin.TaskSummary t : admin.searchByIdentifier(identifier, Integer.MAX_VALUE)) {
            if (t.topic().equals(topic.name())) {
                return Optional.of(t);
            }
        }
        return Optional.empty();
    }

    /** Like {@link #findTask} but fails when there is no such task. */
    public VardeAdmin.TaskSummary task(TopicRef<?> topic, String identifier) {
        return findTask(topic, identifier).orElseThrow(() -> new AssertionError(
            "No task '" + identifier + "' on topic '" + topic.name() + "'"));
    }

    public VardeAdmin.TaskSummary assertSucceeded(TopicRef<?> topic, String identifier) {
        return assertState(topic, identifier, "succeeded");
    }

    public VardeAdmin.TaskSummary assertDeadLettered(TopicRef<?> topic, String identifier) {
        return assertState(topic, identifier, "dead_letter");
    }

    /** Asserts the task was dead-lettered with a last error ({@code ExceptionClass: message}) matching {@code error}. */
    public VardeAdmin.TaskSummary assertDeadLettered(TopicRef<?> topic, String identifier, Predicate<String> error) {
        VardeAdmin.TaskSummary t = assertDeadLettered(topic, identifier);
        if (t.lastError() == null || !error.test(t.lastError())) {
            throw new AssertionError("Task '" + identifier + "' on '" + topic.name()
                + "' was dead-lettered, but its error did not match: " + t.lastError());
        }
        return t;
    }

    public VardeAdmin.TaskSummary assertFiltered(TopicRef<?> topic, String identifier) {
        return assertState(topic, identifier, "filtered");
    }

    public VardeAdmin.TaskSummary assertFiltered(TopicRef<?> topic, String identifier, String reason) {
        VardeAdmin.TaskSummary t = assertFiltered(topic, identifier);
        if (!reason.equals(t.lastError())) {
            throw new AssertionError("Task '" + identifier + "' on '" + topic.name()
                + "' was filtered with reason '" + t.lastError() + "', expected '" + reason + "'");
        }
        return t;
    }

    public VardeAdmin.TaskSummary assertCancelled(TopicRef<?> topic, String identifier) {
        return assertState(topic, identifier, "cancelled");
    }

    public VardeAdmin.TaskSummary assertExpired(TopicRef<?> topic, String identifier) {
        return assertState(topic, identifier, "expired");
    }

    private VardeAdmin.TaskSummary assertState(TopicRef<?> topic, String identifier, String expected) {
        VardeAdmin.TaskSummary t = task(topic, identifier);
        if (!expected.equals(t.state())) {
            throw new AssertionError("Expected task '" + identifier + "' on '" + topic.name() + "' to be " + expected
                + " but it is " + t.state() + " (failures=" + t.failures() + ", claims=" + t.claims()
                + (t.lastError() != null ? ", lastError=" + t.lastError() : "") + ")");
        }
        return t;
    }

    /** Asserts that no topic has dead letters, listing them if any do. */
    public synchronized void assertNoDeadLetters() {
        if (!dead.isEmpty()) {
            List<String> found = new ArrayList<>();
            for (Dead d : dead.values()) {
                found.add(d.row.topic + "/" + d.row.identifier + " (" + d.row.lastError + ")");
            }
            throw new AssertionError("Expected no dead letters, but found: " + found);
        }
    }

    /** Asserts that {@code topic} has no dead letters. */
    public synchronized void assertNoDeadLetters(TopicRef<?> topic) {
        List<String> found = new ArrayList<>();
        for (Dead d : dead.values()) {
            if (d.row.topic.equals(topic.name())) {
                found.add(d.row.topic + "/" + d.row.identifier + " (" + d.row.lastError + ")");
            }
        }
        if (!found.isEmpty()) {
            throw new AssertionError("Expected no dead letters on '" + topic.name() + "', but found: " + found);
        }
    }

    /** The task {@code rootTaskId} and every task pushed from it, directly or further down, in id order. */
    public synchronized List<VardeAdmin.TaskSummary> lineage(long rootTaskId) {
        List<VardeAdmin.TaskSummary> out = new ArrayList<>();
        TreeMap<Long, VardeAdmin.TaskSummary> all = new TreeMap<>();
        for (Row r : queue.values()) {
            all.put(r.id, admin.summary(r));
        }
        for (Dead d : dead.values()) {
            all.put(d.row.id, admin.summary(d));
        }
        for (Done d : done.values()) {
            all.put(d.row.id, admin.summary(d));
        }
        for (VardeAdmin.TaskSummary t : all.values()) {
            if (t.taskId() == rootTaskId || Objects.equals(t.rootId(), rootTaskId)) {
                out.add(t);
            }
        }
        return out;
    }

    /** How many {@link Task#onCommit} hooks succeeded tasks registered; they are not run in memory. */
    public synchronized int skippedCommitHooks() {
        return skippedCommitHooks;
    }

    /** Forgets every task, dead letter, outcome, pushed draft and pause, and resets the clock to {@code start}. */
    public synchronized void reset(Instant start) {
        queue.clear();
        dead.clear();
        done.clear();
        captured.clear();
        paused.clear();
        skippedCommitHooks = 0;
        now = Objects.requireNonNull(start, "start");
    }

    // -- lifecycle ------------------------------------------------------------------------------

    @Override
    public synchronized void start() {
        if (closed) {
            throw new IllegalStateException("InMemoryVarde is closed");
        }
        started = true;
    }

    @Override
    public synchronized boolean isRunning() {
        return started && !closed;
    }

    @Override
    public boolean isHealthy() {
        return isRunning();
    }

    @Override
    public synchronized VardeHealth health() {
        boolean running = isRunning();
        return new VardeHealth(running ? VardeHealth.Status.UP : VardeHealth.Status.DOWN, 1L, running, false, true,
            now, List.of(), List.of());
    }

    @Override
    public VardeAdmin admin() {
        return admin;
    }

    @Override
    public String schema() {
        return "varde";
    }

    @Override
    public synchronized void close() {
        closed = true;
    }

    // -- model ----------------------------------------------------------------------------------

    private static final class Row {
        final long id;
        final String topic;
        final String identifier;
        final Instant createdAt;
        @Nullable Object payload;
        boolean encoded;
        String contentType = "object";
        Map<String, String> headers = Map.of();
        int priority;
        Instant runAt;
        @Nullable Instant expiresAt;
        boolean coalescable;
        @Nullable String dedupKey;
        int claims;
        int failures;
        @Nullable Instant firstFailedAt;
        @Nullable Long parentId;
        @Nullable Long rootId;
        boolean active;
        @Nullable String lastError;
        @Nullable Integer progress;
        @Nullable String progressMessage;

        Row(long id, String topic, String identifier, Instant createdAt) {
            this.id = id;
            this.topic = topic;
            this.identifier = identifier;
            this.createdAt = createdAt;
            this.runAt = createdAt;
        }
    }

    private record Dead(Row row, Instant deadAt) {}

    private record Done(Row row, Outcome outcome, Instant completedAt, @Nullable String lastError) {}

    private record Captured(String topic, TaskDraft<?> draft) {}

    private static final class Topic<T> {
        final TopicRef<T> ref;
        final TopicOptions options;
        final @Nullable TaskHandler<T> single;
        final @Nullable BatchHandler<T> batch;

        Topic(TopicRef<T> ref, TopicOptions options, @Nullable TaskHandler<T> single, @Nullable BatchHandler<T> batch) {
            this.ref = ref;
            this.options = options;
            this.single = single;
            this.batch = batch;
        }

        boolean hasWorker() {
            return single != null || batch != null;
        }

        int claimLimit() {
            return batch != null ? options.batchSize() : Math.min(options.batchSize(), options.concurrency());
        }

        @SuppressWarnings("unchecked")
        @Nullable T decode(Row row, PayloadCodecs codecs) {
            if (!row.encoded) {
                return (T) row.payload;
            }
            if (row.payload == null) {
                return null;
            }
            PayloadCodec<T> codec = (PayloadCodec<T>) Objects.requireNonNull(codecs.codecFor(ref.payloadType()));
            return codec.decode((byte[]) row.payload);
        }

        Decision classifyFailure(Throwable cause) {
            return switch (options.retryPolicy().classify(cause)) {
                case DEAD_LETTER -> Decision.deadLetter(cause);
                case NOT_COUNTED -> Decision.retryUncounted(cause);
                case COUNTED -> Decision.retry(cause);
            };
        }

        Decision classifyDecision(Decision decision) {
            if (decision instanceof Decision.Retry r && r.counted() && r.retryAfter() == null) {
                return classifyFailure(r.cause());
            }
            return decision;
        }
    }

    private final class Handle<T> implements Task<T> {
        private final Topic<T> topic;
        private final Row row;
        private final @Nullable T payload;
        private final List<List<? extends TaskDraft<?>>> staged = new ArrayList<>();
        private Instant deadline;
        private int hooks;

        Handle(Topic<T> topic, Row row, @Nullable T payload) {
            this.topic = topic;
            this.row = row;
            this.payload = payload;
            this.deadline = now.plus(topic.options.batchDeadline());
        }

        @Override
        public long id() {
            return row.id;
        }

        @Override
        public String topic() {
            return row.topic;
        }

        @Override
        public String identifier() {
            return row.identifier;
        }

        @Override
        public @Nullable Long parentId() {
            return row.parentId;
        }

        @Override
        public @Nullable Long rootId() {
            return row.rootId;
        }

        @Override
        public int claimToken() {
            return row.claims;
        }

        @Override
        public int failures() {
            return row.failures;
        }

        @Override
        public @Nullable T payload() {
            return payload;
        }

        @Override
        public Map<String, String> headers() {
            return row.headers;
        }

        @Override
        public Instant createdAt() {
            return row.createdAt;
        }

        @Override
        public boolean isCancelRequested() {
            return false;
        }

        @Override
        public void reportProgress(int percent, @Nullable String message) {
            synchronized (InMemoryVarde.this) {
                row.progress = Math.max(0, Math.min(100, percent));
                row.progressMessage = message;
            }
        }

        @Override
        public Instant deadline() {
            return deadline;
        }

        @Override
        public Instant extendDeadline(Duration atLeast) {
            Instant candidate = now().plus(Objects.requireNonNull(atLeast, "atLeast"));
            if (candidate.isAfter(deadline)) {
                deadline = candidate;
            }
            return deadline;
        }

        @Override
        public void onCommit(CommitHook hook) {
            Objects.requireNonNull(hook, "hook");
            hooks++;
        }

        @Override
        public <C> void push(TaskDraft<C> draft) {
            staged.add(List.of(Objects.requireNonNull(draft, "draft")));
        }

        @Override
        public <C> void pushAll(List<TaskDraft<C>> drafts) {
            if (!Objects.requireNonNull(drafts, "drafts").isEmpty()) {
                staged.add(List.copyOf(drafts));
            }
        }

        @Override
        public void pushBatch(BatchDraft batch) {
            throw new UnsupportedOperationException("Task.pushBatch" + UNSUPPORTED);
        }

        @Override
        public String toString() {
            return "Task[" + topic.ref.name() + "/" + row.identifier + "#" + row.id + "]";
        }
    }

    // -- admin ----------------------------------------------------------------------------------

    /**
     * The supported subset of {@link VardeAdmin}: {@code stats}, {@code deadLetters}, {@code reviveDeadLetters(long...)},
     * {@code discardDeadLetters(long...)}, {@code runNow(long...)}, {@code cancel(long...)}, {@code pause},
     * {@code resume}, {@code recentOutcomes}, {@code find}, {@code searchByIdentifier} and {@code topics}. The
     * others throw {@link UnsupportedOperationException}.
     */
    private final class Admin implements VardeAdmin {

        /** Like {@code varde.task_view}: queued tasks show no error and only active ones show progress. */
        VardeAdmin.TaskSummary summary(Row r, String state, @Nullable Instant completedAt, @Nullable String lastError) {
            boolean active = "active".equals(state);
            return new VardeAdmin.TaskSummary(r.id, r.topic, r.identifier, state, r.claims, r.failures, r.parentId,
                r.rootId, r.createdAt, completedAt, lastError, active ? r.progress : null,
                active ? r.progressMessage : null);
        }

        VardeAdmin.TaskSummary summary(Row r) {
            return summary(r, r.active ? "active" : (r.runAt.isAfter(now) ? "scheduled" : "ready"), null, null);
        }

        VardeAdmin.TaskSummary summary(Dead d) {
            return summary(d.row, "dead_letter", null, d.row.lastError);
        }

        VardeAdmin.TaskSummary summary(Done d) {
            return summary(d.row, d.outcome.name().toLowerCase(Locale.ROOT), d.completedAt, d.lastError);
        }

        @Override
        public TopicStats stats(TopicRef<?> topic) {
            return stats(topic.name());
        }

        @Override
        public TopicStats stats(String topic) {
            synchronized (InMemoryVarde.this) {
                expireDue();
                long ready = 0;
                long active = 0;
                long scheduled = 0;
                for (Row r : queue.values()) {
                    if (!r.topic.equals(topic)) {
                        continue;
                    }
                    if (r.active) {
                        active++;
                    } else if (r.runAt.isAfter(now)) {
                        scheduled++;
                    } else {
                        ready++;
                    }
                }
                long deadCount = dead.values().stream().filter(d -> d.row.topic.equals(topic)).count();
                return new TopicStats(ready, active, scheduled, deadCount);
            }
        }

        @Override
        public List<DeadLetterTask> deadLetters(TopicRef<?> topic, int limit) {
            return deadLetters(topic.name(), 0L, limit);
        }

        @Override
        public List<DeadLetterTask> deadLetters(String topic, int limit) {
            return deadLetters(topic, 0L, limit);
        }

        @Override
        public List<DeadLetterTask> deadLetters(TopicRef<?> topic, long afterTaskId, int limit) {
            return deadLetters(topic.name(), afterTaskId, limit);
        }

        @Override
        public List<DeadLetterTask> deadLetters(String topic, long afterTaskId, int limit) {
            synchronized (InMemoryVarde.this) {
                List<DeadLetterTask> out = new ArrayList<>();
                for (Dead d : dead.tailMap(afterTaskId, false).values()) {
                    if (out.size() >= limit) {
                        break;
                    }
                    Row r = d.row;
                    if (r.topic.equals(topic)) {
                        byte[] bytes = r.encoded && r.payload != null ? ((byte[]) r.payload).clone() : null;
                        out.add(new DeadLetterTask(r.id, r.topic, r.identifier, r.claims, r.failures, r.createdAt,
                            d.deadAt, r.contentType, bytes, r.headers, r.lastError));
                    }
                }
                return out;
            }
        }

        @Override
        public int reviveDeadLetters(long... taskIds) {
            synchronized (InMemoryVarde.this) {
                int revived = 0;
                for (long id : sorted(taskIds)) {
                    Dead d = dead.remove(id);
                    if (d == null) {
                        continue;
                    }
                    Row old = d.row;
                    Row row = new Row(nextId++, old.topic, old.identifier, now);
                    row.priority = 1;
                    row.payload = old.payload;
                    row.encoded = old.encoded;
                    row.contentType = old.contentType;
                    row.headers = old.headers;
                    row.parentId = old.parentId;
                    row.rootId = old.rootId;
                    queue.put(row.id, row);
                    revived++;
                }
                return revived;
            }
        }

        @Override
        public int discardDeadLetters(long... taskIds) {
            synchronized (InMemoryVarde.this) {
                int discarded = 0;
                for (long id : sorted(taskIds)) {
                    Dead d = dead.remove(id);
                    if (d != null) {
                        done.put(id, new Done(d.row, Outcome.DISCARDED, now, d.row.lastError));
                        discarded++;
                    }
                }
                return discarded;
            }
        }

        @Override
        public int runNow(long... taskIds) {
            synchronized (InMemoryVarde.this) {
                int moved = 0;
                for (long id : taskIds) {
                    Row r = queue.get(id);
                    if (r != null && !r.active && r.runAt.isAfter(now)) {
                        r.runAt = now;
                        moved++;
                    }
                }
                return moved;
            }
        }

        @Override
        public int cancel(long... taskIds) {
            synchronized (InMemoryVarde.this) {
                int cancelled = 0;
                for (long id : taskIds) {
                    Row r = queue.get(id);
                    if (r != null && !r.active) {
                        finish(r, Outcome.CANCELLED, null);
                        cancelled++;
                    }
                }
                return cancelled;
            }
        }

        @Override
        public boolean pause(TopicRef<?> topic) {
            return pause(topic.name());
        }

        @Override
        public boolean pause(String topic) {
            synchronized (InMemoryVarde.this) {
                return paused.add(topic);
            }
        }

        @Override
        public boolean resume(TopicRef<?> topic) {
            return resume(topic.name());
        }

        @Override
        public boolean resume(String topic) {
            synchronized (InMemoryVarde.this) {
                return paused.remove(topic);
            }
        }

        @Override
        public List<CompletedTask> recentOutcomes(TopicRef<?> topic, int limit) {
            return recentOutcomes(topic.name(), limit);
        }

        @Override
        public List<CompletedTask> recentOutcomes(String topic, int limit) {
            synchronized (InMemoryVarde.this) {
                List<Done> matching = new ArrayList<>();
                for (Done d : done.values()) {
                    if (d.row.topic.equals(topic)) {
                        matching.add(d);
                    }
                }
                matching.sort(Comparator.comparing(Done::completedAt).thenComparingLong(d -> d.row.id).reversed());
                List<CompletedTask> out = new ArrayList<>();
                for (Done d : matching.subList(0, Math.min(limit, matching.size()))) {
                    out.add(new CompletedTask(d.row.id, d.row.topic, d.row.identifier, d.outcome, d.row.claims,
                        d.row.failures, d.row.createdAt, d.completedAt, d.lastError));
                }
                return out;
            }
        }

        @Override
        public Optional<TaskSummary> find(long taskId) {
            synchronized (InMemoryVarde.this) {
                expireDue();
                Row r = queue.get(taskId);
                if (r != null) {
                    return Optional.of(summary(r));
                }
                Dead d = dead.get(taskId);
                if (d != null) {
                    return Optional.of(summary(d));
                }
                Done f = done.get(taskId);
                if (f != null) {
                    return Optional.of(summary(f));
                }
                return Optional.empty();
            }
        }

        @Override
        public List<TaskSummary> searchByIdentifier(String identifier, int limit) {
            synchronized (InMemoryVarde.this) {
                TreeMap<Long, TaskSummary> byId = new TreeMap<>(Comparator.reverseOrder());
                List<Long> ids = new ArrayList<>();
                queue.values().stream().filter(r -> r.identifier.equals(identifier)).forEach(r -> ids.add(r.id));
                dead.values().stream().filter(d -> d.row.identifier.equals(identifier)).forEach(d -> ids.add(d.row.id));
                done.values().stream().filter(d -> d.row.identifier.equals(identifier)).forEach(d -> ids.add(d.row.id));
                for (long id : ids) {
                    find(id).ifPresent(s -> byId.put(id, s));
                }
                return byId.values().stream().limit(limit).toList();
            }
        }

        @Override
        public List<TopicInfo> topics() {
            synchronized (InMemoryVarde.this) {
                List<TopicInfo> out = new ArrayList<>();
                for (TopicRef<?> ref : knownTopics.values()) {
                    Topic<?> t = topics.get(ref.name());
                    TopicOptions options = t != null ? t.options : TopicOptions.defaults();
                    out.add(new TopicInfo(ref.name(), options.ordering(), options.blockLaneOnDeadLetter(),
                        options.retention(), paused.contains(ref.name()) ? now : null, t != null && t.hasWorker()));
                }
                return out;
            }
        }

        private static long[] sorted(long[] ids) {
            long[] copy = ids.clone();
            java.util.Arrays.sort(copy);
            return copy;
        }

        // -- unsupported ----------------------------------------------------------------------

        private UnsupportedOperationException unsupported(String method) {
            return new UnsupportedOperationException("admin()." + method + UNSUPPORTED);
        }

        @Override
        public int reviveDeadLetters(Selector selector) {
            throw unsupported("reviveDeadLetters(Selector)");
        }

        @Override
        public <T> Optional<Long> reviveWithPayload(TopicRef<T> topic, long taskId, @Nullable T newPayload) {
            throw unsupported("reviveWithPayload");
        }

        @Override
        public int discardDeadLetters(Selector selector) {
            throw unsupported("discardDeadLetters(Selector)");
        }

        @Override
        public int runNow(Selector selector) {
            throw unsupported("runNow(Selector)");
        }

        @Override
        public int cancel(Selector selector) {
            throw unsupported("cancel(Selector)");
        }

        @Override
        public int reschedule(Instant runAt, long... taskIds) {
            throw unsupported("reschedule");
        }

        @Override
        public int reschedule(Selector selector, Instant runAt) {
            throw unsupported("reschedule");
        }

        @Override
        public int reprioritize(int priority, long... taskIds) {
            throw unsupported("reprioritize");
        }

        @Override
        public int reprioritize(Selector selector, int priority) {
            throw unsupported("reprioritize");
        }

        @Override
        public Optional<DeletedTopic> deleteTopic(TopicRef<?> topic) {
            throw unsupported("deleteTopic");
        }

        @Override
        public Optional<DeletedTopic> deleteTopic(String topic) {
            throw unsupported("deleteTopic");
        }

        @Override
        public Optional<Long> replay(long taskId, Instant completedAt) {
            throw unsupported("replay");
        }

        @Override
        public ReplayResult replay(Selector selector) {
            throw unsupported("replay");
        }

        @Override
        public List<CompletedTask> outcomes(TopicRef<?> topic, Instant from, Instant to, @Nullable Outcome outcome,
                                            @Nullable OutcomeCursor before, int limit) {
            throw unsupported("outcomes");
        }

        @Override
        public List<CompletedTask> outcomes(String topic, Instant from, Instant to, @Nullable Outcome outcome,
                                            @Nullable OutcomeCursor before, int limit) {
            throw unsupported("outcomes");
        }

        @Override
        public OutcomeCounts outcomeCounts(TopicRef<?> topic, Instant from, Instant to) {
            throw unsupported("outcomeCounts");
        }

        @Override
        public OutcomeCounts outcomeCounts(String topic, Instant from, Instant to) {
            throw unsupported("outcomeCounts");
        }

        @Override
        public List<OutcomeCounts> outcomeCounts(Instant from, Instant to) {
            throw unsupported("outcomeCounts");
        }

        @Override
        public Optional<BatchInfo> batch(long batchId) {
            throw unsupported("batch");
        }

        @Override
        public List<AttemptError> attemptErrors(long taskId) {
            throw unsupported("attemptErrors");
        }

        @Override
        public List<NodeInfo> nodes() {
            throw unsupported("nodes");
        }

        @Override
        public List<ActiveTaskInfo> activeTasks(TopicRef<?> topic, int limit) {
            throw unsupported("activeTasks");
        }

        @Override
        public List<ActiveTaskInfo> activeTasks(String topic, int limit) {
            throw unsupported("activeTasks");
        }

        @Override
        public List<QueuedTask> queuedTasks(TopicRef<?> topic, @Nullable QueueState state, long afterTaskId, int limit) {
            throw unsupported("queuedTasks");
        }

        @Override
        public List<QueuedTask> queuedTasks(String topic, @Nullable QueueState state, long afterTaskId, int limit) {
            throw unsupported("queuedTasks");
        }

        @Override
        public List<TopicQueueSnapshot> queueSnapshots() {
            throw unsupported("queueSnapshots");
        }

        @Override
        public List<IndexStats> indexStats() {
            throw unsupported("indexStats");
        }
    }

    // -- builder --------------------------------------------------------------------------------

    public static final class Builder {
        private final Map<String, Topic<?>> topics = new LinkedHashMap<>();
        private final List<PayloadCodecs> codecs = new ArrayList<>();
        private Instant start = DEFAULT_START;
        private int maxExecutions = 10_000;

        private Builder() {}

        /** Registers a single-task handler with default options. */
        public <T> Builder topic(TopicRef<T> ref, TaskHandler<T> handler) {
            return topic(ref, TopicOptions.defaults(), handler);
        }

        /** Registers a single-task handler. */
        public <T> Builder topic(TopicRef<T> ref, TopicOptions options, TaskHandler<T> handler) {
            return add(new Topic<>(ref, options, Objects.requireNonNull(handler, "handler"), null));
        }

        /** Registers a batch handler (including a {@code Pipeline}). */
        public <T> Builder topicBatch(TopicRef<T> ref, TopicOptions options, BatchHandler<T> handler) {
            return add(new Topic<>(ref, options, null, Objects.requireNonNull(handler, "handler")));
        }

        /** Registers a topic this instance pushes to but does not process; its tasks wait in the queue. */
        public <T> Builder producerTopic(TopicRef<T> ref) {
            return producerTopic(ref, TopicOptions.defaults());
        }

        /** Like {@link #producerTopic(TopicRef)} with options (ordering and retry rules for when it is drained elsewhere). */
        public <T> Builder producerTopic(TopicRef<T> ref, TopicOptions options) {
            return add(new Topic<>(ref, options, null, null));
        }

        /**
         * Codecs to round-trip payloads through, as production does (tried before {@link PayloadCodecs#builtIn()}).
         * Payload types no codec resolves are passed by reference.
         */
        public Builder codecs(PayloadCodecs codecs) {
            this.codecs.add(Objects.requireNonNull(codecs, "codecs"));
            return this;
        }

        /** Where the clock starts (default {@link #DEFAULT_START}). */
        public Builder startAt(Instant start) {
            this.start = Objects.requireNonNull(start, "start");
            return this;
        }

        /** Most task executions one {@link #drain()} may run before it fails as a runaway loop (default 10,000). */
        public Builder maxExecutions(int maxExecutions) {
            if (maxExecutions < 1) {
                throw new IllegalArgumentException("maxExecutions must be >= 1");
            }
            this.maxExecutions = maxExecutions;
            return this;
        }

        private Builder add(Topic<?> topic) {
            if (topics.putIfAbsent(topic.ref.name(), topic) != null) {
                throw new IllegalArgumentException("Topic '" + topic.ref.name() + "' is registered twice");
            }
            return this;
        }

        /** Builds a started instance. */
        public InMemoryVarde build() {
            InMemoryVarde varde = new InMemoryVarde(this);
            varde.start();
            return varde;
        }
    }
}
