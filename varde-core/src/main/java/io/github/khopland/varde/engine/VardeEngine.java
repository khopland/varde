package io.github.khopland.varde.engine;

import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.Batches;
import io.github.khopland.varde.KeyTopicHandler;
import io.github.khopland.varde.PayloadUpcasters;
import io.github.khopland.varde.Pipeline;
import io.github.khopland.varde.PipelineHandler;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.InternalTopic;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** A Varde node: what its parts share, and the calls that applications make. */
public final class VardeEngine implements Varde {

    static final Logger log = LoggerFactory.getLogger(VardeEngine.class);

    final EngineConfig config;
    final DataSource dataSource;
    final DataSource heartbeatDataSource;
    /** False when nobody observes, so that the hot path builds no {@link TaskEvent}s. */
    final boolean eventsEnabled;

    final Db db;
    final TaskStore tasks;
    final TopicStore topicStore;
    final BatchStore batchStore;
    final EngineTx tx;
    final PushPath pushes;
    final NodeLease lease;
    final KilledNodes killedNodes;
    final DatabaseClock databaseClock = new DatabaseClock();
    final Housekeeper housekeeper;
    final IdlePoll idlePoll;
    final EngineTestHooks testHooks;
    final EngineLifecycle lifecycle;
    final FailureLog failures;
    final UnhandledTopics unhandled;

    /** Topics that this node declares, by name. Fixed once it has started. */
    final Map<String, InternalTopic<?>> topics = new ConcurrentHashMap<>();
    final Map<String, Integer> topicIds = new ConcurrentHashMap<>();
    /** The name that a topic had first, which stays in the idempotency keys of its tasks. */
    final Map<String, String> firstNames = new ConcurrentHashMap<>();
    final Map<Integer, TopicWorker<?>> workers = new ConcurrentHashMap<>();
    /** Every task from its claim until its commit has returned. */
    final Map<Long, ActiveTaskHandle<?>> activeTasks = new ConcurrentHashMap<>();
    volatile boolean closed;

    @SuppressWarnings("ReferenceEquality") // NOOP is a singleton sentinel
    public VardeEngine(EngineConfig config) {
        this.config = config;
        this.dataSource = SchemaJdbc.wrap(config.dataSource(), config.schema());
        this.heartbeatDataSource = SchemaJdbc.wrap(config.heartbeatDataSource(), config.schema());
        this.eventsEnabled = config.observer() != VardeObserver.NOOP;
        this.db = new Db(config.clockOffsetSupplier());
        this.tasks = new TaskStore(db);
        this.topicStore = new TopicStore(db, config.startNewTopicsPaused());
        this.batchStore = new BatchStore(db);
        this.tx = new EngineTx(this);
        this.pushes = new PushPath(this);
        this.lease = new NodeLease(this);
        this.killedNodes = new KilledNodes(this);
        this.housekeeper = new Housekeeper(this);
        this.idlePoll = new IdlePoll(this);
        this.testHooks = new EngineTestHooks(this);
        this.lifecycle = new EngineLifecycle(this);
        this.failures = new FailureLog(this);
        this.unhandled = new UnhandledTopics(this);
    }

    // ---- topics ----

    @Override
    @SuppressWarnings({"unchecked", "rawtypes"})
    public void register(TopicSpec<?> handler) {
        Class<?> type = SpecResolver.unwrapProxy(handler.getClass());
        TaskHandler<?> single = null;
        BatchHandler<?> batch = null;
        Consumer<TopicOptions.Builder> configurer;
        switch (handler) {
            case TopicHandler h -> {
                single = task -> h.handle(task);
                configurer = h::configure;
            }
            case KeyTopicHandler h -> {
                single = task -> h.handle(task.identifier());
                configurer = h::configure;
            }
            case BatchTopicHandler h -> {
                batch = tasks -> h.handle(tasks);
                configurer = h::configure;
            }
            case PipelineHandler h -> {
                batch = Pipeline.of(h);
                configurer = h::configure;
            }
            default -> throw new IllegalArgumentException(handler.getClass().getName()
                + " must implement TopicHandler, KeyTopicHandler, BatchTopicHandler, or PipelineHandler");
        }
        SpecResolver.TopicDescriptor<?> topic =
            SpecResolver.resolveTopicRaw(handler.topicSpec() != null ? handler.topicSpec() : handler.getClass());
        lifecycle.register(new InternalTopic(topic.name(), topic.payloadType(), null, configurer, single, batch),
            handler.topicSpec() != null ? "a handler for " + handler.topicSpec().getName() : "the handler " + type.getName());
    }

    @Override
    public void registerProducer(Class<? extends TopicSpec<?>> topic) {
        SpecResolver.TopicDescriptor<?> resolved = SpecResolver.resolveTopicRaw(Objects.requireNonNull(topic, "topic"));
        lifecycle.register(InternalTopic.producerOnly(resolved.name(), resolved.payloadType(), null), producer(topic));
    }

    @Override
    public void registerProducer(Class<? extends TopicSpec<?>> topic, Consumer<TopicOptions.Builder> options) {
        Objects.requireNonNull(options, "options");
        SpecResolver.TopicDescriptor<?> resolved = SpecResolver.resolveTopicRaw(Objects.requireNonNull(topic, "topic"));
        lifecycle.register(new InternalTopic<>(resolved.name(), resolved.payloadType(), null, options, null, null), producer(topic));
    }

    private static String producer(Class<?> topic) {
        return "registerProducer(" + topic.getSimpleName() + ".class)";
    }

    @Override
    public <T> void registerInternal(InternalTopic<T> topic) {
        lifecycle.register(Objects.requireNonNull(topic, "topic"), "registerInternal(...)");
    }

    public List<String> registeredTopicNames() {
        return lifecycle.topicNames();
    }

    @Override
    public Set<String> registeredTopics() {
        return Set.copyOf(lifecycle.topicNames());
    }

    /** The topics that this node runs tasks of. */
    public Set<String> processingTopicNames() {
        return lifecycle.workerTopics.keySet();
    }

    public @Nullable TopicOptions registeredTopicOptions(String topic) {
        InternalTopic<?> registered = topics.get(topic);
        return registered != null ? registered.options() : null;
    }

    boolean synchronousCommit(String topic) {
        TopicOptions options = registeredTopicOptions(topic);
        Boolean own = options != null ? options.synchronousCommit() : null;
        return own != null ? own : config.defaultSynchronousCommit();
    }

    <R> @Nullable R onWorker(String topic, Function<TopicWorker<?>, R> action) {
        Integer id = topicIds.get(Objects.requireNonNull(topic, "topic"));
        TopicWorker<?> worker = id != null ? workers.get(id) : null;
        return worker != null ? action.apply(worker) : null;
    }

    public EngineTestHooks testHooks() {
        return testHooks;
    }

    /** Whether a test holds the topic back. */
    public boolean isTopicHeld(String topic) {
        return testHooks.isHeld(topic);
    }

    // ---- lifecycle ----

    @Override
    public void start() {
        lifecycle.start();
    }

    @Override
    public void close() {
        lifecycle.close();
    }

    @Override
    public boolean isRunning() {
        return lifecycle.started && mayClaim();
    }

    @Override
    public boolean isLifecycleActive() {
        return lifecycle.started && !closed;
    }

    @Override
    public boolean isHealthy() {
        return isRunning() && lease.healthy;
    }

    @Override
    public VardeHealth health() {
        return new EngineHealth(this).health();
    }

    /** Whether workers finish what they run, and claim nothing more. */
    boolean isStopping() {
        return lifecycle.draining || closed;
    }

    boolean mayClaim() {
        return !isStopping() && !lease.isFenced();
    }

    /** Whether the node is stopping and has interrupted the handlers that still ran. */
    public boolean isForcedStop() {
        return lifecycle.forcedStop;
    }

    /** Whether the tasks that ran here are still ours to commit. */
    boolean mayCommit() {
        return !closed && !lease.isFenced();
    }

    public long nodeId() {
        return lease.id;
    }

    @Override
    public String schema() {
        return config.schema().name();
    }

    public SqlSchema sqlSchema() {
        return config.schema();
    }

    public Duration clockOffset() {
        Duration offset = config.clockOffsetSupplier().get();
        return offset != null ? offset : Duration.ZERO;
    }

    /** The database's clock, moved by the test clock's offset. */
    Instant now() {
        return databaseClock.now().plus(clockOffset());
    }

    // ---- pushes ----

    @Override
    public <T> PushResult push(TaskDraft<T> draft) {
        return pushAll(List.of(draft)).getFirst();
    }

    @Override
    public <T> List<PushResult> pushAll(List<TaskDraft<T>> drafts) {
        return pushes.push(new CallerTx(this, null), drafts);
    }

    @Override
    public int cancelPending(String topic, String identifier) {
        return pushes.cancelPending(new CallerTx(this, null), topic, identifier);
    }

    @Override
    public Batches batches() {
        return new EngineBatches(this, new CallerTx(this, null));
    }

    @Override
    public Pusher on(Connection connection) {
        CallerTx caller = new CallerTx(this, Objects.requireNonNull(connection, "connection"));
        return new Pusher() {
            @Override
            public <T> PushResult push(TaskDraft<T> draft) {
                return pushAll(List.of(draft)).getFirst();
            }

            @Override
            public <T> List<PushResult> pushAll(List<TaskDraft<T>> drafts) {
                return pushes.push(caller, drafts);
            }

            @Override
            public int cancelPending(String topic, String identifier) {
                return pushes.cancelPending(caller, topic, identifier);
            }

            @Override
            public Batches batches() {
                return new EngineBatches(VardeEngine.this, caller);
            }

            @Override
            public void afterCommit() {
                caller.committed();
            }
        };
    }

    @Override
    public VardeAdmin admin() {
        return new EngineAdmin(this);
    }

    /** For what Varde's own modules do by themselves, which is not kept in {@link VardeAdmin#history()}. */
    public static VardeAdmin unrecordedAdmin(Varde varde) {
        return varde instanceof VardeEngine engine ? new EngineAdmin(engine, engine.tx, null, false) : varde.admin();
    }

    // ---- wake-ups ----

    /** Tells the topic's workers, here and on other nodes, that it has tasks to run. */
    public void announceReady(String topic) {
        announceNamed(topic, false);
    }

    void announceNamed(String topic, boolean gate) {
        Integer id = topicIds.get(Objects.requireNonNull(topic, "topic"));
        if (id == null) {
            TopicStore.Stored stored = tx.<TopicStore.@Nullable Stored>auto(conn -> topicStore.find(conn, topic));
            if (stored == null) {
                return; // nothing can be queued on it
            }
            id = stored.id();
            topicIds.putIfAbsent(topic, id);
        }
        announce(id, gate);
    }

    /** {@code gate} also wakes workers that a claim gate or a pause holds back. */
    void announce(int topicId, boolean gate) {
        WakeUpBus bus = lifecycle.bus;
        if (bus != null) { // or else the node has not started, and has no worker to wake
            bus.announce(topicId, gate);
        }
    }

    void announce(Collection<Integer> topicIds) {
        for (int id : Set.copyOf(topicIds)) {
            if (id > 0) {
                TopicWorker<?> worker = workers.get(id);
                if (worker != null) {
                    worker.startOver();
                }
                announce(id, false);
            }
        }
    }

    void wake(boolean gate, int topicId) {
        TopicWorker<?> worker = workers.get(topicId);
        if (worker != null) {
            if (gate) {
                worker.wakeAll();
            } else {
                worker.wake();
            }
        }
    }

    void wakeAll() {
        workers.values().forEach(TopicWorker::wakeAll);
        housekeeper.dueIn(Duration.ZERO);
        idlePoll.dueAt(System.nanoTime());
    }

    public boolean keepsFailureLogs() {
        return config.failureLogs() != null;
    }

    public boolean isListening() {
        WakeUpBus bus = lifecycle.bus;
        return bus != null && bus.isListening();
    }

    public boolean usesDirectListenConnection() {
        WakeUpBus bus = lifecycle.bus;
        return bus != null && bus.usesDirectListenConnection();
    }

    // ---- what follows a write ----

    /** Call this once the write has committed. */
    void afterEffect(TaskStore.Effect effect) {
        announce(effect.topics());
        completeBatches(effect.readyBatches());
    }

    void afterSettled(Collection<TaskStore.Settled> settled) {
        settled.stream().filter(s -> s.outcome() == TaskStore.DEAD).forEach(failures::crashed);
        announce(settled.stream().map(TaskStore.Settled::topicId).toList());
        completeBatches(settled);
    }

    void completeBatches(Collection<TaskStore.Settled> settled) {
        completeBatches(settled.stream().flatMap(s -> s.readyBatches().stream()).distinct().toList());
    }

    private void completeBatches(List<Long> ready) {
        if (ready.isEmpty()) {
            return;
        }
        try {
            announce(tx.auto(conn -> batchStore.complete(conn, ready)).topics());
        } catch (RuntimeException e) {
            log.warn("Could not complete batches {}, the next sweep does: {}", ready, e.getMessage());
        }
    }

    /** Completes the batches that a write made ready in the same transaction. */
    TaskStore.Effect completing(Connection conn, TaskStore.Effect effect) throws SQLException {
        if (effect.readyBatches().isEmpty()) {
            return effect;
        }
        Set<Integer> woken = new LinkedHashSet<>(effect.topics());
        woken.addAll(batchStore.complete(conn, effect.readyBatches()).topics());
        return new TaskStore.Effect(effect.tasks(), woken, List.of());
    }

    /** Promotes, expires and revives what is due, and takes over from dead nodes. Returns how many tasks changed. */
    public int runHousekeepingOnce() {
        return housekeeper.runOnce();
    }

    /** Removes finished tasks and dead letters that outlived their topic's retention; returns how many. */
    public int purgeOnce() {
        return housekeeper.purge();
    }

    /** The versions of payloads, for Varde's own modules that encode some themselves. */
    public PayloadUpcasters upcasters() {
        return config.upcasters();
    }

    // ---- observers ----

    /** What the observers have put on this thread, for {@code TopicScope.capture()}. */
    public VardeObserver.ContextSnapshot captureContext() {
        VardeObserver.ContextSnapshot snapshot = observed(VardeObserver.ContextSnapshot.NOOP, config.observer()::captureContext);
        return snapshot.equals(VardeObserver.ContextSnapshot.NOOP) ? snapshot : () -> {
            VardeObserver.Scope scope = observed(VardeObserver.Scope.NOOP, snapshot::attach);
            return () -> observe(scope::close);
        };
    }

    void emit(TaskEvent event) {
        observe(() -> config.observer().onEvent(event));
    }

    void observe(Runnable callback) {
        EngineSupport.observe(callback);
    }

    /** An observer never fails what it observes. */
    <R extends @Nullable Object> R observed(R fallback, Supplier<R> callback) {
        return EngineSupport.observed(fallback, callback);
    }

    /** Hears of every committed push, for the test kit. */
    @FunctionalInterface
    public interface PushCaptureListener {
        void onCommittedPush(String topic, List<? extends TaskDraft<?>> drafts, List<PushResult> results);
    }

    /** When a topic's next scheduled task is due, by the database clock. */
    public record NextScheduledRun(Instant nextRunAt, Instant dbNow) {}
}
