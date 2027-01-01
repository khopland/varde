package io.github.khopland.varde.engine;

import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.Batches;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.SignalRef;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.TopicExtension;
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
import java.util.stream.Collectors;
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
    final DatabaseClock databaseClock = new DatabaseClock();
    final Housekeeper housekeeper;
    final IdlePoll idlePoll;
    final WakeUps wakeUps;
    final EngineTestHooks testHooks;
    final EngineLifecycle lifecycle;
    final FailureLog failures;
    final UnhandledTopics unhandled;

    /** Topics that this node declares, by name. Fixed once it has started. */
    final Map<String, InternalTopic<?>> topics = new ConcurrentHashMap<>();
    final Map<String, Integer> topicIds = new ConcurrentHashMap<>();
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
        this.housekeeper = new Housekeeper(this);
        this.wakeUps = new WakeUps(this);
        this.idlePoll = new IdlePoll(this);
        this.testHooks = new EngineTestHooks(this);
        this.lifecycle = new EngineLifecycle(this);
        this.failures = new FailureLog(this);
        this.unhandled = new UnhandledTopics(this);
    }

    // ---- topics ----

    @Override
    public <T> void register(TopicHandler<T> handler) {
        Objects.requireNonNull(handler, "handler");
        TopicRef<T> ref = Objects.requireNonNull(handler.topic(), "handler.topic()");
        lifecycle.register(
            InternalTopic.configured(ref.name(), ref.payloadType(), handler::configure, handler::handle),
            handler.getClass().getName());
    }

    @Override
    public <T> void register(BatchTopicHandler<T> handler) {
        Objects.requireNonNull(handler, "handler");
        TopicRef<T> ref = Objects.requireNonNull(handler.topic(), "handler.topic()");
        lifecycle.register(
            InternalTopic.configuredBatch(ref.name(), ref.payloadType(), handler::configure, handler.asBatchHandler()),
            handler.getClass().getName());
    }

    @Override
    public void registerProducer(TopicRef<?> topic) {
        Objects.requireNonNull(topic, "topic");
        lifecycle.register(
            InternalTopic.producerOnly(topic.name(), topic.payloadType(), null),
            "registerProducer(" + topic.name() + ")");
    }

    @Override
    public void registerProducer(TopicRef<?> topic, Consumer<TopicOptions.Builder> options) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(options, "options");
        lifecycle.register(
            new InternalTopic<>(topic.name(), topic.payloadType(), null, options, null, null),
            "registerProducer(" + topic.name() + ")");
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

    /** Clears per-run state left behind by a previous run, so that the node can start afresh. */
    void resetRunState() {
        workers.values().forEach(TopicWorker::stop); // a handler that ignored its interrupt may still run in one
        workers.clear();
        activeTasks.clear();
        topics.clear();
        pushes.forgetInterceptors();
        topicIds.clear();
        lease.reset();
    }

    /** Installs the topics resolved for the current run and invalidates cached push interceptors. */
    void setTopics(Map<String, InternalTopic<?>> resolved) {
        topics.putAll(resolved);
        pushes.forgetInterceptors();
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

    /**
     * Whether this node is to say how the queue is doing, so that not every node has to ask. It is the one that does the
     * housekeeping. When no node runs tasks, every producer-only node is, because that is when someone has to see the queue grow.
     */
    public boolean speaksForCluster() {
        return lease.isLeader() || lease.isWithoutWorkers();
    }

    /** Has the task looked at when it is due, also if this node does no housekeeping. */
    void dueAt(Instant runAt) {
        housekeeper.dueAt(runAt);
        WakeUpBus bus = lifecycle.bus;
        if (bus != null && !config.processingEnabled() && housekeeper.until(runAt).toMillis() <= Housekeeper.MAX_SLEEP_MS) {
            bus.announceDue(runAt); // or else the others find it in time by themselves
        }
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
    public <S> int signal(SignalRef<S> signal, String identifier, @Nullable S value) {
        return pushes.signal(new CallerTx(this, null), signal, identifier, value);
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
            public <S> int signal(SignalRef<S> signal, String identifier, @Nullable S value) {
                return pushes.signal(caller, signal, identifier, value);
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

    /** The schema-wrapped {@link DataSource} used by this engine. */
    public DataSource schemaDataSource() {
        return dataSource;
    }

    /** Tells the topic's workers, here and on other nodes, that it has tasks to run. */
    public void announceReady(String topic) {
        announceNamed(topic, false);
    }

    /** Tells the topic's workers, here and on other nodes, that a claim gate or pause may now allow claims. */
    public void announceGate(String topic) {
        announceNamed(topic, true);
    }

    void notifyTopicDeleted(Connection conn, String topic) throws SQLException {
        for (TopicExtension extension : config.extensions()) {
            extension.onTopicDeleted(conn, topic);
        }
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
                startOver(id);
                announce(id, false);
            }
        }
    }

    /** Tasks were put back on these topics, so many in all. */
    private void announce(Collection<Integer> topicIds, int tasks) {
        for (int id : Set.copyOf(topicIds)) {
            if (id > 0) {
                startOver(id);
                wakeUps.announce(id, tasks);
            }
        }
    }

    private void startOver(int topicId) {
        TopicWorker<?> worker = workers.get(topicId);
        if (worker != null) {
            worker.startOver();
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
        announce(effect.topics(), effect.tasks());
        completeBatches(effect.readyBatches());
    }

    void afterSettled(Collection<TaskStore.Settled> settled) {
        settled.stream().filter(s -> s.outcome() == TaskStore.DEAD).forEach(failures::crashed);
        announce(settled.stream().map(TaskStore.Settled::topicId).toList(), settled.size());
        followUp(settled);
    }

    /** Wakes the topics that got a task for a dead letter, and completes the batches that have no more tasks to wait for. */
    void followUp(Collection<TaskStore.Settled> settled) {
        settled.stream().filter(s -> s.followUp() > 0)
            .collect(Collectors.groupingBy(TaskStore.Settled::followUp, Collectors.summingInt(_ -> 1)))
            .forEach((topic, tasks) -> announce(List.of(topic), tasks));
        completeBatches(settled.stream().flatMap(s -> s.readyBatches().stream()).distinct().toList());
    }

    private void completeBatches(List<Long> ready) {
        if (ready.isEmpty()) {
            return;
        }
        try {
            TaskStore.Effect completed = tx.auto(conn -> batchStore.complete(conn, ready));
            announce(completed.topics(), completed.tasks());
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
