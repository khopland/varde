package io.github.khopland.varde.engine;

import io.github.khopland.varde.BatchContextRegistration;
import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.Pipeline;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.SchemaMigrator;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeSetupException;
import io.github.khopland.varde.extension.BatchInterceptor;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.InternalTopicRegistrar;
import io.github.khopland.varde.extension.TaskInterceptor;
import io.github.khopland.varde.extension.TopicExtension;
import java.sql.SQLException;
import java.time.Duration;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;

/** Starts a node and stops it again. */
final class EngineLifecycle {

    /** How long a forced shutdown waits for handlers to react to their interrupt. */
    static final Duration FORCED_STOP_GRACE = Duration.ofSeconds(2);

    private final VardeEngine engine;
    /** Held while the node starts or stops, and to register topics. */
    private final ReentrantLock lock = new ReentrantLock();
    private final Map<String, InternalTopic<?>> pending = new LinkedHashMap<>();
    /** Who registered each topic, for the message when someone else does too. */
    private final Map<String, String> registeredBy = new HashMap<>();
    private final List<TopicExtension> extensions = new CopyOnWriteArrayList<>();
    volatile Map<String, TopicOptions> workerTopics = Map.of();
    /** From the first start on; {@link #draining} tells whether the node has stopped since. */
    volatile boolean started;
    /** Workers finish what they run, and claim nothing more. Stays set when the node has stopped. */
    volatile boolean draining;
    /** The drain took too long, and the handlers that still run are interrupted. */
    volatile boolean forcedStop;
    volatile @Nullable WakeUpBus bus;
    private @Nullable ScheduledExecutorService scheduler;
    private @Nullable ExecutorService slots;
    private @Nullable Thread housekeeper;
    private @Nullable Thread idlePoll;

    EngineLifecycle(VardeEngine engine) {
        this.engine = engine;
    }

    /** Whether this node keeps house, which a producer-only node leaves to the others. */
    boolean housekeeps() {
        return housekeeper != null;
    }

    void register(InternalTopic<?> topic, String by) {
        lock.lock();
        try {
            if (started) {
                throw new IllegalStateException("Cannot register topic '" + topic.name() + "' after Varde has started");
            }
            add(pending, topic, by);
        } finally {
            lock.unlock();
        }
    }

    private void add(Map<String, InternalTopic<?>> topics, InternalTopic<?> topic, String by) {
        if (topics.putIfAbsent(topic.name(), topic) != null) {
            throw new VardeSetupException(EngineDiagnostics.duplicateTopicRegistration(
                topic.name(), registeredBy.getOrDefault(topic.name(), by), by));
        }
        registeredBy.put(topic.name(), by);
    }

    List<String> topicNames() {
        if (started) {
            return List.copyOf(engine.topics.keySet());
        }
        lock.lock();
        try {
            return List.copyOf(pending.keySet());
        } finally {
            lock.unlock();
        }
    }

    void start() {
        lock.lock();
        try {
            if (started && !draining) {
                return;
            }
            forget();
            started = true;
            draining = false;
            forcedStop = false;
            engine.closed = false;
            try {
                startNode();
                announce();
            } catch (Throwable t) {
                try {
                    stopNode(Duration.ZERO);
                } catch (RuntimeException e) {
                    t.addSuppressed(e);
                }
                forget();
                started = false;
                SQLException unreachable = TransientSql.unreachable(t);
                if (unreachable != null) {
                    throw new VardeSetupException(EngineDiagnostics.dbUnreachable(unreachable), t);
                }
                throw t;
            }
        } finally {
            lock.unlock();
        }
    }

    /** Clears what the last run left behind, so that the node can start afresh. */
    private void forget() {
        engine.workers.values().forEach(TopicWorker::stop); // a handler that ignored its interrupt may still run in one
        engine.workers.clear();
        engine.activeTasks.clear();
        engine.topics.clear();
        engine.topicIds.clear();
        engine.firstNames.clear();
        workerTopics = Map.of();
        engine.lease.id = -1;
    }

    /** Logs what this node runs, and what no node does. */
    private void announce() {
        try {
            if (VardeEngine.log.isInfoEnabled()) {
                VardeEngine.log.info("{}", new StartSummary(engine).text());
            }
            if (engine.config.processingEnabled()) { // the nodes that run tasks say so, and may just be on their way up
                engine.unhandled.warn(false);
            }
        } catch (RuntimeException e) {
            VardeEngine.log.warn("Varde is running, but could not look at its topics: {}", e.toString());
        }
    }

    private void startNode() {
        EngineConfig config = engine.config;
        resolveTopics();
        OptionalInt poolSize = PoolInfo.maximumSize(config.dataSource());
        if (poolSize.isPresent() && config.databaseSlots() > poolSize.getAsInt()) {
            VardeEngine.log.warn("maxDbInFlight ({}) exceeds DataSource maximumPoolSize ({}); workers may queue on the connection pool",
                config.databaseSlots(), poolSize.getAsInt());
        }
        if (config.migrateSchema()) {
            SchemaMigrator.migrate(config.dataSource(), config.schema().name());
        }
        SchemaMigrator.check(config.dataSource(), config.schema().name());
        adoptAliases();
        engine.topicIds.putAll(engine.tx.<Map<String, Integer>>tx(conn -> {
            Map<String, Integer> ids = new HashMap<>();
            // In the same order on every node, as this locks them: nodes with other topics may start at the same time
            for (InternalTopic<?> topic : new TreeMap<>(engine.topics).values()) {
                TopicOptions options = topic.options();
                if (options != null) {
                    TopicStore.Stored stored = engine.topicStore.ensure(conn, topic.name(), options);
                    engine.firstNames.put(topic.name(), stored.firstName());
                    ids.put(topic.name(), stored.id());
                } else {
                    ids.put(topic.name(), engine.topicStore.idOf(conn, topic.name(), null));
                }
            }
            return ids;
        }));
        Map<Integer, String> worked = new HashMap<>();
        for (String topic : workerTopics.keySet()) {
            String other = worked.put(Objects.requireNonNull(engine.topicIds.get(topic)), topic);
            if (other != null) {
                throw new VardeSetupException("This application has handlers for \"" + topic + "\" and \"" + other + "\", but these are "
                    + "names of the same topic, which was renamed.", "Remove one of the handlers. A new topic needs a name that no other "
                    + "had before.");
            }
        }
        engine.lease.register(config.processingEnabled());

        long id = engine.lease.id;
        // One thread each for heartbeats, deadlines and notifications, so that none waits for another
        ScheduledExecutorService timers = new ScheduledThreadPoolExecutor(3,
            Thread.ofPlatform().daemon(true).name("varde-timer-" + id + "-", 0).factory());
        scheduler = timers;
        bus = new WakeUpBus(config.dataSource(), config.listenUrl(), config.schema().notifyChannel(), id, config.listenNotifications(),
            config.processingEnabled() && config.listenNotifications(), WakeUpBus.LISTEN_CHECK, timers, engine::wake,
            () -> {
                if (!engine.isListening()) { // when Postgres crashes, this ends too, and commits may be gone that it had not flushed
                    engine.lease.suspectLost = true;
                }
                engine.workers.values().forEach(TopicWorker::wake);
            });
        startExtensions();
        long heartbeatMs = config.heartbeatInterval().toMillis();
        if (!config.processingEnabled()) {
            var _ = timers.scheduleWithFixedDelay(engine.lease::followClock, heartbeatMs, heartbeatMs, TimeUnit.MILLISECONDS);
            return;
        }
        if (config.debugging()) { // before any handler runs: a breakpoint can stop the whole JVM before the next line of it
            VardeEngine.log.info("This JVM is being debugged, so handlers may wait at a breakpoint: this node keeps its tasks for {} "
                + "without a heartbeat, and handlers may run for {}. Limits that you set yourself still apply. "
                + "varde.debugging=false, or Varde.Builder.debugging(false), turns this off",
                FailureLog.format(config.nodeLease()), FailureLog.format(Debugger.DEADLINE));
        }
        var _ = timers.scheduleAtFixedRate(engine.lease::heartbeat, heartbeatMs, heartbeatMs, TimeUnit.MILLISECONDS);
        long deadlineMs = deadlineSweepMs(workerTopics.values());
        var _ = timers.scheduleWithFixedDelay(engine.housekeeper::sweepDeadlines, deadlineMs, deadlineMs, TimeUnit.MILLISECONDS);
        long flushMs = FailureLog.INTERVAL.toMillis();
        var _ = timers.scheduleWithFixedDelay(engine.failures::flush, flushMs, flushMs, TimeUnit.MILLISECONDS);
        engine.killedNodes.takeOver();
        housekeeper = Thread.ofVirtual().name("varde-housekeeper-" + id).start(engine.housekeeper::loop);
        List<TopicWorker<?>> workers = new ArrayList<>();
        for (String topic : workerTopics.keySet()) {
            workers.add(worker(Objects.requireNonNull(engine.topics.get(topic))));
        }
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        slots = executor;
        for (TopicWorker<?> worker : workers) {
            engine.workers.put(worker.topicId, worker);
        }
        engine.lease.followTopics();
        workers.forEach(worker -> worker.start(executor));
        idlePoll = Thread.ofVirtual().name("varde-idle-poll-" + id).start(engine.idlePoll::loop);
    }

    /** Renames topics that have an alias, in a transaction of its own, since it locks them all. */
    private void adoptAliases() {
        Map<String, TopicOptions> renamed = new TreeMap<>();
        engine.topics.values().forEach(topic -> {
            TopicOptions options = topic.options();
            if (options == null || options.aliases().isEmpty()) {
                return;
            }
            for (String alias : options.aliases()) {
                InternalTopic<?> other = engine.topics.get(alias);
                if (alias.equals(topic.name()) || (other != null && other.hasWorker())) {
                    throw new VardeSetupException("The topic \"" + topic.name() + "\" has the alias \"" + alias + "\", but this "
                        + "application has a topic with that name.", "Remove the alias, or the handler with the old name.");
                }
            }
            renamed.put(topic.name(), options);
        });
        renamed.entrySet().removeIf(topic -> engine.tx.<Boolean>auto(
            conn -> engine.topicStore.isAdopted(conn, topic.getKey(), topic.getValue())));
        if (!renamed.isEmpty()) {
            engine.tx.<@Nullable Void>tx(conn -> {
                engine.topicStore.lockAll(conn);
                for (Map.Entry<String, TopicOptions> topic : renamed.entrySet()) {
                    engine.topicStore.adopt(conn, topic.getKey(), topic.getValue());
                }
                return null;
            });
        }
    }

    void close() {
        try {
            if (!lock.tryLock()) {
                lock.lockInterruptibly(); // whoever closes the node returns from it when that is done
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }
        try {
            if (!draining) {
                stopNode(engine.config.shutdownDrainTimeout());
            }
        } catch (RuntimeException e) {
            VardeEngine.log.debug("Node {} stopped without ending its lease: {}", engine.lease.id, e.getMessage());
        } finally {
            lock.unlock();
        }
    }

    /** How often to look for tasks that run too long: a twentieth of the shortest limit, within reason. */
    static long deadlineSweepMs(Collection<TopicOptions> topics) {
        return topics.stream().mapToLong(o -> Math.clamp(firstLimit(o).toMillis() / 20, 5L, 250L)).min().orElse(250L);
    }

    /** The batch deadline, or the execution timeout if that is shorter. */
    private static Duration firstLimit(TopicOptions options) {
        Duration timeout = options.executionTimeout();
        return timeout != null && timeout.compareTo(options.batchDeadline()) < 0 ? timeout : options.batchDeadline();
    }

    private void stopNode(Duration drainTimeout) {
        draining = true;
        engine.wakeAll();
        if (slots != null) {
            stopSlots(slots, drainTimeout);
            engine.failures.flush();
        }
        engine.closed = true;
        for (TopicExtension extension : extensions.reversed()) {
            try {
                extension.onClose();
            } catch (Throwable t) {
                VardeEngine.log.warn("Extension '{}' onClose() failed", extension.name(), t);
            }
        }
        extensions.clear();
        WakeUpBus open = bus;
        if (open != null) {
            open.close();
        }
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
        if (housekeeper != null) {
            stopLoop(housekeeper);
        }
        if (idlePoll != null) {
            stopLoop(idlePoll);
        }
        boolean interrupted = Thread.interrupted();
        try {
            engine.lease.stop();
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /** Lets it finish what it does, since an interrupt breaks the connection that it uses. */
    static void stopLoop(Thread loop) {
        try {
            loop.join(Duration.ofSeconds(1));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        loop.interrupt();
    }

    /** Lets slots finish until the timeout or an interrupt, then interrupts the handlers that still run. */
    private void stopSlots(ExecutorService slots, Duration timeout) {
        slots.shutdown();
        boolean interrupted = Thread.interrupted();
        boolean stopped = false;
        try {
            stopped = !interrupted && slots.awaitTermination(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            interrupted = true;
        }
        if (!stopped) {
            forcedStop = true; // first, so that every failure from here on is known to come from it
            slots.shutdownNow();
            try {
                if (!slots.awaitTermination(FORCED_STOP_GRACE.toMillis(), TimeUnit.MILLISECONDS)) {
                    VardeEngine.log.warn("Some handlers ignored the interrupt of a forced shutdown; their tasks are requeued");
                }
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    // ---- topics ----

    /** Fixes what the node's topics are and which of them it runs. */
    private void resolveTopics() {
        Map<String, InternalTopic<?>> resolved = new LinkedHashMap<>();
        pending.values().forEach(topic -> resolved.put(topic.name(), resolveOptions(topic)));
        for (TopicExtension extension : engine.config.extensions()) {
            extension.onBeforeStart(new InternalTopicRegistrar() {
                @Override
                public void register(InternalTopic<?> topic) {
                    add(resolved, resolveOptions(Objects.requireNonNull(topic, "topic")), "the extension " + extension.name());
                }

                @Override
                public Duration defaultDeadline(Duration usual) {
                    return engine.config.debugging() ? Debugger.DEADLINE : usual;
                }
            });
        }
        engine.config.topicOverrides().forEach((name, overrides) -> {
            InternalTopic<?> topic = resolved.get(name);
            if (topic == null) {
                throw new VardeSetupException(EngineDiagnostics.unknownTopicOverride(name, resolved.keySet()));
            }
            TopicOptions options = topic.options();
            if (options == null) {
                throw new VardeSetupException(EngineDiagnostics.producerOnlyTopicOverride(name));
            }
            for (UnaryOperator<TopicOptions> override : overrides) {
                options = Objects.requireNonNull(override.apply(options), "TopicOptions override returned null for " + name);
            }
            resolved.put(name, topic.withOptions(options));
        });
        if (!engine.config.processingEnabled()
                && (!engine.config.includeTopicGlobs().isEmpty() || !engine.config.excludeTopicGlobs().isEmpty())) {
            throw new VardeSetupException(EngineDiagnostics.producerOnlyWithGlobs(
                engine.config.includeTopicGlobs(), engine.config.excludeTopicGlobs()));
        }
        List<Pattern> included = patterns("include", engine.config.includeTopicGlobs(), resolved.keySet());
        List<Pattern> excluded = patterns("exclude", engine.config.excludeTopicGlobs(), resolved.keySet());
        Map<String, TopicOptions> worked = new LinkedHashMap<>();
        resolved.forEach((name, topic) -> {
            if (engine.config.processingEnabled() && topic.hasWorker()
                    && (included.isEmpty() || matches(included, name)) && !matches(excluded, name)) {
                worked.put(name, Objects.requireNonNull(topic.options(), "Worker topic requires TopicOptions"));
            }
        });
        engine.topics.putAll(resolved);
        workerTopics = Collections.unmodifiableMap(worked);
    }

    @SuppressWarnings("ReferenceEquality") // Retention.defaults() is a singleton that stands for "not set"
    private InternalTopic<?> resolveOptions(InternalTopic<?> topic) {
        Retention retention = engine.config.defaultRetention();
        TopicOptions options = topic.options();
        boolean debugging = engine.config.debugging();
        if (topic.configurer() != null) {
            TopicOptions.Builder builder = TopicOptions.builder().retention(retention);
            if (debugging) {
                builder.batchDeadline(Debugger.DEADLINE);
            }
            engine.config.defaultTopicOptions().accept(builder);
            topic.configurer().accept(builder);
            return topic.withOptions(builder.build());
        }
        if (options == null) {
            return topic;
        }
        boolean ownRetention = options.retention() != Retention.defaults();
        boolean ownDeadline = !debugging || !options.batchDeadline().equals(TopicOptions.DEFAULT_BATCH_DEADLINE);
        return ownRetention && ownDeadline ? topic : topic.withOptions(options.toBuilder()
            .retention(ownRetention ? options.retention() : retention)
            .batchDeadline(ownDeadline ? options.batchDeadline() : Debugger.DEADLINE).build());
    }

    private static boolean matches(Collection<Pattern> patterns, String topic) {
        return patterns.stream().anyMatch(p -> p.matcher(topic).matches());
    }

    private static List<Pattern> patterns(String kind, List<String> globs, Set<String> topics) {
        return globs.stream().map(glob -> {
            Pattern pattern = Pattern.compile(Arrays.stream(glob.split("\\*", -1)).map(Pattern::quote).collect(Collectors.joining(".*")));
            if (topics.stream().noneMatch(topic -> matches(List.of(pattern), topic))) {
                throw new VardeSetupException(EngineDiagnostics.unmatchedTopicGlob(kind, glob, topics));
            }
            return pattern;
        }).toList();
    }

    // ---- extensions ----

    private void startExtensions() {
        ExtensionContext context = new Context();
        for (TopicExtension extension : engine.config.extensions()) {
            extension.onStart(context);
            extensions.add(extension);
        }
    }

    /** What extensions say about themselves, by extension name. */
    Map<String, Map<String, String>> diagnostics() {
        Map<String, Map<String, String>> all = new LinkedHashMap<>();
        for (TopicExtension extension : extensions) {
            Map<String, String> diagnostics = engine.observed(Map.of(), extension::diagnostics);
            if (diagnostics != null && !diagnostics.isEmpty()) {
                all.computeIfAbsent(extension.name(), _ -> new LinkedHashMap<>()).putAll(diagnostics);
            }
        }
        return all;
    }

    private final class Context implements ExtensionContext {
        @Override
        public DataSource dataSource() {
            return engine.dataSource;
        }

        @Override
        public long nodeId() {
            return engine.nodeId();
        }

        @Override
        public InstantSource clock() {
            return engine::now;
        }

        @Override
        public Duration clockOffset() {
            return engine.clockOffset();
        }

        @Override
        public String schema() {
            return engine.schema();
        }

        @Override
        public VardeAdmin admin() {
            return engine.admin();
        }

        @Override
        public Varde varde() {
            return engine;
        }

        @Override
        public PayloadCodecs codecs() {
            return engine.config.codecs();
        }

        @Override
        public TransactionBinding transactionBinding() {
            return engine.config.transactionBinding();
        }

        @Override
        public Map<String, TopicOptions> workerTopics() {
            return workerTopics;
        }

        @Override
        public void wakeTopic(String topic) {
            Integer id = engine.topicIds.get(Objects.requireNonNull(topic, "topic"));
            if (id != null) {
                engine.wake(true, id);
            }
        }

        @Override
        public void announceReady(String topic) {
            engine.announceReady(topic);
            wakeTopic(topic);
        }
    }

    private <T> TopicWorker<T> worker(InternalTopic<T> registration) {
        String topic = registration.name();
        TopicOptions options = Objects.requireNonNull(registration.options());
        List<TopicExtension> applying = extensions.stream().filter(e -> e.appliesTo(topic, options)).toList();
        List<BatchContextRegistration<?>> contexts = new ArrayList<>();
        Map<Class<?>, String> providers = new HashMap<>();
        for (BatchContextRegistration<?> context : engine.config.batchContexts()) {
            if (context.appliesTo(topic, options)) {
                bind(context, topic, providers, contexts);
            }
        }
        for (BatchContextRegistration<?> context : each(applying, e -> e.batchContext(topic, options))) {
            if (context.appliesTo(topic, options)) {
                bind(context, topic, providers, contexts);
            }
        }
        if (registration.batchHandler() instanceof Pipeline<T> pipeline) {
            pipeline.localContexts().forEach(context -> bind(context, topic, providers, contexts));
            for (Class<?> required : pipeline.requiredContexts()) {
                if (!providers.containsKey(required)) {
                    throw new IllegalStateException("The pipeline on topic '" + topic + "' uses " + required.getName()
                        + ", but no BatchContextRegistration provides it for this topic");
                }
            }
        }
        TaskHandler<T> single = registration.singleHandler();
        BatchHandler<T> batch = registration.batchHandler();
        return new TopicWorker<>(engine, Objects.requireNonNull(engine.topicIds.get(topic)), topic, options,
            single != null ? wrap(single, each(applying, e -> e.taskInterceptor(topic, options))) : null,
            batch != null ? wrap(batch, each(applying, e -> e.batchInterceptor(topic, options))) : null,
            engine.pushes.codec(topic, registration.payloadType()), each(applying, e -> e.claimGate(topic, options)),
            List.copyOf(contexts));
    }

    private static <R> List<R> each(List<TopicExtension> extensions, Function<TopicExtension, @Nullable R> part) {
        List<R> parts = new ArrayList<>();
        for (TopicExtension extension : extensions) {
            R value = part.apply(extension);
            if (value != null) {
                parts.add(value);
            }
        }
        return parts;
    }

    private static void bind(
        BatchContextRegistration<?> context, String topic, Map<Class<?>, String> providers,
        List<BatchContextRegistration<?>> contexts
    ) {
        for (Class<?> type : context.types()) {
            String existing = providers.putIfAbsent(type, context.name());
            if (existing != null) {
                throw new IllegalStateException("Duplicate BatchContext binding for " + type.getName() + " on topic '" + topic
                    + "' (registered by '" + existing + "' and '" + context.name() + "')");
            }
        }
        contexts.add(context);
    }

    // ---- interceptors, the first one outermost ----

    static <T> TaskHandler<T> wrap(TaskHandler<T> handler, List<TaskInterceptor> interceptors) {
        TaskHandler<T> current = handler;
        for (TaskInterceptor interceptor : interceptors.reversed()) {
            TaskHandler<T> next = current;
            current = task -> interceptor.intercept(task, new TaskInterceptor.Invocation() {
                @Override
                public Decision proceed() throws Exception {
                    return next.handle(task);
                }

                @Override
                @SuppressWarnings("unchecked")
                public Decision proceed(Task<?> replacement) throws Exception {
                    checkSame("TaskInterceptor must preserve task id and topic", task, replacement);
                    return next.handle((Task<T>) replacement);
                }
            });
        }
        return current;
    }

    static <T> BatchHandler<T> wrap(BatchHandler<T> handler, List<BatchInterceptor> interceptors) {
        BatchHandler<T> current = handler;
        for (BatchInterceptor interceptor : interceptors.reversed()) {
            BatchHandler<T> next = current;
            current = batch -> interceptor.intercept(batch, new BatchInterceptor.Invocation() {
                @Override
                public Map<Long, Decision> proceed() throws Exception {
                    return next.handle(batch);
                }

                @Override
                @SuppressWarnings("unchecked")
                public Map<Long, Decision> proceed(List<? extends Task<?>> replacement) throws Exception {
                    if (replacement.size() != batch.size()) {
                        throw new IllegalArgumentException("BatchInterceptor must preserve batch size ("
                            + batch.size() + " -> " + replacement.size() + ")");
                    }
                    for (int i = 0; i < batch.size(); i++) {
                        checkSame("BatchInterceptor must preserve task identity and order at index " + i,
                            batch.get(i), replacement.get(i));
                    }
                    return next.handle((List<Task<T>>) List.copyOf(replacement));
                }
            });
        }
        return current;
    }

    private static void checkSame(String rule, Task<?> task, Task<?> replacement) {
        Objects.requireNonNull(replacement, "replacement");
        if (replacement.id() != task.id() || !replacement.topic().equals(task.topic())) {
            throw new IllegalArgumentException(rule + " (" + task.topic() + "#" + task.id() + " -> "
                + replacement.topic() + "#" + replacement.id() + ")");
        }
    }
}
