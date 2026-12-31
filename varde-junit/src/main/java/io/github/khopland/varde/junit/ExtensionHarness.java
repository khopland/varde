package io.github.khopland.varde.junit;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import javax.sql.DataSource;

import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.ClusterAdmin;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.extension.BatchInterceptor;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.PoolUsage;
import io.github.khopland.varde.extension.PushInterceptor;
import io.github.khopland.varde.extension.TaskInterceptor;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;

/**
 * Runs {@link TopicExtension}s the way the engine does, with no database and a clock the test moves,
 * so a custom extension's claim gates and interceptors can be unit-tested in milliseconds.
 *
 * <pre>{@code
 * try (ExtensionHarness h = ExtensionHarness.of(myRateLimit).topic("emails").start()) {
 *     assertThat(h.claim("emails", 10, 10).claimed()).isEqualTo(5);  // 5 tokens
 *     assertThat(h.claim("emails", 10, 10).deferred()).isTrue();      // empty bucket
 *     h.advanceClock(Duration.ofSeconds(1));
 *     assertThat(h.claim("emails", 10, 2).claimed()).isEqualTo(2);   // 2 ready: unused tokens refunded
 * }
 * }</pre>
 *
 * <p>It follows the engine's contract exactly: extensions start in registration order and close in
 * reverse; gates run in registration order, each {@code Allow} narrows the next gate's
 * {@code maxTasks}, the first {@code Defer} stops the chain, and every gate that allowed gets exactly one
 * {@code afterClaim(allowed, claimed)}, in reverse order; interceptors wrap the handler with the first
 * registered extension outermost. It also checks the parts of the contract that are the extension's
 * job, such as {@code beforeClaim} never returning null, and fails the test if they break.
 */
public final class ExtensionHarness implements AutoCloseable {

    /** One evaluation of a topic's claim gates. */
    public record Claim(int allowed, int claimed, @Nullable Duration deferredFor) {

        /** True when a gate deferred the claim (nothing was claimed). */
        public boolean deferred() {
            return deferredFor != null;
        }
    }

    private final List<TopicExtension> extensions;
    private final Map<String, TopicOptions> topics = new LinkedHashMap<>();
    private final java.util.Set<String> batchTopics = new java.util.LinkedHashSet<>();
    private final AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2030-01-01T00:00:00Z"));
    private final AtomicReference<Duration> clockOffset = new AtomicReference<>(Duration.ZERO);
    private final InstantSource clock = now::get;
    private final List<String> woken = new CopyOnWriteArrayList<>();
    private final Map<String, List<ClaimGate>> gates = new ConcurrentHashMap<>();
    private final Map<String, List<PushInterceptor>> pushInterceptors = new ConcurrentHashMap<>();
    private final AtomicInteger liveNodes = new AtomicInteger(1);
    private final AtomicReference<Supplier<Optional<PoolUsage>>> poolUsageSupplier =
        new AtomicReference<>(Optional::empty);
    private final Map<String, VardeAdmin.ConcurrencyOverride> concurrencyOverrides = new ConcurrentHashMap<>();
    private final List<BiConsumer<String, VardeAdmin.@Nullable ConcurrencyOverride>> overrideListeners =
        new CopyOnWriteArrayList<>();
    private @Nullable DataSource dataSource;
    private boolean started;
    private boolean closed;

    private ExtensionHarness(List<TopicExtension> extensions) {
        this.extensions = List.copyOf(extensions);
    }

    /** A harness for these extensions, in registration order. */
    public static ExtensionHarness of(TopicExtension... extensions) {
        return new ExtensionHarness(List.of(extensions));
    }

    /** Registers a worker topic with default options. */
    public ExtensionHarness topic(String topic) {
        return topic(topic, TopicOptions.builder().build());
    }

    /** Registers a worker topic with these options. */
    public ExtensionHarness topic(String topic, TopicOptions options) {
        requireNotStarted();
        topics.put(Objects.requireNonNull(topic, "topic"), Objects.requireNonNull(options, "options"));
        return this;
    }

    /** Registers a batch-handler worker topic with default options. */
    public ExtensionHarness batchTopic(String topic) {
        return batchTopic(topic, TopicOptions.builder().build());
    }

    /** Registers a batch-handler worker topic with these options. */
    public ExtensionHarness batchTopic(String topic, TopicOptions options) {
        topic(topic, options);
        batchTopics.add(topic);
        return this;
    }

    /** The data source {@link ExtensionContext#dataSource()} returns (default: none; calling it fails). */
    public ExtensionHarness dataSource(DataSource dataSource) {
        requireNotStarted();
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        return this;
    }

    /**
     * How many live nodes {@code admin().cluster().nodes()} reports (default 1, this node). Can change after
     * {@link #start()}, to simulate nodes joining and leaving.
     */
    public ExtensionHarness liveNodes(int count) {
        if (count < 1) {
            throw new IllegalArgumentException("count must be >= 1 (this node is alive)");
        }
        liveNodes.set(count);
        return this;
    }

    /**
     * Sets a dynamic supplier for {@link ExtensionContext#poolUsage()} (default: {@link Optional#empty()}).
     * Can be updated before or after {@link #start()} to simulate pool pressure spikes and recovery.
     */
    public ExtensionHarness poolUsage(Supplier<Optional<PoolUsage>> supplier) {
        poolUsageSupplier.set(Objects.requireNonNull(supplier, "supplier"));
        return this;
    }

    /**
     * Sets a fixed {@link PoolUsage} snapshot for {@link ExtensionContext#poolUsage()}, or {@code null}
     * to report unavailable pool metrics. Can be updated before or after {@link #start()}.
     */
    public ExtensionHarness poolUsage(@Nullable PoolUsage usage) {
        Optional<PoolUsage> value = Optional.ofNullable(usage);
        poolUsageSupplier.set(() -> value);
        return this;
    }

    /** Sets the harness clock (default 2030-01-01T00:00:00Z). */
    public ExtensionHarness at(Instant instant) {
        Instant previous = now.getAndSet(Objects.requireNonNull(instant, "instant"));
        if (started) {
            Duration shift = Duration.between(previous, instant);
            clockOffset.updateAndGet(o -> o.plus(shift));
        }
        return this;
    }

    /** Calls {@link TopicExtension#onStart} on every extension, in registration order. */
    public ExtensionHarness start() {
        requireNotStarted();
        started = true;
        ExtensionContext context = new HarnessContext();
        for (TopicExtension extension : extensions) {
            extension.onStart(context);
        }
        return this;
    }

    /** The harness clock, as extensions see it through {@link ExtensionContext#clock()}. */
    public Instant now() {
        return now.get();
    }

    /** Moves the clock forward. */
    public void advanceClock(Duration delta) {
        Objects.requireNonNull(delta, "delta");
        if (delta.isNegative()) {
            throw new IllegalArgumentException("delta must be >= 0");
        }
        now.updateAndGet(t -> t.plus(delta));
        clockOffset.updateAndGet(o -> o.plus(delta));
    }

    /**
     * Evaluates {@code topic}'s claim gates for a worker that wants up to {@code maxTasks} tasks, as if
     * {@code ready} tasks were waiting: the claim gets {@code min(allowed, ready)} of them, and that is
     * what each gate's {@code afterClaim} sees.
     */
    public Claim claim(String topic, int maxTasks, int ready) {
        requireStarted();
        if (maxTasks < 1) {
            throw new IllegalArgumentException("maxTasks must be >= 1");
        }
        if (ready < 0) {
            throw new IllegalArgumentException("ready must be >= 0");
        }
        List<ClaimGate> chain = gates(topic);
        int[] granted = new int[chain.size()];
        int acquired = 0;
        int limit = maxTasks;
        Duration defer = null;
        try {
            for (int i = 0; i < chain.size(); i++) {
                ClaimGate.ClaimPermit permit = chain.get(i).beforeClaim(limit);
                if (permit == null) {
                    throw new AssertionError("ClaimGate " + i + " on '" + topic + "' returned null from beforeClaim");
                }
                switch (permit) {
                    case ClaimGate.ClaimPermit.Allow a -> {
                        granted[i] = Math.min(a.maxTasks(), limit);
                        acquired = i + 1;
                        limit = granted[i];
                    }
                    case ClaimGate.ClaimPermit.Defer d -> defer = d.delay();
                }
                if (defer != null) {
                    break;
                }
            }
        } catch (RuntimeException | Error e) {
            unwind(chain, granted, acquired, 0);
            throw e;
        }
        if (defer != null) {
            unwind(chain, granted, acquired, 0);
            return new Claim(0, 0, defer);
        }
        int claimed = Math.min(limit, ready);
        unwind(chain, granted, acquired, claimed);
        return new Claim(limit, claimed, null);
    }

    /**
     * Notifies {@code topic}'s claim gates that {@code claimed} previously claimed tasks finished executing,
     * invoking {@link ClaimGate#onBatchFinished(int)} in reverse gate order just as the engine does.
     */
    public void finishBatch(String topic, int claimed) {
        requireStarted();
        if (claimed < 1) {
            throw new IllegalArgumentException("claimed must be >= 1");
        }
        List<ClaimGate> chain = gates(topic);
        for (int i = chain.size() - 1; i >= 0; i--) {
            chain.get(i).onBatchFinished(claimed);
        }
    }

    private static void unwind(List<ClaimGate> chain, int[] granted, int acquired, int claimed) {
        for (int i = acquired - 1; i >= 0; i--) {
            chain.get(i).afterClaim(granted[i], Math.min(claimed, granted[i]));
        }
    }

    /**
     * Runs a producer push draft through the extensions' {@link PushInterceptor}s for its topic, in
     * registration order, returning the resulting draft.
     */
    public <T> TaskDraft<T> push(TaskDraft<T> draft) {
        return push(draft, PushInterceptor.PushContext.producer());
    }

    /**
     * Runs {@code draft} through the extensions' {@link PushInterceptor}s for its topic, in
     * registration order, returning the resulting draft. Works for both registered topics and
     * producer-only topics (where {@code pushInterceptor} receives {@code options == null}).
     */
    @SuppressWarnings("unchecked")
    public <T> TaskDraft<T> push(TaskDraft<T> draft, PushInterceptor.PushContext context) {
        requireStarted();
        Objects.requireNonNull(draft, "draft");
        Objects.requireNonNull(context, "context");
        List<PushInterceptor> chain = pushInterceptors(draft.topicName());
        TaskDraft<T> current = draft;
        for (PushInterceptor interceptor : chain) {
            TaskDraft<?> next = Objects.requireNonNull(
                interceptor.beforePush(current, context), "PushInterceptor returned null");
            if (!next.sameTopic(current)) {
                throw new IllegalStateException("PushInterceptor must not change a draft's topic ("
                    + current.topicName() + " -> " + next.topicName() + ")");
            }
            current = (TaskDraft<T>) next;
        }
        return current;
    }

    /**
     * Runs a single-task handler through {@code topic}'s task interceptors, with the task in {@link TopicScope}. An exception the chain
     * throws becomes {@link Decision#retry(Throwable)}, as the engine's default retry policy would make it.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public <T> Decision run(String topic, Task<T> task, TaskHandler<T> handler) {
        requireStarted();
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(handler, "handler");
        TopicOptions options = options(topic);
        List<TaskInterceptor> chain = new ArrayList<>();
        for (TopicExtension ext : extensions) {
            if (ext.appliesTo(topic, options)) {
                TaskInterceptor ti = ext.taskInterceptor(topic, options);
                if (ti != null) {
                    chain.add(ti);
                }
            }
        }
        TaskHandler current = handler;
        for (int i = chain.size() - 1; i >= 0; i--) {
            TaskInterceptor interceptor = chain.get(i);
            TaskHandler next = current;
            current = t -> interceptor.intercept(t, new TaskInterceptor.Invocation() {
                @Override
                public Decision proceed() throws Exception {
                    return next.handle(t);
                }

                @Override
                public Decision proceed(Task<?> replacement) throws Exception {
                    Objects.requireNonNull(replacement, "replacement");
                    if (replacement.id() != t.id() || !replacement.topic().equals(t.topic())) {
                        throw new IllegalArgumentException(
                            "TaskInterceptor must preserve task id and topic ("
                                + t.topic() + "#" + t.id() + " -> "
                                + replacement.topic() + "#" + replacement.id() + ")");
                    }
                    return next.handle(replacement);
                }
            });
        }
        try {
            TaskHandler intercepted = current;
            return Objects.requireNonNull(TopicScope.call(task, () -> intercepted.handle(task)), "handler returned null Decision");
        } catch (Exception e) {
            return Decision.retry(e);
        }
    }

    /** Runs a batch handler through {@code topic}'s batch interceptors; a thrown exception, or a decision for a task that is not in it, retries every task. */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public <T> Map<Long, Decision> runBatch(String topic, List<Task<T>> batch, BatchHandler<T> handler) {
        requireStarted();
        Objects.requireNonNull(batch, "batch");
        Objects.requireNonNull(handler, "handler");
        TopicOptions options = options(topic);
        List<BatchInterceptor> chain = new ArrayList<>();
        for (TopicExtension ext : extensions) {
            if (ext.appliesTo(topic, options)) {
                BatchInterceptor bi = ext.batchInterceptor(topic, options);
                if (bi != null) {
                    chain.add(bi);
                }
            }
        }
        BatchHandler current = handler;
        for (int i = chain.size() - 1; i >= 0; i--) {
            BatchInterceptor interceptor = chain.get(i);
            BatchHandler next = current;
            current = b -> interceptor.intercept(b, new BatchInterceptor.Invocation() {
                @Override
                public Map<Long, Decision> proceed() throws Exception {
                    return next.handle(b);
                }

                @Override
                public Map<Long, Decision> proceed(List<? extends Task<?>> replacement) throws Exception {
                    Objects.requireNonNull(replacement, "replacement");
                    if (replacement.size() != b.size()) {
                        throw new IllegalArgumentException(
                            "BatchInterceptor must preserve batch size ("
                                + b.size() + " -> " + replacement.size() + ")");
                    }
                    for (int j = 0; j < b.size(); j++) {
                        Task<?> orig = (Task<?>) b.get(j);
                        Task<?> rep = Objects.requireNonNull(replacement.get(j), "replacement task at index " + j);
                        if (rep.id() != orig.id() || !rep.topic().equals(orig.topic())) {
                            throw new IllegalArgumentException(
                                "BatchInterceptor must preserve task identity and order at index " + j + " ("
                                    + orig.topic() + "#" + orig.id() + " -> "
                                    + rep.topic() + "#" + rep.id() + ")");
                        }
                    }
                    return next.handle(List.copyOf(replacement));
                }
            });
        }
        Map<Long, Decision> out = new LinkedHashMap<>();
        try {
            Map<Long, Decision> returned = Objects.requireNonNull(current.handle(Collections.unmodifiableList(batch)),
                "handler returned no decisions");
            Set<Long> unknown = new LinkedHashSet<>(returned.keySet());
            batch.forEach(task -> unknown.remove(task.id()));
            if (!unknown.isEmpty()) {
                throw new IllegalStateException("handler returned decisions for tasks that are not in the batch: " + unknown);
            }
            for (Task<T> task : batch) {
                Decision d = returned.get(task.id());
                out.put(task.id(), d != null ? d : Decision.success());
            }
        } catch (Exception e) {
            for (Task<T> task : batch) {
                out.put(task.id(), Decision.retry(e));
            }
        }
        return out;
    }

    /** Topics the extensions woke through {@link ExtensionContext#wakeTopic} or {@code announceReady}, in order. */
    public List<String> woken() {
        return List.copyOf(woken);
    }

    /** Clears {@link #woken()}. */
    public void clearWoken() {
        woken.clear();
    }

    /** Each extension's {@link TopicExtension#diagnostics()}, by name. */
    public Map<String, Map<String, String>> diagnostics() {
        Map<String, Map<String, String>> out = new LinkedHashMap<>();
        for (TopicExtension ext : extensions) {
            out.put(ext.name(), ext.diagnostics());
        }
        return out;
    }

    /** Calls {@link TopicExtension#onClose} on every extension, in reverse registration order. */
    @Override
    public void close() {
        if (!started || closed) {
            return;
        }
        closed = true;
        for (int i = extensions.size() - 1; i >= 0; i--) {
            extensions.get(i).onClose();
        }
    }

    private List<PushInterceptor> pushInterceptors(String topic) {
        return pushInterceptors.computeIfAbsent(topic, t -> {
            TopicOptions options = topics.get(t);
            List<PushInterceptor> chain = new ArrayList<>();
            for (TopicExtension ext : extensions) {
                PushInterceptor interceptor = ext.pushInterceptor(t, options);
                if (interceptor != null) {
                    chain.add(interceptor);
                }
            }
            return List.copyOf(chain);
        });
    }

    private List<ClaimGate> gates(String topic) {
        return gates.computeIfAbsent(topic, t -> {
            TopicOptions options = options(t);
            List<ClaimGate> chain = new ArrayList<>();
            for (TopicExtension ext : extensions) {
                if (ext.appliesTo(t, options)) {
                    ClaimGate gate = ext.claimGate(t, options);
                    if (gate != null) {
                        chain.add(gate);
                    }
                }
            }
            return List.copyOf(chain);
        });
    }

    private TopicOptions options(String topic) {
        TopicOptions options = topics.get(Objects.requireNonNull(topic, "topic"));
        if (options == null) {
            throw new IllegalArgumentException("Topic '" + topic + "' is not registered; call topic(\"" + topic + "\") first");
        }
        return options;
    }

    private void requireStarted() {
        if (!started || closed) {
            throw new IllegalStateException("Call start() first (and not after close())");
        }
    }

    private void requireNotStarted() {
        if (started) {
            throw new IllegalStateException("Configure the harness before start()");
        }
    }

    /**
     * Sets or clears the simulated database runtime {@link VardeAdmin.ConcurrencyOverride} for {@code topic}
     * and notifies any registered {@link ExtensionContext#onConcurrencyOverrideChanged} listeners.
     */
    public ExtensionHarness concurrencyOverride(String topic, VardeAdmin.@Nullable ConcurrencyOverride override) {
        Objects.requireNonNull(topic, "topic");
        if (override == null) {
            concurrencyOverrides.remove(topic);
        } else {
            concurrencyOverrides.put(topic, override);
        }
        for (BiConsumer<String, VardeAdmin.@Nullable ConcurrencyOverride> listener : overrideListeners) {
            listener.accept(topic, override);
        }
        return this;
    }

    private final class HarnessContext implements ExtensionContext {
        @Override
        public DataSource dataSource() {
            DataSource ds = dataSource;
            if (ds == null) {
                throw new IllegalStateException("ExtensionHarness has no DataSource; set one with dataSource(...)");
            }
            return ds;
        }

        @Override
        public long nodeId() {
            return 1L;
        }

        @Override
        public InstantSource clock() {
            return clock;
        }

        @Override
        public Duration clockOffset() {
            return clockOffset.get();
        }

        /**
         * Answers {@code cluster().nodes()} with {@link ExtensionHarness#liveNodes(int)} alive nodes; every other method
         * throws.
         */
        @Override
        public VardeAdmin admin() {
            return answersOnly(VardeAdmin.class, "cluster", () -> answersOnly(ClusterAdmin.class, "nodes", this::nodes));
        }

        @SuppressWarnings("ReferenceEquality") // a proxy is equal only to itself
        private static <T> T answersOnly(Class<T> type, String name, Supplier<?> answer) {
            return type.cast(java.lang.reflect.Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type},
                (proxy, method, args) -> switch (method.getName()) {
                    case String called when called.equals(name) -> answer.get();
                    case "toString" -> "ExtensionHarness " + type.getSimpleName();
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> args != null && args.length == 1 && proxy == args[0];
                    default -> throw new UnsupportedOperationException("ExtensionHarness's admin() only answers"
                        + " cluster().nodes(); test " + method.getName() + "() against VardeExtension");
                }));
        }

        private List<VardeAdmin.NodeInfo> nodes() {
            Instant t = now.get();
            List<VardeAdmin.NodeInfo> out = new ArrayList<>();
            for (int i = liveNodes.get(); i >= 1; i--) {
                out.add(VardeAdmin.NodeInfo.builder(i, "harness-node-" + i, t, t, t.plus(Duration.ofSeconds(30)))
                    .alive(true)
                    .build());
            }
            return out;
        }

        @Override
        public Map<String, TopicOptions> workerTopics() {
            return Collections.unmodifiableMap(topics);
        }

        @Override
        public void wakeTopic(String topic) {
            woken.add(topic);
        }

        @Override
        public void announceReady(String topic) {
            woken.add(topic);
        }

        @Override
        public Optional<PoolUsage> poolUsage() {
            return Objects.requireNonNull(poolUsageSupplier.get().get(), "poolUsage supplier returned null");
        }

        @Override
        public boolean isBatchTopic(String topic) {
            return batchTopics.contains(Objects.requireNonNull(topic, "topic"));
        }

        @Override
        public Optional<VardeAdmin.ConcurrencyOverride> concurrencyOverride(String topic) {
            return Optional.ofNullable(concurrencyOverrides.get(Objects.requireNonNull(topic, "topic")));
        }

        @Override
        public void onConcurrencyOverrideChanged(BiConsumer<String, VardeAdmin.@Nullable ConcurrencyOverride> listener) {
            overrideListeners.add(Objects.requireNonNull(listener, "listener"));
        }
    }
}
