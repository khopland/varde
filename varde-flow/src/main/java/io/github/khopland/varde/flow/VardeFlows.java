package io.github.khopland.varde.flow;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.SqlSchema;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Entry point of Varde Flow: checkpointed tasks (Tier 3) today, durable workflows (Tier 4) in a later release.
 *
 * <p>Mirrors {@code VardeFeeds}: it implements {@code Consumer<Varde.Builder>} for one-line wiring, binds to the
 * engine when {@link Varde#start()} runs, creates its tables then (unless {@link Builder#migrateSchema(boolean)
 * migrateSchema(false)}), and stores values with the engine's {@link io.github.khopland.varde.PayloadCodecs}:
 * <pre>{@code
 * VardeFlows flows = VardeFlows.builder().build();
 *
 * Varde varde = Varde.builder(dataSource)
 *     .codecs(new JacksonPayloadCodecs(mapper))
 *     .configure(flows)
 *     .topic(INVOICES, TopicOptions.defaults(), flows.checkpointed((task, cp) -> {
 *         byte[] pdf = cp.use(renderer).render(task.payload().invoiceId());
 *         String url = cp.use(storage).put(task.payload().invoiceId(), pdf);
 *         cp.use(mailer).sendInvoice(task.payload().email(), url);
 *         return Decision.success();
 *     }))
 *     .build();
 * }</pre>
 *
 * <p>Pay for what you use: checkpointed tasks register no topics, start no threads and open no {@code LISTEN}
 * connection. A handler that never runs a step never touches the flow tables.
 *
 * <p>Orphaned checkpoints (left by tasks that finished without succeeding, such as cancelled, filtered, expired or
 * discarded ones) are pruned once they are older than {@link Builder#orphanedCheckpointRetention(Duration)} and
 * their task is neither queued nor dead-lettered: opportunistically by checkpointed handlers at most once per
 * {@link Builder#checkpointPruneInterval(Duration)}, or on demand with {@link #pruneOrphanedCheckpoints()}. A revived
 * dead letter gets a new task id and adopts the dead letter's checkpoints when it runs its first step, so keep the
 * retention longer than a revived task may wait in the queue.
 */
public final class VardeFlows implements Consumer<Varde.Builder>, AutoCloseable {

    static final Duration DEFAULT_ORPHAN_RETENTION = Duration.ofDays(7);
    static final Duration DEFAULT_PRUNE_INTERVAL = Duration.ofHours(1);
    private static final int PRUNE_BATCH = 1_000;

    private static final Logger log = LoggerFactory.getLogger(VardeFlows.class);

    private final boolean migrateSchema;
    private final CheckpointValues values;
    private final CheckpointCodecs checkpointCodecs;
    private final Duration orphanRetention;
    private final Duration pruneInterval;

    private volatile @Nullable FlowRuntime runtime;
    private final AtomicReference<Instant> nextPrune = new AtomicReference<>(Instant.MIN);

    private VardeFlows(Builder builder) {
        this.migrateSchema = builder.migrateSchema;
        this.values = new CheckpointValues(builder.typeAliases);
        this.checkpointCodecs = builder.checkpointCodecs;
        this.orphanRetention = builder.orphanRetention;
        this.pruneInterval = builder.pruneInterval;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Registers Varde Flow's lifecycle extension on {@code builder}; use via {@code Varde.builder(ds).configure(flows)}. */
    @Override
    public void accept(Varde.Builder builder) {
        configure(builder);
    }

    /**
     * Registers Varde Flow's lifecycle extension on {@code builder}. Checkpointed tasks need nothing else: no
     * topics, threads or listeners are added.
     */
    public Varde.Builder configure(Varde.Builder builder) {
        Objects.requireNonNull(builder, "builder");
        builder.extension(new LifecycleExtension());
        return builder;
    }

    // -------------------------------------------------------------------------
    // Tier 3: Checkpointed tasks
    // -------------------------------------------------------------------------

    /**
     * Wraps {@code handler} so its {@link Checkpoints} steps survive retries: on each attempt, steps completed by
     * earlier attempts return their stored result instead of running again.
     *
     * <ul>
     *   <li>{@link Decision#success()}: the task's checkpoints are deleted in the same transaction that records
     *       the success.</li>
     *   <li>Retries, {@link Decision#later(Duration)} and dead letters keep them, so the next attempt resumes after
     *       the last completed step. A revived dead letter ({@code VardeAdmin.reviveDeadLetters} or
     *       {@code reviveWithPayload}) runs under a new task id and adopts the dead letter's checkpoints on its first
     *       step.</li>
     *   <li>A {@link CheckpointException} (steps renamed or reordered, a stored type that no longer resolves, a
     *       result whose type cannot be captured) dead-letters the task, whatever the handler returned, since
     *       retrying the same code cannot succeed.</li>
     * </ul>
     *
     * <p>Works on {@code FIFO} and {@code SINGULAR} topics, and on encrypted ones through
     * {@code VardeCrypto.decryptingTaskHandler}. The returned handler can be registered before the engine is built;
     * it needs the engine to be {@linkplain #configure configured} with this {@code VardeFlows} and started.
     */
    public <T> TaskHandler<T> checkpointed(CheckpointedHandler<T> handler) {
        Objects.requireNonNull(handler, "handler");
        return task -> {
            FlowRuntime rt = requireRuntime();
            CheckpointSession session = new CheckpointSession(task, rt);
            Decision decision;
            try {
                decision = handler.handle(task, session);
            } catch (Exception e) {
                CheckpointException failure = session.failure();
                if (failure != null) {
                    if (!failure.equals(e)) {
                        failure.addSuppressed(e);
                    }
                    return Decision.deadLetter(failure);
                }
                throw e;
            } finally {
                maybePrune(rt);
            }
            CheckpointException failure = session.failure();
            if (failure != null) {
                return Decision.deadLetter(failure);
            }
            if (decision instanceof Decision.Success && session.touched()) {
                long taskId = task.id();
                task.onCommit(conn -> rt.store().deleteTask(conn, taskId));
            }
            return decision;
        };
    }

    /**
     * Deletes checkpoints older than {@link Builder#orphanedCheckpointRetention(Duration)} whose task is neither
     * queued nor dead-lettered (it finished some other way than success, or was deleted). Safe to run at any time and
     * on several nodes at once.
     *
     * @return the number of checkpoints deleted
     */
    public int pruneOrphanedCheckpoints() {
        FlowRuntime rt = requireRuntime();
        Instant cutoff = rt.now().minus(orphanRetention);
        int total = 0;
        try {
            int deleted;
            do {
                deleted = rt.store().pruneOrphans(cutoff, PRUNE_BATCH);
                total += deleted;
            } while (deleted == PRUNE_BATCH);
        } catch (SQLException e) {
            throw new VardeException("Failed to prune orphaned flow checkpoints", e);
        }
        return total;
    }

    /** One bounded prune batch, at most once per prune interval on this node; never fails the task. */
    private void maybePrune(FlowRuntime rt) {
        if (pruneInterval.isZero()) {
            return;
        }
        Instant now = rt.now();
        Instant due = nextPrune.get();
        if (now.isBefore(due) || !nextPrune.compareAndSet(due, now.plus(pruneInterval))) {
            return;
        }
        try {
            int deleted = rt.store().pruneOrphans(now.minus(orphanRetention), PRUNE_BATCH);
            if (deleted > 0) {
                log.debug("Pruned {} orphaned flow checkpoints", deleted);
            }
        } catch (SQLException | RuntimeException e) {
            log.warn("Pruning orphaned flow checkpoints failed: {}", e.toString());
        }
    }

    private FlowRuntime requireRuntime() {
        FlowRuntime rt = runtime;
        if (rt == null) {
            throw new IllegalStateException(
                "VardeFlows is not running: register it with Varde.builder(ds).configure(flows) and call varde.start()");
        }
        return rt;
    }

    /** Unbinds from the engine; the engine also does this on {@link Varde#close()}. */
    @Override
    public void close() {
        runtime = null;
    }

    private final class LifecycleExtension implements TopicExtension {
        @Override
        public String name() {
            return "varde-flow";
        }

        @Override
        public boolean appliesTo(String topic, TopicOptions options) {
            return false;
        }

        @Override
        public void onStart(ExtensionContext context) {
            SqlSchema schema = SqlSchema.of(context.schema());
            CheckpointStore store = new CheckpointStore(context.dataSource(), schema);
            if (migrateSchema) {
                store.migrate();
            }
            runtime = new FlowRuntime(store, values, context.codecs(), checkpointCodecs, context.clock());
        }

        @Override
        public void onClose() {
            VardeFlows.this.close();
        }
    }

    public static final class Builder {
        private boolean migrateSchema = true;
        private final Map<String, Class<?>> typeAliases = new LinkedHashMap<>();
        private CheckpointCodecs checkpointCodecs = CheckpointCodecs.ENGINE;
        private Duration orphanRetention = DEFAULT_ORPHAN_RETENTION;
        private Duration pruneInterval = DEFAULT_PRUNE_INTERVAL;

        private Builder() {}

        /**
         * Whether to create the flow tables when the engine starts (default {@code true}). Turn off when the schema is
         * managed by Flyway or a DDL-privileged role; the DDL is {@code io/github/khopland/varde/flow/db/V001__varde_flow.sql}.
         */
        public Builder migrateSchema(boolean migrateSchema) {
            this.migrateSchema = migrateSchema;
            return this;
        }

        /**
         * Replays values stored under the class name {@code legacyClassName} as {@code targetType}, so renaming or
         * moving a class does not break tasks that checkpointed it before the deploy.
         */
        public Builder typeAlias(String legacyClassName, Class<?> targetType) {
            Objects.requireNonNull(legacyClassName, "legacyClassName");
            Objects.requireNonNull(targetType, "targetType");
            if (legacyClassName.isBlank()) {
                throw new IllegalArgumentException("legacyClassName must not be blank");
            }
            Class<?> previous = typeAliases.putIfAbsent(legacyClassName, targetType);
            if (previous != null && previous != targetType) {
                throw new IllegalArgumentException("Type alias '" + legacyClassName + "' already maps to " + previous.getName());
            }
            return this;
        }

        /** Chooses the codecs that store checkpoint values per task (default: the engine's codecs). */
        public Builder checkpointCodecs(CheckpointCodecs checkpointCodecs) {
            this.checkpointCodecs = Objects.requireNonNull(checkpointCodecs, "checkpointCodecs");
            return this;
        }

        /** How old an orphaned checkpoint must be before it is pruned (default 7 days). */
        public Builder orphanedCheckpointRetention(Duration retention) {
            Objects.requireNonNull(retention, "retention");
            if (retention.isNegative()) {
                throw new IllegalArgumentException("orphanedCheckpointRetention must not be negative");
            }
            this.orphanRetention = retention;
            return this;
        }

        /**
         * How often checkpointed handlers on this node prune one batch of orphaned checkpoints (default 1 hour);
         * {@link Duration#ZERO} turns automatic pruning off (use {@link VardeFlows#pruneOrphanedCheckpoints()}).
         */
        public Builder checkpointPruneInterval(Duration interval) {
            Objects.requireNonNull(interval, "interval");
            if (interval.isNegative()) {
                throw new IllegalArgumentException("checkpointPruneInterval must not be negative");
            }
            this.pruneInterval = interval;
            return this;
        }

        public VardeFlows build() {
            return new VardeFlows(this);
        }
    }
}
