package io.github.khopland.varde.extension;

import java.time.Duration;
import java.time.InstantSource;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiConsumer;
import javax.sql.DataSource;

import io.github.khopland.varde.ConcurrencyOverride;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;

import org.jspecify.annotations.Nullable;

/**
 * Runtime context passed to {@link TopicExtension#onStart(ExtensionContext)}.
 */
public interface ExtensionContext {

    /** Varde's primary JDBC {@link DataSource} (e.g. for cluster-wide extension state tables). */
    DataSource dataSource();

    /** Registered Varde node id, or {@code 0} when this node is producer-only ({@code Varde.Builder.producerOnly()}). */
    long nodeId();

    /**
     * The time by the database's clock, which this node follows, moved by Varde's {@code clockOffsetSupplier}. Time-based
     * extensions (rate limiters, circuit-open timers) should read time from this source, so that nodes with a wrong clock
     * agree with the others and {@code varde-junit} virtual-clock tests remain deterministic.
     */
    InstantSource clock();

    /** Current simulated clock offset (zero in production), added to Postgres server time by the engine. */
    Duration clockOffset();

    /** The Postgres schema Varde's tables live in ({@code "varde"} unless configured otherwise). */
    default String schema() {
        return "varde";
    }

    /** Administrative and inspection API (e.g. queue stats, pause/resume, cancel). */
    VardeAdmin admin();

    /**
     * The owning {@link Varde} engine, for extensions that enqueue tasks or bind to the engine's
     * schema and lifecycle.
     */
    default Varde varde() {
        throw new UnsupportedOperationException("varde() is not available in this ExtensionContext");
    }

    /**
     * The engine's payload codecs: every resolver registered with {@link Varde.Builder#codecs}, followed by
     * {@link PayloadCodecs#builtIn()}. Companion modules use these to store their own payloads with the same
     * serialization (and, where a resolver encrypts, the same protection) as task payloads.
     */
    default PayloadCodecs codecs() {
        return PayloadCodecs.builtIn();
    }

    /**
     * The engine's {@link TransactionBinding} (for example Spring's {@code @Transactional} bridge), so companion
     * modules can join the caller's transaction exactly like {@link Varde#push}. {@link TransactionBinding#NONE}
     * when none is configured.
     */
    default TransactionBinding transactionBinding() {
        return TransactionBinding.NONE;
    }

    /** Unmodifiable view of topics actively processed by local workers on this node and their effective options. */
    Map<String, TopicOptions> workerTopics();

    /**
     * Immediately wakes local worker(s) for {@code topic}, including workers currently sleeping in a
     * {@link ClaimGate.ClaimPermit.Defer}.
     */
    void wakeTopic(String topic);

    /**
     * Wakes local workers and schedules a cross-node {@code NOTIFY} wake-up for {@code topic}.
     */
    void announceReady(String topic);

    /**
     * Point-in-time read-only snapshot of the engine's connection pool utilization and recent
     * wait pressure, or empty when the underlying {@link DataSource} is unpooled or does not
     * expose pool metrics (HikariCP and Agroal with metrics enabled are supported).
     */
    default Optional<PoolUsage> poolUsage() {
        return Optional.empty();
    }

    /**
     * True when {@code topic} is registered with a {@link io.github.khopland.varde.BatchHandler}
     * on this node (whose {@link TopicOptions#concurrency()} counts concurrent batches rather than
     * individual tasks).
     */
    default boolean isBatchTopic(String topic) {
        return false;
    }

    /**
     * Current persisted runtime concurrency override followed for {@code topic} on this node,
     * or empty when no override is active in the database (or the topic is not processed locally).
     * Updated on startup before workers start and on every heartbeat.
     */
    default Optional<ConcurrencyOverride> concurrencyOverride(String topic) {
        return Optional.empty();
    }

    /**
     * Registers a listener invoked whenever the persisted runtime {@link ConcurrencyOverride}
     * followed for a locally processed topic is set, changed, or cleared (passed {@code null} when cleared).
     * Invoked outside heartbeat database transactions and locks.
     */
    default void onConcurrencyOverrideChanged(BiConsumer<String, @Nullable ConcurrencyOverride> listener) {
    }
}
