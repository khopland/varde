package io.github.khopland.varde.extension;

import java.time.Duration;
import java.time.InstantSource;
import java.util.Map;
import javax.sql.DataSource;

import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;

/**
 * Runtime context passed to {@link TopicExtension#onStart(ExtensionContext)}.
 */
public interface ExtensionContext {

    /** Varde's primary JDBC {@link DataSource} (e.g. for cluster-wide extension state tables). */
    DataSource dataSource();

    /** Registered Varde node id, or {@code 0} when this node is push-only ({@code processingEnabled=false}). */
    long nodeId();

    /**
     * Engine clock honoring Varde's {@code clockOffsetSupplier}. Time-based extensions (rate
     * limiters, circuit-open timers) should read time from this source so {@code varde-junit}
     * virtual-clock tests remain deterministic.
     */
    InstantSource clock();

    /** Current simulated clock offset (zero in production), added to Postgres server time by the engine. */
    Duration clockOffset();

    /** True when Varde is configured to run DDL schema migrations on startup ({@code false} for Flyway / DML-only roles). */
    boolean migrateSchema();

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
}
