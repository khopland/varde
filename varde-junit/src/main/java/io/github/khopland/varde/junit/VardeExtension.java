package io.github.khopland.varde.junit;

import io.github.khopland.varde.SchemaMigrator;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Supplier;
import javax.sql.DataSource;

import io.github.khopland.varde.Retention;
import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.engine.Debugger;
import io.github.khopland.varde.engine.VardeEngine;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * JUnit 6 extension providing an isolated embedded Postgres database (or an externally supplied
 * {@link DataSource} via {@link #withDataSource}), movable DB clock offset,
 * {@link VardeTester}, and managed {@link Varde} lifecycle.
 */
public final class VardeExtension implements BeforeEachCallback, AfterEachCallback {

    private final List<Consumer<Varde.Builder>> customizers = new ArrayList<>();
    private boolean manualProcessing;
    private VardeTestClock clock = new VardeTestClock();
    private final @Nullable Supplier<DataSource> externalDataSourceSupplier;

    private EmbeddedVardePostgres.@Nullable TestDatabase ownedDatabase;
    private @Nullable DataSource activeDataSource;
    private @Nullable Varde varde;
    private @Nullable VardeTester tester;

    private VardeExtension(@Nullable Supplier<DataSource> externalDataSourceSupplier) {
        this.externalDataSourceSupplier = externalDataSourceSupplier;
    }

    /** Creates an extension backed by a fresh embedded Postgres 17 database per test method. */
    public static VardeExtension create() {
        return new VardeExtension(null);
    }

    /** Creates an extension running against an externally managed {@link DataSource} (e.g. shared with JDBC tests). */
    public static VardeExtension withDataSource(DataSource dataSource) {
        Objects.requireNonNull(dataSource, "dataSource");
        return new VardeExtension(() -> dataSource);
    }

    /** Creates an extension resolving a caller-managed {@link DataSource} before each test. */
    public static VardeExtension withDataSource(Supplier<DataSource> dataSourceSupplier) {
        return new VardeExtension(Objects.requireNonNull(dataSourceSupplier, "dataSourceSupplier"));
    }

    /**
     * Starts each test's engine in manual processing mode: workers only run tasks inside
     * {@code tester().drain(...)}, {@code drainOnly(...)} or a {@code claimOnly(...)} hold.
     * See {@link VardeTester#setManualProcessing(boolean)}.
     */
    public VardeExtension manualProcessing() {
        this.manualProcessing = true;
        return this;
    }

    public VardeExtension configure(Consumer<Varde.Builder> customizer) {
        this.customizers.add(Objects.requireNonNull(customizer, "customizer"));
        return this;
    }

    @Override
    public void beforeEach(ExtensionContext context) {
        VardeTestClock clock = new VardeTestClock();
        this.clock = clock;
        DataSource ds;
        boolean migrate;
        if (externalDataSourceSupplier != null) {
            ds = Objects.requireNonNull(externalDataSourceSupplier.get(), "dataSourceSupplier returned null");
            this.ownedDatabase = null;
            migrate = true;
        } else {
            EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
            this.ownedDatabase = db;
            ds = db.dataSource();
            migrate = false; // already migrated in template DB
        }
        this.activeDataSource = ds;

        Varde.Builder builder = Varde.builder(ds)
            .migrateSchema(migrate)
            .clockOffsetSupplier(clock)
            .defaultRetention(Retention.allOutcomes(Duration.ofDays(7)))
            .heartbeatInterval(Duration.ofMillis(200));
        if (!Debugger.startedThisJvm()) { // or else a test that stops at a breakpoint would lose its task
            builder.nodeLease(Duration.ofSeconds(2));
        }
        for (Consumer<Varde.Builder> c : customizers) {
            c.accept(builder);
        }
        Varde engine = builder.build();
        try {
            if (ownedDatabase != null && !"varde".equals(engine.schema())) {
                SchemaMigrator.migrate(ds, engine.schema());
            }
            clock.attach(engine);
            VardeTester tester = VardeTester.of(List.of(engine), clock::advance, clock::reset);
            if (manualProcessing) {
                tester.setManualProcessing(true); // before start, so no worker claims anything unasked
            }
            this.tester = tester;
            engine.start();
            this.varde = engine;
        } catch (Throwable t) {
            this.tester = null;
            try {
                engine.close();
            } catch (Throwable suppressed) {
                t.addSuppressed(suppressed);
            }
            throw t;
        }
    }

    @Override
    public void afterEach(ExtensionContext context) {
        VardeTester attached = this.tester;
        this.tester = null;
        if (attached != null) {
            attached.close();
        }
        Varde engine = this.varde;
        this.varde = null;
        if (engine != null) {
            engine.close();
        }
        this.activeDataSource = null;
        EmbeddedVardePostgres.TestDatabase db = this.ownedDatabase;
        this.ownedDatabase = null;
        if (db != null) {
            db.close();
        }
    }

    public Varde varde() {
        return Objects.requireNonNull(varde, "VardeExtension has not been initialized");
    }

    /** Returns the {@link VardeTester} attached to this test's engine and movable DB clock. */
    public VardeTester tester() {
        return Objects.requireNonNull(tester, "VardeExtension has not been initialized");
    }

    public DataSource dataSource() {
        return Objects.requireNonNull(activeDataSource, "VardeExtension has not been initialized");
    }

    /** Current simulated DB clock offset applied by {@code DbClock}. */
    public Duration clockOffset() {
        return clock.get();
    }

    /**
     * Advances Varde's simulated DB clock offset and triggers housekeeping,
     * keeping this test node's lease alive as simulated time passes.
     */
    public void advanceClock(Duration delta) {
        clock.advance(delta);
    }

    /** Advances Postgres's clock without renewing this node's lease (to test lease expiry and fencing). */
    public void advanceClockWithoutHeartbeat(Duration delta) {
        clock.advanceWithoutHeartbeat(delta);
    }

    /**
     * Simulates this node losing its lease, as after a long GC pause or a network partition: moves the
     * clock past the node lease without renewing it and waits (up to 10 s) until the node has noticed and
     * goes on as a new node. What it was running is interrupted, isn't committed, and runs again.
     */
    public void simulateLeaseLoss() {
        if (!(varde() instanceof VardeEngine engine)) {
            throw new IllegalStateException("simulateLeaseLoss needs a VardeEngine");
        }
        long node = engine.nodeId();
        clock.advanceWithoutHeartbeat(engine.testHooks().nodeLease().plusSeconds(1));
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (engine.nodeId() == node || !engine.isHealthy()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Node did not notice that its lease expired");
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted waiting for lease loss", e);
            }
        }
    }

    /** Convenience overload of {@link #awaitIdle(String, Duration)} for a bound {@link Topic} handle. */
    public void awaitIdle(Topic<?> topic, Duration timeout) {
        awaitIdle(Objects.requireNonNull(topic, "topic").name(), timeout);
    }

    /** Waits until no tasks remain ready or active on the given topic. */
    public void awaitIdle(Class<? extends TopicSpec<?>> topic, Duration timeout) {
        awaitIdle(SpecResolver.topicName(Objects.requireNonNull(topic, "topic")), timeout);
    }

    /** Waits until no tasks remain ready or active on the named topic. */
    public void awaitIdle(String topicName, Duration timeout) {
        Objects.requireNonNull(topicName, "topicName");
        long deadline = System.nanoTime() + timeout.toNanos();
        VardeAdmin admin = varde().admin();
        while (System.nanoTime() < deadline) {
            VardeAdmin.TopicStats stats = admin.topic(topicName).stats();
            boolean inFlight = varde instanceof VardeEngine engine && engine.testHooks().hasInFlightWorkers(topicName);
            if (stats.ready() == 0 && stats.active() == 0 && !inFlight) {
                return;
            }
            try {
                Thread.sleep(15);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted waiting for topic " + topicName + " to become idle", e);
            }
        }
        VardeAdmin.TopicStats stats = admin.topic(topicName).stats();
        throw new AssertionError("Timed out waiting for topic " + topicName + " to become idle: " + stats);
    }
}
