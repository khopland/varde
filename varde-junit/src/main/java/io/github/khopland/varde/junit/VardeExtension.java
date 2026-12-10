package io.github.khopland.varde.junit;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import javax.sql.DataSource;

import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.engine.VardeEngine;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * JUnit 6 extension providing an isolated embedded Postgres database (or an externally supplied
 * {@link DataSource} via {@link #withDataSource}), movable DB clock ({@code varde.clock_offset}),
 * {@link VardeTester}, and managed {@link Varde} lifecycle.
 */
public final class VardeExtension implements BeforeEachCallback, AfterEachCallback {

    private final List<Consumer<Varde.Builder>> customizers = new ArrayList<>();
    private final AtomicReference<Duration> clockOffset = new AtomicReference<>(Duration.ZERO);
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

    public VardeExtension configure(Consumer<Varde.Builder> customizer) {
        this.customizers.add(Objects.requireNonNull(customizer, "customizer"));
        return this;
    }

    @Override
    public void beforeEach(ExtensionContext context) {
        clockOffset.set(Duration.ZERO);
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
            .managePartitions(false)
            .clockOffsetSupplier(clockOffset::get)
            .heartbeatInterval(Duration.ofMillis(200))
            .nodeLease(Duration.ofSeconds(2));
        for (Consumer<Varde.Builder> c : customizers) {
            c.accept(builder);
        }
        Varde engine = builder.build();
        this.tester = VardeTester.of(List.of(engine), this::advanceClock);
        engine.start();
        this.varde = engine;
    }

    @Override
    public void afterEach(ExtensionContext context) {
        this.tester = null;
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

    /** Current simulated DB clock offset applied via {@code varde.clock_offset}. */
    public Duration clockOffset() {
        return clockOffset.get();
    }

    /**
     * Advances Postgres's {@code varde.tx_now()}/{@code clock_now()} clock and triggers housekeeping,
     * keeping this test node's lease alive as simulated time passes.
     */
    public void advanceClock(Duration delta) {
        if (varde instanceof VardeEngine engine && engine.nodeId() > 0) {
            try (var conn = dataSource().getConnection();
                 var ps = conn.prepareStatement(
                     "UPDATE varde.node SET expires_at = expires_at + (? * interval '1 millisecond') WHERE id = ? AND stopped_at IS NULL")) {
                ps.setLong(1, delta.toMillis());
                ps.setLong(2, engine.nodeId());
                ps.executeUpdate();
            } catch (Exception e) {
                throw new IllegalStateException("Failed to shift test node lease with clock", e);
            }
        }
        advanceClockWithoutHeartbeat(delta);
    }

    /** Advances Postgres's clock without renewing this node's lease (to test lease expiry & fencing). */
    public void advanceClockWithoutHeartbeat(Duration delta) {
        clockOffset.updateAndGet(cur -> cur.plus(delta));
        if (varde instanceof VardeEngine engine) {
            engine.runHousekeepingOnce();
            engine.wakeHousekeeper();
        }
    }

    /** Waits until no tasks remain ready or active on the given topic. */
    public void awaitIdle(TopicRef<?> topic, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        VardeAdmin admin = varde().admin();
        while (System.nanoTime() < deadline) {
            VardeAdmin.TopicStats stats = admin.stats(topic);
            if (stats.ready() == 0 && stats.active() == 0) {
                return;
            }
            try {
                Thread.sleep(15);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted waiting for topic " + topic.name() + " to become idle", e);
            }
        }
        VardeAdmin.TopicStats stats = admin.stats(topic);
        throw new AssertionError("Timed out waiting for topic " + topic.name() + " to become idle: " + stats);
    }
}
