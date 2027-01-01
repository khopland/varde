package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.engine.ConnectionWaits.Recent;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Which waits for a connection are worth telling about, and for how long. */
class ConnectionWaitsTest {

    private static final Duration ALMOST = ConnectionWaits.LONG.minusNanos(1);

    private final AtomicLong nanos = new AtomicLong(Duration.ofHours(1).toNanos());
    /** Not a pool that Varde knows, so it never seems to have room. */
    private final ConnectionWaits waits = new ConnectionWaits(source(() -> { }), nanos::get);

    /** Runs this when it is asked for a connection. */
    private static DataSource source(Runnable meanwhile) {
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(), new Class<?>[] {DataSource.class}, (_, method, _) -> {
            if (method.getName().equals("isWrapperFor")) {
                return false;
            }
            meanwhile.run();
            return null;
        });
    }

    private void waitFor(ConnectionWaits waits, Duration time) throws SQLException {
        waits.connect(source(() -> nanos.addAndGet(time.toNanos())));
    }

    @Test
    void remembersLongWaitsForAWhile() throws SQLException {
        waitFor(waits, ALMOST);
        assertThat(waits.recent()).isEmpty();
        waitFor(waits, ConnectionWaits.LONG);
        assertThat(waits.recent()).hasValue(new Recent(1, 0, ConnectionWaits.LONG));
        waitFor(waits, Duration.ofSeconds(3));
        assertThat(waits.recent()).hasValue(new Recent(2, 0, Duration.ofSeconds(3)));

        nanos.addAndGet(ConnectionWaits.MEMORY.minusSeconds(3).toNanos());
        assertThat(waits.recent()).as("the first ended just so long ago").hasValue(new Recent(2, 0, Duration.ofSeconds(3)));
        nanos.addAndGet(1);
        assertThat(waits.recent()).hasValue(new Recent(1, 0, Duration.ofSeconds(3)));
        nanos.addAndGet(ConnectionWaits.MEMORY.toNanos());
        assertThat(waits.recent()).isEmpty();
    }

    /** This is how it ends when the pool gives up. */
    @Test
    void remembersALongWaitForNothing() {
        for (Duration time : List.of(ALMOST, ConnectionWaits.LONG)) {
            assertThatThrownBy(() -> waits.connect(source(() -> {
                nanos.addAndGet(time.toNanos());
                throw new IllegalStateException("no connection");
            }))).hasMessage("no connection");
            assertThat(waits.recent()).isEqualTo(time.equals(ALMOST) ? Optional.empty() : Optional.of(new Recent(1, 0, time)));
        }
    }

    @Test
    void countsACallThatStillWaits() throws SQLException {
        waitFor(waits, Duration.ofSeconds(2));
        AtomicReference<Object> early = new AtomicReference<>();
        AtomicReference<Object> late = new AtomicReference<>();
        waits.connect(source(() -> {
            nanos.addAndGet(ALMOST.toNanos());
            early.set(waits.recent().orElseThrow());
            nanos.addAndGet(1);
            late.set(waits.recent().orElseThrow());
        }));
        assertThat(early).hasValue(new Recent(1, 0, Duration.ofSeconds(2)));
        assertThat(late).hasValue(new Recent(2, 1, Duration.ofSeconds(2)));
    }

    /** Then the call waits for Postgres, and a larger pool would not help. */
    @Test
    void aPoolWithRoomIsNotToBlame() throws SQLException {
        ConnectionWaits unpooled = new ConnectionWaits(new PGSimpleDataSource(), nanos::get);
        AtomicReference<Object> meanwhile = new AtomicReference<>();
        unpooled.connect(source(() -> {
            nanos.addAndGet(ConnectionWaits.LONG.toNanos());
            meanwhile.set(unpooled.recent());
        }));
        assertThat(meanwhile.get()).hasToString("Optional.empty");
        assertThat(unpooled.recent()).isEmpty();
    }

    @Test
    void aPoolHasRoomUntilAllItsConnectionsAreOpen() throws Exception {
        assertThat(PoolInfo.hasRoom(new PGSimpleDataSource())).isTrue();
        try (HikariDataSource pool = TestDb.createEmpty(2)) {
            pool.setMinimumIdle(0);
            try (Connection _ = pool.getConnection()) {
                assertThat(PoolInfo.hasRoom(pool)).isTrue();
                try (Connection _ = pool.getConnection()) {
                    assertThat(PoolInfo.hasRoom(pool)).isFalse();
                }
            }
        }
    }

    @Test
    void tracksShortWindowWaitSpikesAndSnapshotsHikariPool() throws Exception {
        Duration window = Duration.ofSeconds(5);
        waitFor(waits, ConnectionWaits.SPIKE.minusNanos(1));
        assertThat(waits.longestWaitWithin(window)).isEqualTo(Duration.ZERO);

        waitFor(waits, Duration.ofMillis(120));
        assertThat(waits.longestWaitWithin(window)).isEqualTo(Duration.ofMillis(120));
        assertThat(waits.recent()).as("below 1s diagnostic threshold").isEmpty();

        nanos.addAndGet(window.toNanos() + 1L);
        assertThat(waits.longestWaitWithin(window)).isEqualTo(Duration.ZERO);

        assertThat(PoolInfo.snapshot(new PGSimpleDataSource(), waits)).isEmpty();
        try (HikariDataSource pool = TestDb.createEmpty(4)) {
            ConnectionWaits poolWaits = new ConnectionWaits(pool, nanos::get);
            try (Connection _ = pool.getConnection(); Connection _ = pool.getConnection()) {
                var snapshot = PoolInfo.snapshot(pool, poolWaits).orElseThrow();
                assertThat(snapshot.maximumSize()).isEqualTo(4);
                assertThat(snapshot.activeConnections()).isEqualTo(2);
                assertThat(snapshot.utilization()).isEqualTo(0.5);
                assertThat(snapshot.headroom()).isEqualTo(2);
                assertThat(snapshot.threadsAwaitingConnection()).isZero();
                assertThat(snapshot.longestWait()).isEqualTo(Duration.ZERO);
            }
        }
    }

    @Test
    void aSpikeCountsFromItsLimitUntilTheWindowEnds() throws SQLException {
        Duration window = Duration.ofSeconds(5);
        waitFor(waits, ConnectionWaits.SPIKE);
        assertThat(waits.longestWaitWithin(window)).isEqualTo(ConnectionWaits.SPIKE);
        nanos.addAndGet(window.toNanos());
        assertThat(waits.longestWaitWithin(window)).isEqualTo(ConnectionWaits.SPIKE);
        nanos.addAndGet(1);
        assertThat(waits.longestWaitWithin(window)).isEqualTo(Duration.ZERO);
    }

    @Test
    void aCallThatStillWaitsIsASpikeUnlessThePoolHasRoom() throws SQLException {
        Duration window = Duration.ofSeconds(5);
        ConnectionWaits unpooled = new ConnectionWaits(new PGSimpleDataSource(), nanos::get);
        List<Duration> seen = new ArrayList<>();
        waits.connect(source(() -> {
            nanos.addAndGet(ConnectionWaits.SPIKE.toNanos() - 1);
            seen.add(waits.longestWaitWithin(window));
            nanos.addAndGet(1);
            seen.add(waits.longestWaitWithin(window));
        }));
        unpooled.connect(source(() -> {
            nanos.addAndGet(ConnectionWaits.SPIKE.toNanos());
            seen.add(unpooled.longestWaitWithin(window));
        }));
        assertThat(seen).containsExactly(Duration.ZERO, ConnectionWaits.SPIKE, Duration.ZERO);
    }
}
