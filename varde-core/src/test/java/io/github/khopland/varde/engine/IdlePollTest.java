package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.InternalTopic;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** An idle node looks for tasks that nothing told it of, once for all of its topics. */
class IdlePollTest {

    private HikariDataSource ds;

    @BeforeEach
    void setUp() throws Exception {
        ds = TestDb.create(8);
    }

    @AfterEach
    void tearDown() {
        ds.close();
    }

    @Test
    void manyIdleTopicsShareOnePoll() throws Exception {
        int polls = 20;
        Duration interval = Duration.ofMillis(100);
        Semaphore statements = new Semaphore(0);
        Varde.Builder builder = Varde.builder(counting(ds, statements)).nodeName("n").migrateSchema(false).listenNotifications(false)
            .heartbeatInterval(Duration.ofMinutes(1)).nodeLease(Duration.ofMinutes(5));
        for (int i = 0; i < 40; i++) {
            builder.internalTopic(topic("idle-" + i, TopicOptions.builder().concurrency(2).pollInterval(interval), ConcurrentHashMap.newKeySet()));
        }
        try (Varde varde = builder.build()) {
            varde.start();
            VardeEngine engine = (VardeEngine) varde;
            TestDb.await(() -> engine.workers.values().stream().noneMatch(TopicWorker::isBusy)); // each slot claims once
            statements.drainPermits();
            long start = System.nanoTime();
            assertThat(statements.tryAcquire(polls, 60, TimeUnit.SECONDS)).isTrue();
            // 40 topics that poll by themselves take a twentieth of a second for this; a slow machine only takes longer
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThan(interval.multipliedBy(polls / 4));
        }
    }

    @Test
    void findsTasksThatWerePushedWithPlainSql() throws Exception {
        Set<String> ran = ConcurrentHashMap.newKeySet();
        try (Varde varde = Varde.builder(ds).nodeName("n").migrateSchema(false).listenNotifications(false)
                .internalTopic(topic("fifo", TopicOptions.builder(), ran))
                .internalTopic(topic("singular", TopicOptions.builder().ordering(Ordering.SINGULAR), ran))
                .internalTopic(topic("fair", TopicOptions.builder().ordering(Ordering.FAIR), ran)).build()) {
            varde.start();
            for (int round = 0; round < 3; round++) {
                ran.clear();
                TestDb.update(ds, """
                    INSERT INTO varde.run_queue (task_id, topic_id, created_at, run_at, identifier, lane_key)
                    SELECT nextval('varde.task_id_seq'), id, now(), now(), 'k', CASE WHEN ordering > 0 THEN 'k' END FROM varde.topic""");
                TestDb.await(() -> ran.equals(Set.of("fifo", "singular", "fair")));
            }
        }
    }

    @Test
    void onlyATopicWithATaskToClaimGetsWoken() throws SQLException {
        VardeEngine engine = (VardeEngine) Varde.builder(ds).nodeName("n").migrateSchema(false).build();
        try (Connection conn = ds.getConnection()) {
            for (String name : List.of("empty", "waiting", "running", "paused", "delayed", "suspended", "keyed")) {
                engine.topicStore.ensure(conn, name,
                    TopicOptions.builder().ordering(name.equals("keyed") ? Ordering.SINGULAR : Ordering.FIFO).build());
            }
        }
        TestDb.update(ds, """
            INSERT INTO varde.run_queue (task_id, topic_id, created_at, run_at, identifier, lane_key, stage, node_id)
            SELECT nextval('varde.task_id_seq'), id, now(), now(), 'k', CASE WHEN name = 'keyed' THEN 'k' END,
                   CASE name WHEN 'delayed' THEN 2 WHEN 'suspended' THEN 3 ELSE 0 END, CASE WHEN name = 'running' THEN 1 END
              FROM varde.topic WHERE name <> 'empty'""");
        assertThat(engine.admin().topic("paused").pause()).isTrue();

        try (Connection conn = ds.getConnection()) {
            List<Integer> all = engine.db.sql(Sql.load("admin/topics")).list(conn, rs -> rs.getString("name")).stream()
                .map(name -> {
                    try {
                        return engine.topicStore.idOf(conn, name, null);
                    } catch (SQLException e) {
                        throw new IllegalStateException(e);
                    }
                }).toList();
            List<Integer> ready = engine.db.sql(Sql.load("claim/ready_topics")).set("topics", all)
                .set("cursors", Collections.nCopies(all.size(), Long.MIN_VALUE)).list(conn, rs -> rs.getInt(1));
            assertThat(ready).containsExactlyInAnyOrder(engine.topicStore.idOf(conn, "waiting", null), engine.topicStore.idOf(conn, "keyed", null));
        }
    }

    private static InternalTopic<String> topic(String name, TopicOptions.Builder options, Set<String> ran) {
        return InternalTopic.of(name, TestDb.STRING, options.build(), _ -> {
            ran.add(name);
            return Decision.success();
        });
    }

    /** Adds a permit for every connection that is taken. */
    private static DataSource counting(DataSource target, Semaphore taken) {
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(), new Class<?>[] {DataSource.class}, (_, method, args) -> {
            if (method.getName().equals("getConnection")) {
                taken.release();
            }
            try {
                return method.invoke(target, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        });
    }
}
