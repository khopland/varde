package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.TopicExtension;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/** The application's callbacks may throw an {@link Error}, such as for a class that is missing. The node goes on working. */
@Timeout(120)
class ErrorsInCallbacksTest {

    private static final TopicRef<String> ERRORS = TopicRef.of("errors", String.class);

    private static final class Handler implements TopicHandler<String> {
        private final int batchSize;

        @Override
        public TopicRef<String> topic() {
            return ERRORS;
        }
        /** Fails the commit of the task "bad" once. */
        private final AtomicBoolean fails = new AtomicBoolean(true);
        private final Map<String, CountDownLatch> committed =
            Map.of("bad", new CountDownLatch(1), "good", new CountDownLatch(1), "later", new CountDownLatch(1));

        Handler(int batchSize) {
            this.batchSize = batchSize;
        }

        @Override
        public void configure(TopicOptions.Builder options) {
            options.concurrency(1).batchSize(batchSize).pollInterval(Duration.ofMillis(50)).succeededRetentionDays(1);
        }

        @Override
        public Decision handle(Task<String> task) {
            task.onCommit(_ -> {
                if (task.identifier().equals("bad") && fails.getAndSet(false)) {
                    throw new NoClassDefFoundError("com/example/Missing");
                }
                committed.get(task.identifier()).countDown();
            });
            return Decision.success();
        }

        boolean commits(String identifier) throws InterruptedException {
            return committed.get(identifier).await(30, TimeUnit.SECONDS);
        }
    }

    private EmbeddedVardePostgres.TestDatabase db;

    @BeforeEach
    void createDatabase() {
        db = EmbeddedVardePostgres.createDatabase();
    }

    @AfterEach
    void dropDatabase() {
        db.close();
    }

    private Varde.Builder node(Handler handler) {
        return Varde.builder(db.dataSource()).migrateSchema(false).handler(handler)
            .heartbeatInterval(Duration.ofMillis(200)).nodeLease(Duration.ofSeconds(5));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void anErrorInACommitHookFailsThatTaskOnly(int batchSize) throws Exception {
        Handler handler = new Handler(batchSize);
        try (Varde varde = node(handler).build()) {
            varde.start();
            varde.pushAll(List.of(TaskDraft.of(ERRORS, "bad", "v"), TaskDraft.of(ERRORS, "good", "v")));
            assertThat(handler.commits("good")).as("the worker goes on").isTrue();
            assertThat(handler.commits("bad")).as("the task is tried again").isTrue();
        }
    }

    @Test
    void anErrorInAClaimGateIsNotTheEndOfTheTopic() throws Exception {
        AtomicBoolean fails = new AtomicBoolean(true);
        TopicExtension gate = new TopicExtension() {
            @Override
            public String name() {
                return "failing-gate";
            }

            @Override
            public ClaimGate claimGate(String topic, TopicOptions options) {
                return max -> {
                    if (fails.getAndSet(false)) {
                        throw new NoClassDefFoundError("com/example/Missing");
                    }
                    return ClaimGate.ClaimPermit.allow(max);
                };
            }
        };
        Handler handler = new Handler(1);
        try (Varde varde = node(handler).extension(gate).build()) {
            varde.start();
            varde.push(TaskDraft.of(ERRORS, "good", "v"));
            assertThat(handler.commits("good")).isTrue();
            assertThat(fails).isFalse();
        }
    }

    @Test
    void anErrorInAPurgeCallbackDoesNotStopHousekeeping() throws Exception {
        Handler first = new Handler(1);
        try (Varde varde = node(first).build()) {
            varde.start();
            varde.push(TaskDraft.of(ERRORS, "good", "v"));
            assertThat(first.commits("good")).isTrue();
        }
        try (Connection conn = db.dataSource().getConnection(); Statement st = conn.createStatement()) {
            assertThat(st.executeUpdate("UPDATE varde.task_outcome SET completed_at = completed_at - interval '3 days'")).isOne();
        }
        CountDownLatch called = new CountDownLatch(1);
        Handler handler = new Handler(1);
        try (Varde varde = node(handler).retentionPurgeCallback((_, _) -> {
            called.countDown();
            throw new NoClassDefFoundError("com/example/Missing");
        }).build()) {
            varde.start();
            assertThat(called.await(30, TimeUnit.SECONDS)).isTrue();
            varde.push(TaskDraft.builder(ERRORS, "later").payload("v").delay(Duration.ofMillis(500)).build());
            assertThat(handler.commits("later")).as("the housekeeper makes the task ready when it is due").isTrue();
        }
    }
}
