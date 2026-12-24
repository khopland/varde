package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.extension.InternalTopic;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

/** What the log says about failed tasks when the application does nothing for it. */
class FailureLogTest {

    private static HikariDataSource ds;

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(8);
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    private static VardeEngine engine(String topic, int attempts, TaskHandler<String> handler) {
        TopicOptions options = TopicOptions.builder().concurrency(1).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.standard().attempts(attempts).withBackoff(Duration.ofMillis(30), Duration.ofMillis(30))).build();
        return (VardeEngine) Varde.builder(ds).nodeName("n").migrateSchema(false).listenNotifications(false)
            .internalTopic(InternalTopic.of(topic, TestDb.STRING, options, handler)).build();
    }

    /** The node may not have logged the last task yet. It has when it is closed, or has logged a later task of the topic. */
    private static void awaitDone(Varde varde, String topic) throws InterruptedException {
        TestDb.await(() -> {
            VardeAdmin.TopicStats stats = varde.admin().topic(topic).stats();
            return stats.ready() + stats.active() + stats.scheduled() == 0;
        });
    }

    @Test
    void aWarningForEachAttemptAndAnErrorWithTheStackTraceAtTheEnd() throws Exception {
        try (CapturedLog log = new CapturedLog()) {
            long id;
            try (Varde varde = engine("mail", 3, _ -> {
                throw new IllegalStateException("no connection", new IOException("mail server\n  said no"));
            })) {
                varde.start();
                id = varde.push(TaskDraft.ofInternal("mail", TestDb.STRING, "order-7", "v")).taskId();
                awaitDone(varde, "mail");
            }

            assertThat(log.lines("WARN " + FailureLog.NAME)).hasSize(2);
            assertThat(log.lines("WARN " + FailureLog.NAME).getFirst()).matches(
                "WARN \\S+ - mail \"order-7\" failed, attempt 1 of 3, again (now|in \\d+ ms): java.lang.IllegalStateException: "
                + "no connection, caused by java.io.IOException: mail server said no, at "
                + FailureLogTest.class.getName().replace(".", "\\.") + "\\..*\\(FailureLogTest.java:\\d+\\)");
            assertThat(log.lines("ERROR " + FailureLog.NAME)).containsExactly("ERROR " + FailureLog.NAME
                + " - mail \"order-7\" gave up after attempt 3 of 3. It is now a dead letter, task " + id);
            assertThat(log.text()).contains("\tat " + FailureLogTest.class.getName(), "Caused by: java.io.IOException: mail server\n  said no");
        }
    }

    @Test
    void saysWhenItIsTriedAgain() throws Exception {
        AtomicBoolean failed = new AtomicBoolean();
        IllegalStateException cause = new IllegalStateException("no");
        try (CapturedLog log = new CapturedLog(); Varde varde = engine("retries", 3, task -> task.identifier().equals("later")
                ? Decision.retryAfter(Duration.ofHours(3), cause) : failed.getAndSet(true) ? Decision.success() : Decision.retryAfter(Duration.ZERO, cause))) {
            varde.start();
            varde.push(TaskDraft.ofInternal("retries", TestDb.STRING, "later", "v"));
            varde.push(TaskDraft.ofInternal("retries", TestDb.STRING, "at-once", "v"));
            TestDb.await(() -> log.lines("WARN " + FailureLog.NAME).size() == 2);
            assertThat(log.lines("retries \"later\" failed, attempt 1 of 3, again in 3 h: ")).hasSize(1);
            assertThat(log.lines("retries \"at-once\" failed, attempt 1 of 3, again now: ")).hasSize(1);
        }
    }

    /** This node may not know the topic of a task that it takes over from another. */
    @Test
    void saysWhichTopicATaskCrashedOn() {
        try (CapturedLog log = new CapturedLog(); VardeEngine varde = engine("mail", 3, _ -> Decision.success())) {
            varde.topicIds.putAll(Map.of("mail", 3, "sms", 4));
            for (int topic = 3; topic <= 5; topic++) {
                varde.failures.crashed(new TaskStore.Settled(7, topic, TaskStore.DEAD, null, List.of()));
            }
            assertThat(log.lines("ERROR " + FailureLog.NAME)).hasSize(3);
            for (String topic : List.of("mail", "sms", "Topic 5")) {
                assertThat(log.lines(" - " + topic + ": task 7 is now a dead letter, because every node that ran it died")).hasSize(1);
            }
        }
    }

    @Test
    void saysNothingOfWhatIsNotAFailure() throws Exception {
        AtomicBoolean postponed = new AtomicBoolean();
        try (CapturedLog log = new CapturedLog()) {
            try (Varde varde = engine("fine", 3, task -> switch (task.identifier()) {
                case "filtered" -> Decision.filtered("not ours");
                case "cancelled" -> Decision.cancelled();
                case "later" -> postponed.getAndSet(true) ? Decision.success() : Decision.later(Duration.ofMillis(1));
                default -> Decision.success();
            })) {
                varde.start();
                varde.pushAll(List.of("filtered", "cancelled", "later", "ok").stream()
                    .map(key -> TaskDraft.ofInternal("fine", TestDb.STRING, key, "v")).toList());
                awaitDone(varde, "fine");
            }
            assertThat(log.lines(FailureLog.NAME)).isEmpty();
        }
    }

    @Test
    void onlyCountsTheRestWhenManyFailTheSameWay() throws Exception {
        VardeEngine varde = engine("outage", 1, task -> {
            if (task.identifier().equals("other")) {
                throw new UnsupportedOperationException("another failure");
            }
            throw new IllegalStateException("down, says " + task.identifier());
        });
        try (CapturedLog log = new CapturedLog(); varde) {
            varde.start();
            varde.pushAll(IntStream.range(0, FailureLog.IN_FULL + 5)
                .mapToObj(i -> TaskDraft.ofInternal("outage", TestDb.STRING, "k" + i, "v")).toList());
            awaitDone(varde, "outage");
            varde.push(TaskDraft.ofInternal("outage", TestDb.STRING, "other", "v"));
            TestDb.await(() -> !log.lines("gave up after", "\"other\"").isEmpty()); // another failure is still news
            assertThat(log.lines("gave up after", "\"k")).hasSize(FailureLog.IN_FULL);

            varde.failures.flush();
            assertThat(log.lines("in the last minute")).singleElement().asString().startsWith("ERROR " + FailureLog.NAME
                + " - outage: 5 more tasks gave up in the last minute because of java.lang.IllegalStateException at " + getClass().getName());

            varde.pushAll(IntStream.range(0, FailureLog.IN_FULL)
                .mapToObj(i -> TaskDraft.ofInternal("outage", TestDb.STRING, "again" + i, "v")).toList());
            TestDb.await(() -> log.lines("gave up after", "\"again").size() == FailureLog.IN_FULL); // the next minute starts over
            varde.failures.flush();
            assertThat(log.lines("in the last minute")).as("there is nothing more to say").hasSize(1);
        }
    }

    @Test
    void whatWasOnlyCountedIsLoggedWhenTheNodeStops() throws Exception {
        try (CapturedLog log = new CapturedLog()) {
            try (Varde varde = engine("stopped", 1, _ -> {
                throw new IllegalStateException("down");
            })) {
                varde.start();
                varde.pushAll(IntStream.range(0, FailureLog.IN_FULL + 1)
                    .mapToObj(i -> TaskDraft.ofInternal("stopped", TestDb.STRING, "k" + i, "v")).toList());
                awaitDone(varde, "stopped");
            }
            assertThat(log.lines("stopped: 1 more task gave up")).hasSize(1);
        }
    }

    @ParameterizedTest
    @CsvSource({"0, 0 ms", "250, 250 ms", "949, 949 ms", "950, 1 s", "1240, 1.2 s", "9949, 9.9 s", "9950, 10 s", "45000, 45 s",
        "119000, 119 s", "120000, 2 min", "300000, 5 min", "7199000, 120 min", "7200000, 2 h", "10800000, 3 h"})
    void durationsAreShort(long millis, String text) {
        assertThat(FailureLog.format(Duration.ofMillis(millis))).isEqualTo(text);
    }
}
