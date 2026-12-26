package io.github.khopland.varde.engine;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.FailureLogs;
import io.github.khopland.varde.ReproBundle;
import io.github.khopland.varde.ReproOptions;
import io.github.khopland.varde.ReproRedactor;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin.AttemptError;
import io.github.khopland.varde.VardeAdmin.LogLine;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.TaskLog;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** The log lines that are kept with a failed attempt. */
class AttemptLogTest {

    private static HikariDataSource ds;

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(8);
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    private static final TopicOptions FAST = TopicOptions.builder().pollInterval(Duration.ofMillis(20)).build();

    private static Varde started(FailureLogs logs, InternalTopic<String> topic) {
        Varde.Builder builder = Varde.builder(ds).nodeName("logs").migrateSchema(false).listenNotifications(false).internalTopic(topic);
        Varde varde = (logs == null ? builder : builder.failureLogs(logs)).build();
        varde.start();
        return varde;
    }

    private static Varde started(FailureLogs logs, String topic, TaskHandler<String> handler) {
        return started(logs, InternalTopic.of(topic, TestDb.STRING, FAST, handler));
    }

    /** As the appender of a logging framework does. */
    private static void log(String message) {
        requireNonNull(TopicScope.log()).add(Instant.now(), "INFO", "com.shop.Mail", message);
    }

    private static List<AttemptError> run(Varde varde, String topic, int failures) throws Exception {
        long id = TestDb.seed(ds, topic, FAST, "k").getFirst();
        for (int i = 1; i <= failures; i++) {
            int attempt = i;
            TestDb.await(() -> varde.admin().attemptErrors(id).size() == attempt);
            if (i < failures) {
                varde.admin().topic(topic).tasks(id).runNow();
            }
        }
        return varde.admin().attemptErrors(id);
    }

    private static List<String> messages(AttemptError attempt) {
        return attempt.logs().stream().map(LogLine::message).toList();
    }

    @Test
    void onlyTheLatestAttemptKeepsItsLinesAndOnlyIfTheTaskHadFailedBefore() throws Exception {
        TaskHandler<String> handler = task -> {
            log("attempt " + task.claimToken() + " says \"hei\" \\ \n æøå 🎉 \0");
            return Decision.retryAfter(Duration.ofHours(1), new IllegalStateException("no"));
        };
        try (Varde varde = started(FailureLogs.defaults(), "kept", handler)) {
            List<AttemptError> once = run(varde, "kept", 1);
            assertThat(once.getFirst().logs()).as("a task that fails once costs no more than before").isEmpty();
        }
        try (Varde varde = started(FailureLogs.defaults(), "kept-again", handler)) {
            List<AttemptError> attempts = run(varde, "kept-again", 3);
            assertThat(messages(attempts.getFirst())).containsExactly("attempt 3 says \"hei\" \\ \n æøå 🎉 ");
            assertThat(attempts.getFirst().logs().getFirst()).satisfies(line -> {
                assertThat(line.level()).isEqualTo("INFO");
                assertThat(line.logger()).isEqualTo("com.shop.Mail");
                assertThat(line.at()).isBetween(Instant.now().minusSeconds(60), Instant.now());
            });
            assertThat(attempts.getFirst().trace()).contains("IllegalStateException: no");
            assertThat(attempts.subList(1, 3)).allSatisfy(attempt -> assertThat(attempt.logs()).isEmpty());
        }
    }

    @Test
    void aDeadLetterKeepsTheLinesOfItsOnlyAttemptAndThoseOfTheThreadsItStarted() throws Exception {
        TaskHandler<String> handler = _ -> {
            log("before");
            TopicScope.Context context = TopicScope.capture();
            Thread helper = Thread.ofVirtual().start(context.wrap(() -> log("on another thread")));
            helper.join();
            return Decision.deadLetter(new IllegalStateException("no"));
        };
        try (Varde varde = started(FailureLogs.defaults(), "dead", handler)) {
            assertThat(messages(run(varde, "dead", 1).getFirst())).containsExactly("before", "on another thread");
        }
    }

    @Test
    void nothingIsKeptUnlessItIsTurnedOnNorOutsideOfATask() throws Exception {
        assertThat(TopicScope.log()).isNull();
        TaskHandler<String> handler = _ -> Decision.deadLetter(new IllegalStateException(TopicScope.log() == null ? "off" : "on"));
        try (Varde varde = started(null, "off", handler)) {
            AttemptError attempt = run(varde, "off", 1).getFirst();
            assertThat(attempt.error()).endsWith("off");
            assertThat(attempt.logs()).isEmpty();
            assertThat(attempt.trace()).isNotNull();
        }
    }

    @Test
    void aBatchHandlerGivesEachFailedTaskTheLinesOfTheBatchAndItsOwn() throws Exception {
        BatchHandler<String> handler = tasks -> {
            log("all");
            Map<Long, Decision> decisions = new HashMap<>();
            for (Task<String> task : tasks) {
                TopicScope.run(task, () -> log("only " + task.identifier()));
                decisions.put(task.id(), Decision.deadLetter(new IllegalStateException("no")));
            }
            return decisions;
        };
        List<Long> ids = TestDb.seed(ds, "batch", FAST.toBuilder().batchSize(2).build(), "a", "b");
        try (Varde varde = started(FailureLogs.defaults(),
                InternalTopic.batch("batch", TestDb.STRING, FAST.toBuilder().batchSize(2).build(), handler))) {
            for (int i = 0; i < 2; i++) {
                long id = ids.get(i);
                TestDb.await(() -> !varde.admin().attemptErrors(id).isEmpty());
                assertThat(messages(varde.admin().attemptErrors(id).getFirst())).containsExactly("all", "only " + "ab".charAt(i));
            }
        }
    }

    @Test
    void aFailingRedactorNeitherLetsTheMessageThroughNorStopsTheTask() throws Exception {
        FailureLogs logs = FailureLogs.defaults().withRedactor(_ -> {
            throw new IllegalStateException("broken");
        });
        try (Varde varde = started(logs, "redactor", _ -> {
            log("Ola Nordmann");
            return Decision.deadLetter(new IllegalStateException("no"));
        })) {
            assertThat(messages(run(varde, "redactor", 1).getFirst()))
                .containsExactly("[REDACTED: the redactor failed with java.lang.IllegalStateException]");
        }
    }

    @Test
    void aRedactedExportMasksTheMessagesUnlessTheRedactorKeepsThem() throws Exception {
        try (Varde varde = started(FailureLogs.defaults(), "repro", _ -> {
            log("mail to ola@example.com");
            return Decision.deadLetter(new IllegalStateException("no"));
        })) {
            run(varde, "repro", 1);
            long id = varde.admin().searchByIdentifier("k", 100).stream().filter(t -> t.topic().equals("repro")).findFirst().orElseThrow().taskId();

            ReproBundle masked = varde.admin().exportRepro(id).orElseThrow();
            assertThat(masked.toJson()).doesNotContain("ola@example.com").contains("com.shop.Mail");
            assertThat(masked.redaction().redactedPaths()).contains("$.task.attemptErrors[0].logs[0].message");

            ReproRedactor keeps = ReproRedactor.builder().logMessages(message -> message.replaceAll("\\S+@\\S+", "<mail>")).build();
            ReproBundle kept = varde.admin().exportRepro(id, ReproOptions.defaults().withRedactor(keeps)).orElseThrow();
            assertThat(messages(requireNonNull(ReproBundle.fromJson(kept.toJson()).task()).attemptErrors().getFirst()))
                .containsExactly("mail to <mail>");

            ReproBundle all = varde.admin().exportRepro(id, ReproOptions.unredacted()).orElseThrow();
            assertThat(requireNonNull(ReproBundle.fromJson(all.toJson()).task()).attemptErrors().getFirst().logs())
                .isEqualTo(varde.admin().attemptErrors(id).getFirst().logs());
        }
    }

    @Test
    void keepsTheLastLinesWithinBothLimits() {
        FailureLogs few = FailureLogs.defaults().withMaxLines(3);
        AttemptLog log = new AttemptLog(few);
        IntStream.range(0, 10).forEach(i -> log.add(Instant.EPOCH.plusMillis(i), "INFO", "l", "m" + i));
        assertThat(AttemptLog.last(few, log, null)).extracting(LogLine::message).containsExactly("m7", "m8", "m9");

        AttemptLog shared = new AttemptLog(few);
        shared.add(Instant.EPOCH.plusMillis(8), "INFO", "l", "shared");
        assertThat(AttemptLog.last(few, log, shared)).extracting(LogLine::message).containsExactly("m8", "shared", "m9");

        FailureLogs small = FailureLogs.defaults().withMaxBytes(1_000);
        AttemptLog wide = new AttemptLog(small);
        IntStream.range(0, 100).forEach(i -> wide.add(Instant.EPOCH, "INFO", "l", i + "🎉".repeat(5_000)));
        List<LogLine> kept = AttemptLog.last(small, wide, null);
        assertThat(kept).hasSize(1);
        assertThat(kept.getFirst().message()).startsWith("99🎉").endsWith("🎉...").hasSizeLessThan(260);
        assertThat(AttemptLog.last(small, null, null)).isEmpty();
    }

    @Test
    void refusesLimitsThatWouldFillTheDatabase() {
        assertThatThrownBy(() -> FailureLogs.defaults().withMaxLines(501)).hasMessage("maxLines must be from 1 to 500, got 501");
        assertThatThrownBy(() -> FailureLogs.defaults().withMaxBytes(999)).hasMessage("maxBytes must be from 1000 to 65536, got 999");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
        login with password=hunter2, user=ola        | login with password=[REDACTED], user=ola
        {"clientSecret":"s3cr3t","id":7}             | {"clientSecret":"[REDACTED]","id":7}
        Authorization: Basic b2xhOnBhc3M=            | Authorization: [REDACTED]
        sent Bearer abcdefgh.123 to it               | sent Bearer [REDACTED] to it
        jwt eyJhbGciOiJI.eyJzdWIiOiIx.c2lnbmF0dXJl x | jwt [REDACTED] x
        api-key: abc&x=1                             | api-key: [REDACTED]&x=1
        the token was refused                        | the token was refused
        order 7 for ola@example.com                  | order 7 for ola@example.com
        """)
    void masksWhatLooksLikeACredential(String message, String masked) {
        assertThat(FailureLogs.maskSecrets(message)).isEqualTo(masked);
    }

    @Test
    void masksWhatTheApplicationSays() {
        FailureLogs logs = FailureLogs.defaults().withMask(Pattern.compile("\\b\\d{11}\\b")).withRedactor(m -> m.replace("Ola", "O."));
        assertThat(logs.redactor().apply("Ola, 01010112345, token=abc")).isEqualTo("O., [REDACTED], token=[REDACTED]");
    }

    @Test
    void theInterfaceIsWhatAnAppenderNeeds() {
        TaskLog log = new AttemptLog(FailureLogs.defaults());
        String outcome = TopicScope.callWithLog(log, () -> {
            log("inside");
            return "done";
        });
        assertThat(outcome).isEqualTo("done");
        assertThat(AttemptLog.last(FailureLogs.defaults(), (AttemptLog) log, null)).hasSize(1);
    }
}
