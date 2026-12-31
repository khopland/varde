package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Diagnostic;
import io.github.khopland.varde.TopicOptions;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.postgresql.ds.PGSimpleDataSource;

import static org.assertj.core.api.Assertions.assertThat;

/** What the messages say in each case. The tests of what goes wrong check that the right one comes. */
class EngineDiagnosticsTest {

    @Test
    void saysWhatThePoolSaidWhenItCannotConnect() {
        assertThat(EngineDiagnostics.dbUnreachable(new SQLException("Connection refused", "08001")).renderPlain())
            .contains("Connection refused").doesNotContain("SQLException");
        assertThat(EngineDiagnostics.dbUnreachable(new SQLException()).renderPlain()).contains("java.sql.SQLException");
    }

    // ---- names ----

    /** Two letters may differ, or a third of them in a longer name. */
    @ParameterizedTest
    @CsvSource({ "mail, mail, true", "mail, mial, true", "mail, mal, true", "mail, mails, true", "mail, mailer, true",
        "mail, malls, true", "mail, post, false", "mail, mai, true", "mail, mailers, false", "mailers, mail, false", "abcd, axyz, false",
        "orders-eu, orders, true", "orders-eu, order, false", "'', ab, true", "'', abc, false" })
    void findsANameThatIsAlmostTheSame(String wanted, String known, boolean found) {
        assertThat(EngineDiagnostics.closestMatch(wanted, List.of(known))).isEqualTo(found ? known : null);
    }

    @Test
    void takesTheClosestName() {
        assertThat(EngineDiagnostics.closestMatch("mail", List.of("mailer", "mails", "email"))).as("the first of two").isEqualTo("mails");
        assertThat(EngineDiagnostics.closestMatch("mail", List.of())).isNull();
    }

    @Test
    void suggestsATopicForSettingsOfAnUnknownOne() {
        assertThat(EngineDiagnostics.unknownTopicOverride("mial", List.of("stock", "mail")).renderPlain())
            .contains("mail, stock", "Did you mean \"mail\"?", "Rename the override to match \"mail\"");
        assertThat(EngineDiagnostics.unknownTopicOverride("mial", List.of()).renderPlain())
            .contains("(none)", "remove the override").doesNotContain("Did you mean");
    }

    @Test
    void suggestsATopicForAPatternThatMatchesNone() {
        assertThat(EngineDiagnostics.unmatchedTopicGlob("include", "mial*", List.of("stock", "mail")).renderPlain())
            .contains("mail, stock", "Did you mean \"mail\"?");
        assertThat(EngineDiagnostics.unmatchedTopicGlob("include", "mial*", List.of()).renderPlain())
            .contains("(none)").doesNotContain("Did you mean");
    }

    @Test
    void namesTheHandlerThatMayHaveBeenRenamed() {
        assertThat(EngineDiagnostics.noHandler("mial", "2 tasks wait", List.of("stock", "mail"), null).renderPlain())
            .contains("mail, stock", "This node handles \"mail\"");
        assertThat(EngineDiagnostics.noHandler("mial", "2 tasks wait", List.of("stock"), null).renderPlain())
            .contains("topics on this node").doesNotContain("This node handles");
        assertThat(EngineDiagnostics.noHandler("mial", "2 tasks wait", List.of(), null).renderPlain())
            .doesNotContain("topics on this node", "This node handles");
    }

    // ---- numbers to set ----

    @Test
    void suggestsTheNextVersionOfTheSettings() {
        assertThat(EngineDiagnostics.nonReplaceableTopic("mail", "signals", TopicOptions.builder().settingsVersion(4).build()).renderPlain())
            .contains(".settingsVersion(5)", "varde.topics.mail.settings-version=5");
        assertThat(EngineDiagnostics.nonReplaceableTopic("mail", "signals", null).renderPlain()).contains(".settingsVersion(1)");
    }

    @ParameterizedTest
    @CsvSource({ "150, 100, 200", "500, 100, 500" })
    void suggestsALimitThatThePayloadFitsIn(int actual, int limit, int suggested) {
        assertThat(EngineDiagnostics.payloadTooLarge("mail", actual, limit).renderPlain())
            .contains(actual + " bytes", limit + " bytes", "varde.max-payload-bytes=" + suggested);
    }

    @ParameterizedTest
    @CsvSource({ "16, 10, 20, 8", "16, 2, 20, 1" })
    void suggestsAPoolWithRoomForVarde(int slots, int pool, int suggestedPool, int suggestedSlots) {
        assertThat(EngineDiagnostics.poolSmallerThanDbSlots(slots, pool).renderPlain())
            .contains("maximum-pool-size=" + suggestedPool, "max-db-in-flight=" + suggestedSlots);
    }

    @Test
    void suggestsALargerPoolWhenCallsWait() {
        assertThat(EngineDiagnostics.poolWaiting("Calls wait", 3, 10, null).renderPlain())
            .contains("threads waiting", "maximum-pool-size=20");
        assertThat(EngineDiagnostics.poolWaiting("Calls wait", 3, 15, null).renderPlain()).contains("maximum-pool-size=25");
        assertThat(EngineDiagnostics.poolWaiting("Calls wait", 3, 0, null).renderPlain())
            .as("the size of the pool is not known").contains("maximum-pool-size=20").doesNotContain("threads waiting");
    }

    // ---- the rest ----

    @Test
    void saysHowToEndWhatBlocksTheCleanup() {
        assertThat(fixes(EngineDiagnostics.cleanupBlocked("Blocked", "End it.", 4711L, false, null)))
            .contains("pg_terminate_backend(4711)").doesNotContain("GRANT", "End it.");
        assertThat(fixes(EngineDiagnostics.cleanupBlocked("Blocked", "End it.", null, true, null)))
            .contains("GRANT pg_read_all_stats").doesNotContain("End it.");
        assertThat(fixes(EngineDiagnostics.cleanupBlocked("Blocked", "End it.", null, false, null))).contains("End it.").doesNotContain("GRANT");
    }

    @Test
    void namesTheDataSources() {
        HikariConfig config = new HikariConfig();
        config.setPoolName("orders-pool");
        config.setDataSource(new PGSimpleDataSource());
        config.setInitializationFailTimeout(-1);
        config.setMinimumIdle(0);
        try (HikariDataSource named = new HikariDataSource(config); HikariDataSource unnamed = new HikariDataSource()) {
            assertThat(EngineDiagnostics.describeDataSource(named)).isEqualTo("HikariDataSource (orders-pool)");
            assertThat(EngineDiagnostics.describeDataSource(unnamed)).isEqualTo("HikariDataSource");
        }
        PGSimpleDataSource plain = new PGSimpleDataSource();
        assertThat(EngineDiagnostics.wrongTransactionDataSource("ledger", plain).renderPlain())
            .contains("ledger", "PGSimpleDataSource").doesNotContain("(other DataSource)");
        assertThat(EngineDiagnostics.wrongTransactionDataSource(null, plain).renderPlain()).contains("(other DataSource)");
    }

    @ParameterizedTest
    @CsvSource({ "-5, 0s", "0, 0s", "59, 59s", "60, 1m", "3599, 59m", "3600, 1h 0m", "9000, 2h 30m" })
    void saysHowOldAnUnreadableTaskIsAndWhetherItWaits(long seconds, String age) {
        String text = unreadable(Duration.ofSeconds(seconds), new IllegalStateException("no such field"));
        assertThat(text).contains("age: " + age + ")", "no such field");
        if (seconds < TopicWorker.UNREADABLE_WAIT.toSeconds()) {
            assertThat(text).contains("less than 1 hour old");
        } else {
            assertThat(text).contains("older than the 1-hour");
        }
    }

    @Test
    void namesAnErrorWithoutAMessage() {
        assertThat(unreadable(Duration.ZERO, new IllegalStateException())).contains("IllegalStateException");
    }

    private static String unreadable(Duration age, Exception cause) {
        return EngineDiagnostics.unreadablePayload("mail", 7, age, "text", "application/json", "Json", "Mail", cause).renderPlain();
    }

    private static String fixes(Diagnostic diagnostic) {
        return diagnostic.fixes().toString();
    }
}
