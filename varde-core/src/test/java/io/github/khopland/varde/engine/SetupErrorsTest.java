package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeSetupException;
import io.github.khopland.varde.Task;
import java.util.List;
import java.util.function.UnaryOperator;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/** Each mistake in the set-up says what is wrong, with the names involved, and what to do. */
class SetupErrorsTest {

    private static HikariDataSource ds;

    static final TopicRef<String> MAIL = TopicRef.of("mail", String.class);

    static class MailHandler implements TopicHandler<String> {
        @Override
        public TopicRef<String> topic() {
            return MAIL;
        }

        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    static final class OtherMailHandler extends MailHandler {}

    static final class ChangedMailHandler extends MailHandler {
        @Override
        public void configure(TopicOptions.Builder options) {
            options.succeededRetentionDays(3);
        }
    }

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(4);
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    private static Varde.Builder node() {
        return Varde.builder(ds).nodeName("n").migrateSchema(false).listenNotifications(false);
    }

    private static VardeSetupException failure(ThrowingCallable setup) {
        VardeSetupException e = catchThrowableOfType(VardeSetupException.class, setup);
        assertThat(e).isNotNull();
        assertThat(e.diagnostic()).isNotNull();
        assertThat(e).hasMessage(e.diagnostic().renderPlain());
        return e;
    }

    private static void start(Varde.Builder builder) {
        try (Varde varde = builder.build()) {
            varde.start();
        }
    }

    @Test
    void twoHandlersForOneTopic() {
        VardeSetupException e = failure(() -> node().handler(new MailHandler()).handler(new OtherMailHandler()).build());
        assertThat(e.diagnostic().code()).isEqualTo("VRD-E301");
        assertThat(e.problem()).contains("mail", MailHandler.class.getName(), OtherMailHandler.class.getName());
        assertThat(e.action()).contains("TopicRef");
    }

    @Test
    void twoProducersForOneTopic() {
        VardeSetupException e = failure(() -> {
            Varde varde = node().build();
            varde.registerProducer(MAIL);
            varde.registerProducer(MAIL, _ -> { });
        });
        assertThat(e.diagnostic().code()).isEqualTo("VRD-E301");
        assertThat(e.problem()).contains("mail", "registerProducer(mail)");
    }

    @Test
    void optionsForATopicThatIsNotThere() {
        VardeSetupException e = failure(() -> start(node().handler(new MailHandler()).overrideTopicOptions("mial", o -> o)));
        assertThat(e.diagnostic().code()).isEqualTo("VRD-E202");
        assertThat(e.problem()).contains("mial", "mail", "Did you mean \"mail\"?");
        assertThat(e.action()).contains("varde.topics.mail.*");
    }

    @Test
    void optionsForATopicThatIsOnlyPushedTo() {
        VardeSetupException e = failure(() -> start(node().producerTopic(MAIL).overrideTopicOptions("mail", o -> o)));
        assertThat(e.diagnostic().code()).isEqualTo("VRD-E203");
        assertThat(e.problem()).contains("\"mail\"", "only pushes");
        assertThat(e.action()).contains("Remove the override", "same options and settingsVersion as its handler")
            .as("a higher version would replace the handler's options").doesNotContain("settingsVersion(");
    }

    @Test
    void aProducerWithOtherOptionsThanTheHandler() {
        start(node().handler(new MailHandler()));
        VardeSetupException e = failure(() -> start(node().producerTopic(MAIL, options -> options.ordering(Ordering.SINGULAR))));
        assertThat(e.diagnostic().code()).isEqualTo("VRD-E201");
        assertThat(e.problem()).contains("\"mail\"", "ordering");
    }

    @Test
    void aPatternThatMatchesNoTopic() {
        VardeSetupException e = failure(() -> start(node().handler(new MailHandler()).excludeTopics(List.of("sms.*"))));
        assertThat(e.diagnostic().code()).isEqualTo("VRD-E205");
        assertThat(e.problem()).contains("sms.*", "mail");
        assertThat(e.action()).contains("excludeTopics(...)", "varde.worker.exclude-topics");
    }

    @Test
    void otherOptionsUnderTheSameVersion() {
        start(node().handler(new MailHandler()));
        VardeSetupException e = failure(() -> start(node().handler(new ChangedMailHandler())));
        assertThat(e.diagnostic().code()).isEqualTo("VRD-E201");
        assertThat(e.problem()).contains("\"mail\"", "settingsVersion 0", "retention");
        assertThat(e.action()).contains("settingsVersion to 1", "varde.topics.mail.settings-version");
    }

    private static VardeSetupException failureOf(UnaryOperator<Varde.Builder> topics) {
        return failure(() -> start(topics.apply(node())));
    }

    @Test
    void aFollowUpForDeadLettersWithAnotherPayload() {
        VardeSetupException e = failureOf(node -> node.topic(MAIL, o -> o.onDeadLetter(TopicRef.of("undo", Integer.class)), _ -> Decision.success()));
        assertThat(e.diagnostic().code()).isEqualTo("VRD-E207");
        assertThat(e.problem()).contains("\"mail\"", "\"undo\"", "java.lang.String", "java.lang.Integer");
        assertThat(e.action()).contains("TopicRef.keyOnly(\"undo\")");
    }

    @Test
    void deadLettersThatGoInACircle() {
        VardeSetupException own = failureOf(node -> node.defaultTopicOptions(o -> o.onDeadLetter(TopicRef.keyOnly("mail")))
            .topic(MAIL, _ -> Decision.success()));
        assertThat(own.diagnostic().code()).isEqualTo("VRD-E208");
        assertThat(own.problem()).contains("mail -> mail");
        assertThat(own.action()).contains("onDeadLetter(null)");

        VardeSetupException longer = failureOf(node -> node.topic(MAIL, o -> o.onDeadLetter(TopicRef.keyOnly("undo")), _ -> Decision.success())
            .topic(TopicRef.keyOnly("undo"), o -> o.onDeadLetter(TopicRef.keyOnly("tell")), _ -> Decision.success())
            .topic(TopicRef.keyOnly("tell"), o -> o.onDeadLetter(TopicRef.keyOnly("undo")), _ -> Decision.success()));
        assertThat(longer.diagnostic().code()).isEqualTo("VRD-E208");
        assertThat(longer.problem()).contains("undo -> tell -> undo");
    }

    /** Port 1 is not one that the system hands out, so the Postgres of another test never takes it. */
    @Test
    void noDatabase() {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:postgresql://localhost:1/shop");
        config.setInitializationFailTimeout(-1);
        config.setConnectionTimeout(1000); // a busy machine takes a while to hear that nobody listens
        try (HikariDataSource nowhere = new HikariDataSource(config)) {
            VardeSetupException e = failure(() -> start(Varde.builder(nowhere).nodeName("n")));
            assertThat(e.diagnostic().code()).isEqualTo("VRD-E101");
            assertThat(e.problem()).contains("cannot connect to Postgres database", "localhost:1 ");
            assertThat(e).hasCauseInstanceOf(Exception.class);
        }
    }

    @Test
    void theWrongDatabase() {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(ds.getJdbcUrl().replaceFirst("/test\\d+$", "/shop"));
        config.setUsername("postgres");
        config.setInitializationFailTimeout(-1);
        config.setConnectionTimeout(250);
        try (HikariDataSource missing = new HikariDataSource(config)) {
            VardeSetupException e = failure(() -> start(Varde.builder(missing).nodeName("n")));
            assertThat(e.diagnostic().code()).isEqualTo("VRD-E101");
            assertThat(e.problem()).contains("database \"shop\" does not exist");
        }
    }
}
