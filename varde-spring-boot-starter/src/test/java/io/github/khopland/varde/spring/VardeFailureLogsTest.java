package io.github.khopland.varde.spring;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeAdmin.LogLine;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.spring.test.VardeTest;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;

/** What a handler logs with SLF4J and Logback is kept with the attempt, if it fails. */
@SpringBootTest(classes = VardeFailureLogsTest.App.class, properties = {
    "varde.failure-logs.enabled=true", "varde.failure-logs.max-lines=3", "varde.failure-logs.mask[0]=\\\\b\\\\d{10,11}\\\\b"
})
@VardeTest(processing = VardeTest.Processing.MANUAL)
class VardeFailureLogsTest {

    static final TopicRef<String> MAIL = TopicRef.of("logs-mail", String.class);

    static class MailHandler {
        private static final Logger log = LoggerFactory.getLogger(MailHandler.class);

        @VardeTask(name = "logs-mail", maxAttempts = 1)
        public void send(String payload) throws InterruptedException {
            log.info("too old to be kept");
            log.debug("not logged at this level");
            log.info("sending {} with password=hunter2 to 01010112345", payload);
            Thread.ofVirtual().start(TopicScope.capture().wrap(() -> log.info("connected"))).join();
            log.warn("could not send", new IllegalStateException("no route"));
            throw new IllegalStateException("gave up");
        }
    }

    @Autowired Varde varde;
    @Autowired VardeTester tester;

    @Test
    void theLastLinesAreKeptMasked() {
        LoggerFactory.getLogger(getClass()).info("outside of any task");
        long id = varde.push(MAIL, "k", "a mail").taskId();
        tester.drain(MAIL.name());
        VardeAdmin.AttemptError attempt = varde.admin().attemptErrors(id).getFirst();
        assertThat(attempt.logs()).extracting(LogLine::message).containsExactly(
            "sending a mail with password=[REDACTED] to [REDACTED]", "connected",
            "could not send\njava.lang.IllegalStateException: no route");
        assertThat(attempt.logs()).extracting(LogLine::level).containsExactly("INFO", "INFO", "WARN");
        assertThat(attempt.logs()).extracting(LogLine::logger).containsOnly(MailHandler.class.getName());
    }

    @Test
    void areOffUnlessDevToolsIsThereOrTheApplicationSaysSo() {
        VardeProperties.KeptLogs logs = new VardeProperties().getFailureLogs();
        assertThat(List.of(logs.isWanted(false), logs.isWanted(true))).containsExactly(false, true);
        logs.setEnabled(false);
        assertThat(logs.isWanted(true)).isFalse();
        logs.setEnabled(true);
        assertThat(logs.isWanted(false)).isTrue();
    }

    @Test
    void severalApplicationContextsShareOneAppender() {
        ch.qos.logback.classic.Logger root = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
        assertThat(FailureLogAppender.attach()).isTrue();
        assertThat(root.iteratorForAppenders()).toIterable().filteredOn(FailureLogAppender.class::isInstance).hasSize(1);
        FailureLogAppender.detach();
        assertThat(root.iteratorForAppenders()).toIterable().filteredOn(FailureLogAppender.class::isInstance).hasSize(1);
    }

    @SpringBootApplication
    static class App {
        @Bean
        MailHandler mailHandler() {
            return new MailHandler();
        }
    }
}
