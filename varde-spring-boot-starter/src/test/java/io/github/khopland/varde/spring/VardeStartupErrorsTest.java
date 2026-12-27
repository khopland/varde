package io.github.khopland.varde.spring;


import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** An application that can't start says why in Spring's own way, and not with a stack trace. */
@ExtendWith(OutputCaptureExtension.class)
class VardeStartupErrorsTest {

    static final TopicRef<String> MAIL_HANDLER_TOPIC = TopicRef.of("mail", String.class);
    static class MailHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return MAIL_HANDLER_TOPIC; }
        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class App {
        @Bean
        MailHandler mailHandler() {
            return new MailHandler();
        }
    }

    record Shop(Varde varde) {}

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class NeedsVarde {
        @Bean
        Shop shop(Varde varde) {
            return new Shop(varde);
        }
    }

    private static ConfigurableApplicationContext run(Class<?> app, String... args) {
        SpringApplication application = new SpringApplication(app);
        application.setWebApplicationType(WebApplicationType.NONE);
        return application.run(args);
    }

    private static String url(EmbeddedVardePostgres.TestDatabase db) {
        return "--spring.datasource.url=" + db.dataSource().getJdbcUrl();
    }

    @Test
    void aTopicThatDoesNotExist(CapturedOutput output) {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            assertThatThrownBy(() -> run(App.class, url(db), "--spring.datasource.username=postgres", "--varde.topics.mial.concurrency=2"));
        }
        assertThat(output).contains("APPLICATION FAILED TO START",
            "VRD-E202", "mial", "Did you mean \"mail\"?", "varde.topics.mail.*").doesNotContain("\tat ");
    }

    @Test
    void noDatabase(CapturedOutput output) {
        assertThatThrownBy(() -> run(App.class, "--spring.datasource.url=jdbc:postgresql://localhost:1/shop",
            "--spring.datasource.hikari.initialization-fail-timeout=-1", "--spring.datasource.hikari.connection-timeout=250"));
        assertThat(output).contains("APPLICATION FAILED TO START", "VRD-E101", "Connection to localhost:1 refused",
            "Check that PostgreSQL is running");
    }

    @Test
    void noDataSource(CapturedOutput output) {
        assertThatThrownBy(() -> run(NeedsVarde.class,
            "--spring.autoconfigure.exclude=org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration"));
        assertThat(output).contains("APPLICATION FAILED TO START", "Varde needs a DataSource and there is none", "spring.datasource.url");
    }

    @Test
    void turnedOff(CapturedOutput output) {
        assertThatThrownBy(() -> run(NeedsVarde.class, "--varde.enabled=false", "--spring.datasource.url=jdbc:postgresql://localhost:1/shop"));
        assertThat(output).contains("APPLICATION FAILED TO START", "varde.enabled is false", "ObjectProvider<Varde>");
    }

    @Test
    void aGoodStartSaysWhatRuns(CapturedOutput output) {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             ConfigurableApplicationContext app = run(App.class, url(db), "--spring.datasource.username=postgres",
                 "--logging.level.io.github.khopland.varde=info")) {
            assertThat(app.isRunning()).isTrue();
            assertThat(output).containsPattern("Varde (\\S+ )?is running as node \\d+ \\(.+\\) in schema \"varde\"\n  mail  FIFO  ");
        }
    }
}
