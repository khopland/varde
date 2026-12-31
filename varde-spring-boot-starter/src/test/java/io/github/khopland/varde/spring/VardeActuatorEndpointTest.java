package io.github.khopland.varde.spring;


import io.github.khopland.varde.TopicRef;
import java.time.Duration;
import java.util.Map;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicAdmin;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin.SelectorScope;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.endpoint.SecurityContext;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What each action of {@code /actuator/varde/<topic>} does. */
class VardeActuatorEndpointTest {

    static final TopicRef<String> DOOMED_HANDLER_TOPIC = TopicRef.of("doomed", String.class);
    static final class DoomedHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return DOOMED_HANDLER_TOPIC; }
        @Override
        public void configure(TopicOptions.Builder options) {
            options.pollInterval(Duration.ofMillis(20)).retryPolicy(RetryPolicy.none());
        }

        @Override
        public Decision handle(Task<String> task) {
            return Decision.deadLetter(new IllegalStateException("never works: secret-error-pii"));
        }
    }

    @Test
    void everyActionDoesWhatItSays() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeAdminAutoConfiguration.class))
                .withBean(DataSource.class, db::dataSource)
                .withBean(DoomedHandler.class, DoomedHandler::new)
                .withPropertyValues("varde.dedicated-heartbeat-pool=false")
                .run(ctx -> {
                    VardeActuatorEndpoint endpoint = ctx.getBean(VardeActuatorEndpoint.class);
                    Varde varde = ctx.getBean(Varde.class);
                    TopicAdmin topic = varde.admin().topic("doomed");
                    for (int i = 0; i < 4; i++) {
                        varde.push(TaskDraft.builder(DOOMED_HANDLER_TOPIC, "d" + i)
                            .payload("secret-payload-pii-" + i)
                            .header("authorization", "Bearer s3cret")
                            .build());
                    }
                    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                    while (topic.stats().deadLetter() < 4) {
                        assertThat(System.nanoTime()).isLessThan(deadline);
                        Thread.sleep(10);
                    }

                    // Topic detail must expose redacted RedactedTask only — never raw payload, headers, or error text
                    Map<String, Object> topicView = endpoint.topic("doomed");
                    assertThat(topicView).isNotNull();
                    @SuppressWarnings("unchecked")
                    java.util.List<VardeActuatorEndpoint.RedactedTask> dlSummaries =
                        (java.util.List<VardeActuatorEndpoint.RedactedTask>) topicView.get("deadLetters");
                    assertThat(dlSummaries).hasSize(4)
                        .allSatisfy(entry -> assertThat(entry).isInstanceOf(VardeActuatorEndpoint.RedactedTask.class));
                    String serialized = tools.jackson.databind.json.JsonMapper.shared()
                        .writeValueAsString(java.util.List.of(topicView, act(endpoint, "dry-run", null)));
                    assertThat(serialized)
                        .contains("\"identifier\":\"d0\"", "\"preview\":[{\"taskId\"")
                        .doesNotContain("secret-payload-pii")
                        .doesNotContain("authorization")
                        .doesNotContain("Bearer s3cret")
                        .doesNotContain("secret-error-pii")
                        .doesNotContain("\"headers\"")
                        .doesNotContain("\"payload\"")
                        .doesNotContain("\"lastError\"");

                    // Paused, so that a revived task stays where the test can see it
                    assertThat(act(endpoint, "pause", null)).isEqualTo(Map.of("paused", true));
                    assertThat(topic.pause()).as("It is paused already").isFalse();
                    assertThat(act(endpoint, "dry-run", null)).as("Dead letters, unless it says otherwise").containsEntry("count", 4L);
                    assertThat(act(endpoint, "revive", 1)).isEqualTo(Map.of("revived", 1));
                    assertThat(topic.stats().ready()).isEqualTo(1);
                    assertThat(endpoint.action("doomed", "dry-run", null, SelectorScope.QUEUE, null, null, null, SecurityContext.NONE))
                        .containsEntry("count", 1L);
                    assertThat(act(endpoint, "discard", null)).isEqualTo(Map.of("discarded", 3));
                    assertThat(topic.stats().deadLetter()).isZero();
                    assertThat(act(endpoint, "resume", null)).isEqualTo(Map.of("resumed", true));
                    assertThat(topic.resume()).as("It is no longer paused").isFalse();

                    assertThatThrownBy(() -> act(endpoint, "explode", null))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("explode");
                });
        }
    }

    private static Map<String, Object> act(VardeActuatorEndpoint endpoint, String action, @Nullable Integer limit) {
        return endpoint.action("doomed", action, limit, null, null, null, null, SecurityContext.NONE);
    }
}
