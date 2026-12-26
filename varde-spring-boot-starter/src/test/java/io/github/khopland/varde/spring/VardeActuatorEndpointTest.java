package io.github.khopland.varde.spring;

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
import io.github.khopland.varde.VardeAdmin.RateLimitOverride;
import io.github.khopland.varde.VardeAdmin.SelectorScope;
import io.github.khopland.varde.VardeName;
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

    @VardeName("doomed")
    static final class DoomedHandler implements TopicHandler<String> {
        @Override
        public void configure(TopicOptions.Builder options) {
            options.pollInterval(Duration.ofMillis(20)).retryPolicy(RetryPolicy.none());
        }

        @Override
        public Decision handle(Task<String> task) {
            return Decision.deadLetter(new IllegalStateException("never works"));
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
                        varde.push(TaskDraft.of(DoomedHandler.class, "d" + i, "p"));
                    }
                    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                    while (topic.stats().deadLetter() < 4) {
                        assertThat(System.nanoTime()).isLessThan(deadline);
                        Thread.sleep(10);
                    }

                    // Paused, so that a revived task stays where the test can see it
                    assertThat(act(endpoint, "pause", null)).isEqualTo(Map.of("paused", true));
                    assertThat(topic.pause()).as("It is paused already").isFalse();
                    assertThat(act(endpoint, "dry-run", null)).as("Dead letters, unless it says otherwise").containsEntry("count", 4L);
                    assertThat(act(endpoint, "revive", 1)).isEqualTo(Map.of("revived", 1));
                    assertThat(topic.stats().ready()).isEqualTo(1);
                    assertThat(endpoint.action("doomed", "dry-run", null, null, null, null, SelectorScope.QUEUE, null, null, SecurityContext.NONE))
                        .containsEntry("count", 1L);
                    assertThat(act(endpoint, "discard", null)).isEqualTo(Map.of("discarded", 3));
                    assertThat(topic.stats().deadLetter()).isZero();
                    assertThat(act(endpoint, "resume", null)).isEqualTo(Map.of("resumed", true));
                    assertThat(topic.resume()).as("It is no longer paused").isFalse();

                    RateLimitOverride limit = (RateLimitOverride) limit(endpoint, 7, Duration.ofSeconds(1)).get("rateLimit");
                    assertThat(limit.burst()).as("As many as the limit, unless it says otherwise").isEqualTo(7);
                    assertThatThrownBy(() -> limit(endpoint, 7, null))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("per");
                    assertThatThrownBy(() -> limit(endpoint, null, Duration.ofSeconds(1)))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("permits");
                    assertThatThrownBy(() -> act(endpoint, "explode", null))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("explode");
                });
        }
    }

    private static Map<String, Object> act(VardeActuatorEndpoint endpoint, String action, @Nullable Integer limit) {
        return endpoint.action("doomed", action, null, null, null, limit, null, null, null, SecurityContext.NONE);
    }

    private static Map<String, Object> limit(VardeActuatorEndpoint endpoint, @Nullable Integer permits, @Nullable Duration per) {
        return endpoint.action("doomed", "rate-limit", permits, per, null, null, null, null, null, SecurityContext.NONE);
    }
}
