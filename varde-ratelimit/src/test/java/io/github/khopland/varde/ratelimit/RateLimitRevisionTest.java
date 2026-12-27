package io.github.khopland.varde.ratelimit;

import java.sql.Connection;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Optimistic locking and validation of rate-limit overrides. */
class RateLimitRevisionTest {

    private static final Duration SECOND = Duration.ofSeconds(1);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing();

    @Test
    void validatesArgumentsAndRevisionConflicts() {
        RateLimitAdmin admin = RateLimitAdmin.of(ext.varde());
        assertThatThrownBy(() -> admin.set(" ", 1, SECOND, 1)).isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("topic must not be blank");
        assertThatThrownBy(() -> admin.set("mail", 0, SECOND, 1)).isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("permits must be >= 1");
        assertThatThrownBy(() -> admin.set("mail", 1, Duration.ofNanos(999_999), 1)).isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("per must be >= 1ms");
        assertThatThrownBy(() -> admin.set("mail", 1, RateLimitOverride.MAX_PER.plusMillis(1), 1))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("per must be at most");
        assertThatThrownBy(() -> admin.set("mail", 1, SECOND, 0)).isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("burst must be >= 1");
        assertThatThrownBy(() -> admin.set("mail", 1, SECOND, 1, null, -1L)).isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("expectedRevision must be >= 0");
        assertThatThrownBy(() -> admin.clear("mail", -1L)).isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("expectedRevision must be >= 0");

        assertThat(admin.get("mail")).isEmpty();
        assertThat(admin.clear("mail")).isFalse();
        assertThat(admin.clear("mail", 3L)).isFalse();

        assertThat(admin.set("mail", 1, Duration.ofMillis(1), 1, null, 0L).burst()).isEqualTo(1);
        assertThat(admin.list()).extracting(RateLimitOverride::topic).containsExactly("mail");
        assertThat(admin.set("mail", 1, RateLimitOverride.MAX_PER, 1).per())
            .isEqualTo(RateLimitOverride.MAX_PER.truncatedTo(ChronoUnit.MILLIS));
        assertThatThrownBy(() -> admin.set("mail", 2, SECOND, 1, null, 0L))
            .isInstanceOf(RateLimitConflictException.class)
            .hasMessageContaining("has revision").hasMessageContaining("expected 0");
        assertThatThrownBy(() -> admin.clear("mail", 0L))
            .isInstanceOf(RateLimitConflictException.class).hasMessageContaining("expected 0");
        assertThat(admin.clear("mail")).isTrue();
        assertThat(admin.list()).isEmpty();
    }

    @Test
    void onlyOneOfTwoAdminsThatStartFromTheSameRevisionWins() throws Exception {
        Varde varde = ext.varde();
        RateLimitAdmin admin = RateLimitAdmin.of(varde);
        DataSource ds = ext.dataSource();
        CompletableFuture<Long> second;
        try (Connection first = ds.getConnection()) {
            first.setAutoCommit(false);
            first.createStatement().executeUpdate(
                "INSERT INTO varde.rate_limit_override (topic_name, permits, per_ms, burst, updated_by, revision) "
                    + "VALUES ('limited', 10, 1000, 10, 'alice', 1)");
            second = CompletableFuture.supplyAsync(() -> admin.set("limited", 5, SECOND, 5, "bob", 0L).revision());
            Thread.sleep(50);
            first.commit();
            first.setAutoCommit(true);
        }
        assertThatThrownBy(() -> second.get(10, TimeUnit.SECONDS)).hasCauseInstanceOf(RateLimitConflictException.class);

        assertThat(admin.set("limited", 5, SECOND, 5, "bob", 1L).revision()).isEqualTo(2);
        assertThat(admin.set("limited", 6, SECOND, 6, null, null).revision()).isEqualTo(3);
    }
}
