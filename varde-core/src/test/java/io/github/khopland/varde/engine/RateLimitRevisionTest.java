package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin.RateLimitConflictException;
import java.sql.Connection;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Optimistic locking of rate-limit overrides. */
class RateLimitRevisionTest {

    private static final Duration SECOND = Duration.ofSeconds(1);

    @Test
    void onlyOneOfTwoAdminsThatStartFromTheSameRevisionWins() throws Exception {
        try (HikariDataSource ds = TestDb.create(6); Varde varde = Varde.builder(ds).nodeName("admin").migrateSchema(false).build()) {
            TestDb.seed(ds, "limited", TopicOptions.defaults(), "k");
            CompletableFuture<Long> second;
            try (Connection first = ds.getConnection()) {
                first.setAutoCommit(false);
                first.createStatement().executeUpdate("UPDATE varde.topic SET rate_limit = jsonb_build_object('permits', 10,"
                    + " 'per_micros', 1000000, 'burst', 10, 'updated_by', 'alice', 'updated_at', now(), 'revision', 1)");
                second = CompletableFuture.supplyAsync(() ->
                    varde.admin().topic("limited").setRateLimit(5, SECOND, 5, "bob", 0L).revision());
                TestDb.awaitLockWait(ds);
                first.commit();
                first.setAutoCommit(true);
            }
            assertThatThrownBy(() -> second.get(10, TimeUnit.SECONDS)).hasCauseInstanceOf(RateLimitConflictException.class);

            assertThat(varde.admin().topic("limited").setRateLimit(5, SECOND, 5, "bob", 1L).revision()).isEqualTo(2);
            assertThat(varde.admin().topic("limited").setRateLimit(6, SECOND, 6, null, null).revision()).isEqualTo(3);
        }
    }
}
