package io.github.khopland.varde.junit;

import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.VardeSetupException;
import io.github.khopland.varde.VardeName;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for {@link EmbeddedVardePostgres} extra pool cleanup and {@link VardeExtension}
 * custom schema migration + startup failure cleanup.
 */
class VardeJunitPolishTest {

    private final AtomicBoolean ran = new AtomicBoolean();

    @VardeName("custom-schema-topic")
    final class CustomSchemaHandler implements TopicHandler<String> {
        @Override
        public Decision handle(Task<String> task) {
            ran.set(true);
            return Decision.success();
        }
    }

    @RegisterExtension
    final VardeExtension customSchemaExt = VardeExtension.create()
        .configure(b -> b
            .schema("junit_custom_schema")
            .handler(new CustomSchemaHandler()));

    @Test
    void testDatabaseCloseClosesExtraPoolsFromNewPool() {
        HikariDataSource extra1;
        HikariDataSource extra2;
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            extra1 = db.newPool(2);
            extra2 = db.newPool(2);
            assertThat(extra1.isClosed()).isFalse();
            assertThat(extra2.isClosed()).isFalse();
        }
        assertThat(extra1.isClosed()).isTrue();
        assertThat(extra2.isClosed()).isTrue();
    }

    @Test
    void vardeExtensionMigratesCustomSchemaOnEmbeddedPostgres() {
        assertThat(customSchemaExt.varde().schema()).isEqualTo("junit_custom_schema");
        customSchemaExt.varde().push(CustomSchemaHandler.class, "k1", "hello");
        customSchemaExt.tester().drain(CustomSchemaHandler.class);
        assertThat(ran).isTrue();
    }

    @Test
    void vardeExtensionClosesEngineWhenStartThrows() {
        VardeExtension failingExt = VardeExtension.create()
            .configure(b -> b.overrideTopicOptions("non-existent-topic", opts -> opts));
        try {
            assertThatThrownBy(() -> failingExt.beforeEach(null))
                .isInstanceOf(VardeSetupException.class)
                .hasMessageContaining("non-existent-topic");
        } finally {
            // afterEach must clean up ownedDatabase cleanly even after beforeEach threw
            failingExt.afterEach(null);
        }
    }
}
