package io.github.khopland.varde.quarkus.deployment;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;

import io.quarkus.test.QuarkusExtensionTest;
import jakarta.inject.Inject;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** Flyway makes the tables, before Varde looks for them. */
class FlywayTest {
    @RegisterExtension
    static final QuarkusExtensionTest APP = TestApp.with()
        .overrideConfigKey("quarkus.datasource.jdbc.url", TestApp.emptyDatabase())
        .overrideConfigKey("quarkus.varde.migrate-schema", "false")
        .overrideConfigKey("quarkus.flyway.active", "true")
        .overrideConfigKey("quarkus.flyway.migrate-at-start", "true")
        .overrideConfigKey("quarkus.flyway.locations", "io/github/khopland/varde/db");

    @VardeName("mail")
    interface Mail extends TopicSpec<String> {}

    @Inject
    Varde varde;
    @Inject
    Flyway flyway;

    @Test
    void vardeUsesTheTablesThatFlywayMade() {
        assertThat(flyway.info().applied()).isNotEmpty();
        varde.push(Mail.class, "a", "a");
        assertThat(varde.admin().searchByIdentifier("a", 1)).hasSize(1);
    }
}
