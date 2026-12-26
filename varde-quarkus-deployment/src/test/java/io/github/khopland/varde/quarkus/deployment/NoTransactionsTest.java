package io.github.khopland.varde.quarkus.deployment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.TopicSpec;

import io.quarkus.test.QuarkusExtensionTest;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** A data source that has no part in JTA transactions: a push can't join one, and says so. */
class NoTransactionsTest {
    @RegisterExtension
    static final QuarkusExtensionTest APP = TestApp.with()
        .overrideConfigKey("quarkus.datasource.jdbc.transactions", "disabled");

    @VardeName("mail")
    interface Mail extends TopicSpec<String> {}

    @ApplicationScoped
    static class Mails {
        @Inject
        Varde varde;

        @Transactional
        void send(String id) {
            varde.push(Mail.class, id, id);
        }
    }

    @Inject
    Mails mails;
    @Inject
    Varde varde;

    @Test
    void aPushFailsInATransactionButNotWithoutOne() {
        assertThatThrownBy(() -> mails.send("a")).hasStackTraceContaining("jdbc.transactions=disabled")
            .hasStackTraceContaining("quarkus.varde.data-source");
        varde.push(Mail.class, "b", "b");
        assertThat(varde.admin().searchByIdentifier("a", 1)).isEmpty();
        assertThat(varde.admin().searchByIdentifier("b", 1)).hasSize(1);
    }
}
