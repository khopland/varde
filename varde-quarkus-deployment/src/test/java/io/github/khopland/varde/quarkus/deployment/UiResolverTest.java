package io.github.khopland.varde.quarkus.deployment;

import static io.github.khopland.varde.quarkus.deployment.TestApp.get;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.quarkus.VardeUiUserResolver;
import io.github.khopland.varde.ui.UiUser;

import io.quarkus.security.identity.SecurityIdentity;
import io.quarkus.test.QuarkusExtensionTest;
import io.vertx.ext.web.RoutingContext;
import jakarta.inject.Singleton;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** The dashboard, for users that the application knows. */
class UiResolverTest {
    @RegisterExtension
    static final QuarkusExtensionTest APP = TestApp.with().overrideConfigKey("quarkus.varde.ui.enabled", "true");

    @Singleton
    static class Users implements VardeUiUserResolver {
        @Override
        public @Nullable UiUser resolve(SecurityIdentity identity, RoutingContext request) {
            String user = request.request().getHeader("X-User");
            return user == null || !identity.isAnonymous() ? null : UiUser.operator(user);
        }
    }

    @Test
    void theResolverSaysWhoItIs() throws Exception {
        assertThat(get("/varde/api/health").statusCode()).isEqualTo(403);
        assertThat(get("/varde/api/capabilities", "X-User", "ann").body()).contains("\"user\":\"ann\"", "\"writable\":true");
    }
}
