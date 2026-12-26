package io.github.khopland.varde.quarkus;

import io.github.khopland.varde.ui.UiUser;

import io.quarkus.security.identity.SecurityIdentity;
import io.vertx.ext.web.RoutingContext;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * Decides who may do what in the dashboard. Declare a CDI bean of this type if {@code quarkus.varde.ui.operator-roles} is not
 * enough:
 *
 * {@snippet :
 * @ApplicationScoped
 * public class DashboardUsers implements VardeUiUserResolver {
 *     public UiUser resolve(SecurityIdentity identity, RoutingContext request) {
 *         if (identity.isAnonymous()) return null;
 *         String name = identity.getPrincipal().getName();
 *         return identity.hasRole("varde-admin") ? UiUser.operator(name) : UiUser.viewer(name);
 *     }
 * }
 * }
 */
@Experimental
@FunctionalInterface
public interface VardeUiUserResolver {
    /**
     * Returns who sent the request, or null to refuse it with status 403. It may block.
     *
     * @param identity who Quarkus says it is, which may be anonymous
     */
    @Nullable UiUser resolve(SecurityIdentity identity, RoutingContext request);
}
