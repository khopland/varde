package io.github.khopland.varde.spring;

import io.github.khopland.varde.ui.UiUser;

import jakarta.servlet.http.HttpServletRequest;
import org.jspecify.annotations.Nullable;

/**
 * Resolves who is calling the embedded Varde dashboard from the incoming servlet request.
 *
 * <p>Register a bean of this type to hook any authentication and authorization library (Spring Security, Apache Shiro,
 * Pac4j, custom JWT/session filters, or reverse-proxy headers) into the dashboard:
 * {@snippet :
 * @Bean
 * VardeUiUserResolver vardeUiUsers() {
 *     return request -> {
 *         Principal principal = request.getUserPrincipal();
 *         if (principal == null) return null;
 *         return request.isUserInRole("VARDE_ADMIN")
 *             ? UiUser.operator(principal.getName())
 *             : UiUser.viewer(principal.getName());
 *     };
 * }
 * }
 *
 * <p>Returning {@code null} refuses the API request with HTTP 403.
 */
@FunctionalInterface
public interface VardeUiUserResolver {

    @Nullable UiUser resolve(HttpServletRequest request);
}
