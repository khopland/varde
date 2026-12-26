package io.github.khopland.varde.quarkus.runtime;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

import io.github.khopland.varde.ReproRedactor;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeSetupException;
import io.github.khopland.varde.quarkus.VardeUiUserResolver;
import io.github.khopland.varde.ui.UiRequest;
import io.github.khopland.varde.ui.UiResponse;
import io.github.khopland.varde.ui.UiUser;
import io.github.khopland.varde.ui.VardeUi;

import io.quarkus.arc.All;
import io.quarkus.security.identity.IdentityProvider;
import io.quarkus.security.identity.SecurityIdentity;
import io.quarkus.vertx.http.runtime.security.HttpAuthenticationMechanism;
import io.quarkus.vertx.http.runtime.security.QuarkusHttpUser;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpHeaders;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServerResponse;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.handler.BodyHandler;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Singleton;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Serves the dashboard from the application's own HTTP server, so that the application's security applies to it. */
@Singleton
public final class UiRoutes implements VardeModule, UiServerModule.EmbeddedUi {
    private static final Logger log = LoggerFactory.getLogger(UiRoutes.class);

    /** The providers that every application with {@code quarkus-security} has, which alone let nobody sign in. */
    private static final Set<String> ALWAYS_THERE = Set.of("io.quarkus.security.runtime.AnonymousIdentityProvider",
        "io.quarkus.security.runtime.X509IdentityProvider");

    private final VardeConfig.Ui config;
    private final String path;
    /** Where the admin API is, which by default is below the dashboard. */
    private final Optional<String> admin;
    private final VardeDatabase database;
    private final List<UiPart> parts;
    private final List<ReproRedactor> redactors;
    private final List<VardeUiUserResolver> resolvers;
    private final boolean canSignIn;
    private volatile @Nullable VardeUi ui;

    UiRoutes(VardeConfig config, VardeBuildTimeConfig fixed, VardeDatabase database, @All List<UiPart> parts,
             @All List<ReproRedactor> redactors, @All List<VardeUiUserResolver> resolvers,
             @Any Instance<IdentityProvider<?>> identityProviders, @Any Instance<HttpAuthenticationMechanism> mechanisms) {
        this.config = config.ui();
        this.path = VardeUi.normalizeBasePath(fixed.ui().path());
        this.admin = fixed.admin().enabled() ? Optional.of(VardeUi.normalizeBasePath(fixed.admin().path())) : Optional.empty();
        this.database = database;
        this.parts = parts;
        this.redactors = redactors;
        this.resolvers = resolvers;
        this.canSignIn = identityProviders.handlesStream().map(UiRoutes::type).anyMatch(name -> !ALWAYS_THERE.contains(name))
            || mechanisms.handlesStream().map(UiRoutes::type)
                .anyMatch(name -> !name.startsWith("io.quarkus.") || name.endsWith(".MtlsAuthenticationMechanism"));
    }

    private static String type(Instance.Handle<?> found) {
        return found.getBean().getBeanClass().getName();
    }

    void routes(@Observes Router router) {
        if (config.standalone()) {
            return;
        }
        BodyHandler body = BodyHandler.create(false).setBodyLimit(VardeUi.MAX_REQUEST_BODY_BYTES);
        // Everything there but the admin API, which may be below it
        String but = admin.map(api -> "(?!" + Pattern.quote(api) + "(/|$))").orElse("");
        String route = "^" + but + Pattern.quote(path) + "(/.*)?$";
        router.routeWithRegex(HttpMethod.GET, route).blockingHandler(this::handle, false);
        router.routeWithRegex(HttpMethod.POST, route).handler(body).blockingHandler(this::handle, false);
    }

    @Override
    public void start(Varde varde) {
        if (config.standalone()) {
            return;
        }
        boolean open = UiServerModule.mode(config) == VardeConfig.UiMode.DEV;
        if (resolvers.isEmpty() && !open && !canSignIn) {
            throw new VardeSetupException("The Varde dashboard is on, but nobody can sign in to it.",
                "Add a Quarkus security extension such as quarkus-oidc, declare a VardeUiUserResolver bean, or set"
                    + " quarkus.varde.ui.mode=dev where everyone may use it.");
        }
        VardeUi.Builder builder = VardeUi.builder(varde, database.own())
            .basePath(path)
            .requestTimeout(config.requestTimeout())
            .maxConcurrentRequests(config.maxConcurrentRequests())
            .allowUnredactedRepro(config.allowUnredactedRepro());
        redactors.stream().findFirst().ifPresent(builder::reproRedactor);
        parts.forEach(part -> part.addTo(builder));
        ui = builder.build();
        log.info("Varde dashboard at {} ({})", path.isEmpty() ? "/" : path,
            !resolvers.isEmpty() ? "with a VardeUiUserResolver" : open ? "open to everyone" : "for those who are signed in");
    }

    @Override
    public void stop() {
        VardeUi started = ui;
        if (started != null) {
            started.close();
        }
    }

    private void handle(RoutingContext request) {
        VardeUi started = ui;
        if (started == null) {
            request.response().setStatusCode(503).end();
            return;
        }
        String relative = Paths.below(request);
        String csrf = request.request().getHeader(VardeUi.CSRF_HEADER);
        boolean api = relative.startsWith(path + "/api/");
        UiUser user = api ? user(request) : null;
        Buffer body = request.request().method().equals(HttpMethod.POST) ? request.body().buffer() : null;
        answer(request, started.handle(new UiRequest(request.request().method().name(), relative, request.request().query(),
            body == null || body.length() == 0 ? null : body.toString(StandardCharsets.UTF_8), user,
            csrf != null && !csrf.isBlank())));
    }

    private @Nullable UiUser user(RoutingContext request) {
        SecurityIdentity known = QuarkusHttpUser.getSecurityIdentityBlocking(request, null);
        SecurityIdentity identity = known != null ? known : new Nobody();
        if (!resolvers.isEmpty()) {
            return resolvers.getFirst().resolve(identity, request);
        }
        String name = identity.isAnonymous() ? "" : identity.getPrincipal().getName();
        if (UiServerModule.mode(config) == VardeConfig.UiMode.DEV) {
            return UiUser.operator(name.isBlank() ? "dev" : name);
        }
        if (name.isBlank()) {
            return null;
        }
        return config.operatorRoles().orElse(List.of()).stream().anyMatch(identity::hasRole)
            ? UiUser.operator(name) : UiUser.viewer(name);
    }

    private static void answer(RoutingContext request, UiResponse answer) {
        HttpServerResponse response = request.response().setStatusCode(answer.status())
            .putHeader(HttpHeaders.CONTENT_TYPE, answer.contentType());
        VardeUi.SECURITY_HEADERS.forEach(response::putHeader);
        if (answer.cacheControl() != null) {
            response.putHeader(HttpHeaders.CACHE_CONTROL, answer.cacheControl());
        }
        response.end(Buffer.buffer(answer.body()));
    }
}
