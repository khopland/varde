package io.github.khopland.varde.quarkus.runtime;

import java.util.List;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.quarkus.VardeUiConfigurer;
import io.github.khopland.varde.ui.UiUser;
import io.github.khopland.varde.ui.VardeUiServer;

import io.quarkus.arc.All;
import io.quarkus.runtime.LaunchMode;
import jakarta.inject.Singleton;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Serves the dashboard from a server of its own, in an application without HTTP or if it is told to. */
@Singleton
public final class UiServerModule implements VardeModule {
    private static final Logger log = LoggerFactory.getLogger(UiServerModule.class);

    private final VardeConfig.Ui config;
    private final VardeDatabase database;
    private final List<UiPart> parts;
    private final List<VardeUiConfigurer> configurers;
    private final List<EmbeddedUi> embedded;
    private @Nullable VardeUiServer server;

    /** A dashboard that Quarkus serves. */
    public interface EmbeddedUi {}

    UiServerModule(VardeConfig config, VardeDatabase database, @All List<UiPart> parts, @All List<VardeUiConfigurer> configurers,
                   @All List<EmbeddedUi> embedded) {
        this.config = config.ui();
        this.database = database;
        this.parts = parts;
        this.configurers = configurers;
        this.embedded = embedded;
    }

    static VardeConfig.UiMode mode(VardeConfig.Ui config) {
        return config.mode() != VardeConfig.UiMode.AUTO ? config.mode()
            : LaunchMode.current() == LaunchMode.DEVELOPMENT ? VardeConfig.UiMode.DEV : VardeConfig.UiMode.PROTECTED;
    }

    @Override
    public void start(Varde varde) {
        if (!embedded.isEmpty() && !config.standalone()) {
            return;
        }
        VardeUiServer.Builder builder = VardeUiServer.builder(varde, database.own())
            .host(config.host())
            .port(config.port())
            .allowedHosts(config.allowedHosts().orElse(List.of()))
            .requestTimeout(config.requestTimeout())
            .maxConcurrentRequests(config.maxConcurrentRequests())
            .allowUnredactedRepro(config.allowUnredactedRepro());
        if (mode(config) == VardeConfig.UiMode.DEV) {
            builder.users(_ -> UiUser.operator("dev"));
        }
        parts.forEach(part -> part.addTo(builder));
        configurers.forEach(configurer -> configurer.configure(builder));
        VardeUiServer made = builder.build();
        server = made;
        made.start();
        log.info("Varde dashboard at http://{}:{}", config.host(), made.port());
    }

    @Override
    public void stop() {
        if (server != null) {
            server.close();
        }
    }
}
