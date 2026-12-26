package io.github.khopland.varde.quarkus.runtime;

import java.util.List;

import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.KeyTopicHandler;
import io.github.khopland.varde.PipelineHandler;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicHandlers;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;

import io.quarkus.arc.All;
import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;
import jakarta.annotation.Priority;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Singleton;
import jakarta.interceptor.Interceptor;
import org.jspecify.annotations.Nullable;

/** Registers the handlers of the application, and starts and stops Varde with it. */
@Singleton
public final class VardeLifecycle {
    private final VardeConfig config;
    private final VardeDatabase database;
    private final List<VardeModule> modules;
    private final Schedules schedules;
    private @Nullable Varde varde;

    VardeLifecycle(VardeConfig config, VardeDatabase database, @All List<VardeModule> modules, Schedules schedules) {
        this.config = config;
        this.database = database;
        this.modules = modules;
        this.schedules = schedules;
    }

    /** Before the application's own observers, which can then push tasks. */
    void start(@Observes @Priority(Interceptor.Priority.LIBRARY_BEFORE) StartupEvent event, Varde varde, TaskMethods methods,
               @Any Instance<TopicSpec<?>> handlers, @Any Instance<TopicHandlers> groups) {
        this.varde = varde;
        schedules.set(methods.registerOn(varde));
        handlers.forEach(handler -> register(varde, handler));
        groups.forEach(group -> group.forEach(handler -> register(varde, handler)));
        modules.forEach(VardeModule::register);
        if (config.autoStart()) {
            varde.start();
            modules.forEach(module -> module.start(varde));
        }
    }

    private static void register(Varde varde, TopicSpec<?> handler) {
        if (handler instanceof TopicHandler<?> || handler instanceof KeyTopicHandler
            || handler instanceof BatchTopicHandler<?> || handler instanceof PipelineHandler<?>) {
            varde.register(handler);
        }
    }

    /** Before the application's own observers, so that handlers still have what they need. */
    void stop(@Observes @Priority(Interceptor.Priority.LIBRARY_BEFORE) ShutdownEvent event) {
        modules.reversed().forEach(VardeModule::stop);
        Varde started = varde;
        if (started != null) {
            started.close();
        }
        database.close();
    }
}
