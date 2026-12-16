package io.github.khopland.varde.spring;

import java.util.List;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeBinding;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.SmartLifecycle;

/**
 * Materializes all {@link VardeBinding} beans before starting {@link Varde} (avoiding circular
 * Spring dependencies between {@code Varde}, topic handles, repositories, and handlers) and
 * gracefully unmounts bindings and drains in-flight tasks on shutdown.
 */
public final class VardeLifecycle implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(VardeLifecycle.class);

    private final Varde varde;
    private final boolean autoStartup;
    private final @Nullable ObjectProvider<VardeBinding> bindingProvider;
    private volatile List<VardeBinding> mountedBindings = List.of();

    public VardeLifecycle(Varde varde, boolean autoStartup) {
        this(varde, autoStartup, null);
    }

    public VardeLifecycle(
        Varde varde,
        boolean autoStartup,
        @Nullable ObjectProvider<VardeBinding> bindingProvider
    ) {
        this.varde = varde;
        this.autoStartup = autoStartup;
        this.bindingProvider = bindingProvider;
    }

    @Override
    public boolean isAutoStartup() {
        return autoStartup;
    }

    @Override
    public void start() {
        if (bindingProvider != null) {
            this.mountedBindings = bindingProvider.orderedStream().toList();
        }
        varde.start();
    }

    @Override
    public void stop() {
        List<VardeBinding> bindings = this.mountedBindings;
        this.mountedBindings = List.of();
        for (int i = bindings.size() - 1; i >= 0; i--) {
            try {
                bindings.get(i).close();
            } catch (RuntimeException e) {
                log.warn("Failed to close VardeBinding during shutdown: {}", e.getMessage());
            }
        }
        varde.close();
    }

    @Override
    public boolean isRunning() {
        // L7: Stay true even if fenced so Spring always invokes stop() and closes executors
        return varde.isLifecycleActive();
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 100;
    }
}
