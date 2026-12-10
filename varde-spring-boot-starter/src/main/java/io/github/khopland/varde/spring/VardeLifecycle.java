package io.github.khopland.varde.spring;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.VardeEngine;

import org.springframework.context.SmartLifecycle;

/**
 * Starts Varde after the Spring context is ready and drains in-flight tasks on shutdown.
 */
public final class VardeLifecycle implements SmartLifecycle {

    private final Varde varde;
    private final boolean autoStartup;

    public VardeLifecycle(Varde varde, boolean autoStartup) {
        this.varde = varde;
        this.autoStartup = autoStartup;
    }

    @Override
    public boolean isAutoStartup() {
        return autoStartup;
    }

    @Override
    public void start() {
        varde.start();
    }

    @Override
    public void stop() {
        varde.close();
    }

    @Override
    public boolean isRunning() {
        // L7: Stay true even if fenced so Spring always invokes stop() and closes executors
        if (varde instanceof VardeEngine engine) {
            return engine.isLifecycleActive();
        }
        return varde.isRunning();
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 100;
    }
}
