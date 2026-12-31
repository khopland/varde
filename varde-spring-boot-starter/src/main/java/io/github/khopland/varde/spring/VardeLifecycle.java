package io.github.khopland.varde.spring;

import io.github.khopland.varde.Varde;

import org.springframework.context.SmartLifecycle;

/**
 * Starts and stops {@link Varde} with the Spring application context lifecycle.
 */
public final class VardeLifecycle implements SmartLifecycle {

    /**
     * Below Spring Boot's web server startup ({@code MAX_VALUE - 2048}) and graceful shutdown ({@code MAX_VALUE - 1024}),
     * so Varde migrates and starts before HTTP traffic is accepted and stays open until in-flight HTTP requests drain.
     */
    static final int PHASE = SmartLifecycle.DEFAULT_PHASE - 4096;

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
        // Stay true even if fenced so Spring always invokes stop() and closes executors
        return varde.isLifecycleActive();
    }

    @Override
    public int getPhase() {
        return PHASE;
    }
}
