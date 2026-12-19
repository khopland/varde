package io.github.khopland.varde.spring;

import java.util.Objects;

import org.springframework.context.SmartLifecycle;

/** Starts and stops one component with the application context, in the given phase. */
final class ManagedLifecycle implements SmartLifecycle {

    private final boolean autoStartup;
    private final int phase;
    private final Runnable start;
    private final Runnable stop;
    private volatile boolean running;

    ManagedLifecycle(boolean autoStartup, int phase, Runnable start, Runnable stop) {
        this.autoStartup = autoStartup;
        this.phase = phase;
        this.start = Objects.requireNonNull(start, "start");
        this.stop = Objects.requireNonNull(stop, "stop");
    }

    @Override
    public boolean isAutoStartup() {
        return autoStartup;
    }

    @Override
    public void start() {
        start.run();
        running = true;
    }

    @Override
    public void stop() {
        running = false;
        stop.run();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return phase;
    }
}
