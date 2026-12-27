package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.engine.VardeEngine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Moving the simulated clock back ({@link VardeTester#reset()}) must never let a concurrent
 * housekeeping pass see this node's lease as expired: it would mark the node stopped and fence it.
 */
class ClockRewindLeaseTest {

    static final TopicRef<String> REWIND_LEASE_TOPIC = TopicRef.of("rewind-lease", String.class);
    interface RewindLeaseTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return REWIND_LEASE_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1);
        }
    }

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b ->
        b.handler((RewindLeaseTopic) _ -> Decision.success()));

    @Test
    void rewindingTheClockNeverFencesTheNodeUnderConcurrentHousekeeping() throws Exception {
        VardeEngine engine = (VardeEngine) ext.varde();
        AtomicBoolean stop = new AtomicBoolean();
        Thread housekeeping = Thread.ofPlatform().name("rewind-housekeeping").start(() -> {
            while (!stop.get()) {
                engine.runHousekeepingOnce();
                Thread.yield();
            }
        });
        try {
            for (int i = 0; i < 40 && engine.isHealthy(); i++) {
                ext.advanceClock(Duration.ofHours(1));
                ext.tester().reset();
            }
        } finally {
            stop.set(true);
            housekeeping.join();
        }
        engine.runHousekeepingOnce();
        assertThat(engine.isHealthy()).as("node must stay alive across clock rewinds").isTrue();
        assertThat(engine.isRunning()).isTrue();
        assertThat(ext.clockOffset()).isZero();
    }
}
