package io.github.khopland.varde.flow;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;

import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;

class RunWatcherTest {

    @Test
    void registrationSurvivesAnotherWaiterLeavingAtTheSameTime() throws Exception {
        RunWatcher watcher = new RunWatcher(new PGSimpleDataSource(), "unused");
        watcher.close(); // so it never connects
        UUID runId = UUID.randomUUID();
        for (int i = 0; i < 2_000; i++) {
            CompletableFuture<Void> leaving = watcher.register(runId);
            CyclicBarrier start = new CyclicBarrier(2);
            Thread other = Thread.startVirtualThread(() -> {
                awaitStart(start);
                watcher.unregister(runId, leaving);
            });
            awaitStart(start);
            CompletableFuture<Void> staying = watcher.register(runId);
            other.join();

            watcher.close(); // wakes every registered waiter
            assertThat(staying).isCompleted();
            watcher.unregister(runId, staying);
        }
    }

    private static void awaitStart(CyclicBarrier start) {
        try {
            start.await();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
