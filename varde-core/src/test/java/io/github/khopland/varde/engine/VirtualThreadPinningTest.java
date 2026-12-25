package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.InternalTopic;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordedFrame;
import jdk.jfr.consumer.RecordedStackTrace;
import jdk.jfr.consumer.RecordingFile;
import org.junit.jupiter.api.Test;

/**
 * Verifies with JFR that running Varde's virtual-thread engine workload (FIFO + SINGULAR claims, retries,
 * {@code onCommit} hooks, heartbeats, housekeeping, and LISTEN/NOTIFY) does not pin carrier threads inside
 * Varde frames.
 */
class VirtualThreadPinningTest {

    @Test
    void engineWorkloadDoesNotPinVirtualThreadsInVardeFrames() throws Exception {
        Path dump = Files.createTempFile("varde-vt-pinning-", ".jfr");
        try (HikariDataSource ds = TestDb.create(12)) {
            AtomicInteger fifoDone = new AtomicInteger();
            AtomicInteger singularDone = new AtomicInteger();

            try (Recording recording = new Recording()) {
                recording.enable("jdk.VirtualThreadPinned").withThreshold(Duration.ofMillis(5));
                recording.start();

                try (Varde varde = Varde.builder(ds)
                    .nodeName("pinning-check")
                    .migrateSchema(false)
                    .listenNotifications(true)
                    .heartbeatInterval(Duration.ofMillis(100))
                    .nodeLease(Duration.ofSeconds(5))
                    .internalTopic(InternalTopic.of(
                        "pin-fifo",
                        TestDb.STRING,
                        TopicOptions.builder().ordering(Ordering.FIFO).concurrency(4).batchSize(2).build(),
                        task -> {
                            task.onCommit(conn -> {
                                try (var st = conn.createStatement()) {
                                    st.execute("SELECT 1");
                                }
                            });
                            fifoDone.incrementAndGet();
                            return Decision.success();
                        }))
                    .internalTopic(InternalTopic.of(
                        "pin-singular",
                        TestDb.STRING,
                        TopicOptions.builder()
                            .ordering(Ordering.SINGULAR)
                            .concurrency(4)
                            .batchSize(2)
                            .retryPolicy(RetryPolicy.exponential(Duration.ofMillis(1), Duration.ofMillis(1))
                                .attempts(3).withJitter(0.0))
                            .build(),
                        task -> {
                            if (task.failures() == 0) {
                                return Decision.retry(new RuntimeException("transient"));
                            }
                            singularDone.incrementAndGet();
                            return Decision.success();
                        }))
                    .build()) {
                    varde.start();
                    List<TaskDraft<String>> fifoBatch = new ArrayList<>();
                    List<TaskDraft<String>> singularBatch = new ArrayList<>();
                    for (int i = 0; i < 20; i++) {
                        fifoBatch.add(TaskDraft.ofInternal("pin-fifo", TestDb.STRING, "f-" + i, "v"));
                        singularBatch.add(TaskDraft.ofInternal("pin-singular", TestDb.STRING, "s-" + (i % 5), "v"));
                    }
                    varde.pushAll(fifoBatch);
                    varde.pushAll(singularBatch);
                    TestDb.await(() -> fifoDone.get() == 20 && singularDone.get() == 20);
                }

                recording.stop();
                recording.dump(dump);
            }

            List<String> vardePins = new ArrayList<>();
            for (RecordedEvent event : RecordingFile.readAllEvents(dump)) {
                if (!"jdk.VirtualThreadPinned".equals(event.getEventType().getName())) {
                    continue;
                }
                RecordedStackTrace stack = event.getStackTrace();
                if (stack != null && stack.getFrames().stream().anyMatch(VirtualThreadPinningTest::isVardeFrame)) {
                    vardePins.add(event.toString());
                }
            }
            assertThat(vardePins)
                .as("No virtual thread pinning should occur inside io.github.khopland.varde frames")
                .isEmpty();
        } finally {
            Files.deleteIfExists(dump);
        }
    }

    private static boolean isVardeFrame(RecordedFrame frame) {
        return frame.getMethod() != null
            && frame.getMethod().getType() != null
            && frame.getMethod().getType().getName().startsWith("io.github.khopland.varde.");
    }
}
