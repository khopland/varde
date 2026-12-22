package io.github.khopland.varde.workflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class FlusherTest {

    @Test
    void writesThatWaitGoTogetherAndOnlyTheBadOneFails() throws Exception {
        ConcurrentLinkedQueue<List<Integer>> groups = new ConcurrentLinkedQueue<>();
        CountDownLatch allWait = new CountDownLatch(1);
        Flusher<Integer, Integer> flusher = new Flusher<>(false, values -> {
            try {
                allWait.await();
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
            groups.add(values);
            if (values.contains(13)) {
                throw new IllegalArgumentException("13");
            }
            return values.stream().map(v -> v * 2).toList();
        });
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            CountDownLatch asked = new CountDownLatch(50);
            List<Future<String>> results = IntStream.range(0, 50).mapToObj(i -> threads.submit(() -> {
                asked.countDown();
                try {
                    return String.valueOf(flusher.write(i));
                } catch (IllegalArgumentException e) {
                    return "failed " + e.getMessage();
                }
            })).toList();
            asked.await();
            allWait.countDown();
            for (int i = 0; i < 50; i++) {
                assertThat(results.get(i).get()).isEqualTo(i == 13 ? "failed 13" : String.valueOf(i * 2));
            }
        }
        assertThat(groups).contains(List.of(13));
        assertThat(flusher.write(100)).isEqualTo(200);
    }
}
