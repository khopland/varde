package io.github.khopland.varde.feed.source;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class PartitionedSourceTest {

    private static final class Child implements CursorSource<String, Long> {
        private final AtomicInteger opens = new AtomicInteger();
        private final AtomicInteger closes = new AtomicInteger();
        private List<String> partitions = List.of(SINGLE);
        private boolean failOpen;
        private final CountDownLatch reading = new CountDownLatch(1);
        private final CountDownLatch finish = new CountDownLatch(1);

        @Override
        public List<String> partitions() {
            return partitions;
        }

        @Override
        public void open() {
            if (failOpen) {
                throw new IllegalStateException("can't open");
            }
            opens.incrementAndGet();
        }

        @Override
        public void close() {
            closes.incrementAndGet();
        }

        @Override
        public CursorCodec<Long> cursors() {
            return CursorCodec.number();
        }

        @Override
        public Long beginning(String partition) {
            return 0L;
        }

        @Override
        public Page<String, Long> read(String partition, Long cursor, int max) throws Exception {
            reading.countDown();
            assertThat(finish.await(30, TimeUnit.SECONDS)).isTrue();
            return Page.last(List.of(closes.get() == 0 ? "open" : "closed"), 1L);
        }
    }

    private final Map<String, Child> children = new LinkedHashMap<>();
    private Set<String> keys = Set.of("a");

    private PartitionedSource<String, Long> source() {
        return PartitionedSource.of(() -> keys, CursorCodec.number(), key -> children.computeIfAbsent(key, _ -> new Child()));
    }

    @Test
    void aChildWithPartitionsItCannotHaveIsClosedAndNothingChanges() throws Exception {
        PartitionedSource<String, Long> source = source();
        source.partitions();
        Child good = new Child();
        Child bad = new Child();
        bad.partitions = List.of("x", "y");
        children.put("b", good);
        children.put("c", bad);

        // a is gone, b could be opened, c can't be used.
        keys = new java.util.LinkedHashSet<>(List.of("b", "c"));
        assertThatThrownBy(source::partitions).isInstanceOf(IllegalStateException.class).hasMessageContaining("2 partitions");

        assertThat(bad.closes).hasValue(1);
        assertThat(good.closes).hasValue(1);
        assertThat(children.get("a").closes).hasValue(0);
        assertThat(source.isActive("a")).isTrue();
        assertThat(source.isActive("b")).isFalse();

        bad.partitions = List.of("x");
        assertThat(source.partitions()).containsExactly("b", "c");
        assertThat(children.get("a").closes).hasValue(1);
        source.close();
    }

    @Test
    void aChildThatCannotBeOpenedIsClosedAndLeavesTheOthers() throws Exception {
        PartitionedSource<String, Long> source = source();
        source.partitions();
        Child bad = new Child();
        bad.failOpen = true;
        children.put("b", bad);
        keys = Set.of("b");
        assertThatThrownBy(source::partitions).hasMessage("can't open");
        assertThat(bad.closes).hasValue(1);
        assertThat(source.isActive("a")).isTrue();
        assertThat(children.get("a").closes).hasValue(0);
        source.close();
    }

    @Test
    void aChildIsClosedOnlyAfterTheReadThatUsesIt() throws Exception {
        PartitionedSource<String, Long> source = source();
        source.partitions();
        Child a = children.get("a");
        CompletableFuture<Page<String, Long>> read = new CompletableFuture<>();
        Thread.ofVirtual().start(() -> {
            try {
                read.complete(source.read("a", 0L, 10));
            } catch (Throwable t) {
                read.completeExceptionally(t);
            }
        });
        assertThat(a.reading.await(30, TimeUnit.SECONDS)).isTrue();

        keys = Set.of();
        assertThat(source.partitions()).isEmpty();
        assertThat(a.closes).hasValue(0);
        assertThatThrownBy(() -> source.read("a", 0L, 10)).isInstanceOf(IllegalStateException.class).hasMessageContaining("not active");

        a.finish.countDown();
        assertThat(read.get(30, TimeUnit.SECONDS).entries()).containsExactly("open");
        assertThat(a.closes).hasValue(1);
        source.close();
        assertThat(a.closes).hasValue(1);
    }
}
