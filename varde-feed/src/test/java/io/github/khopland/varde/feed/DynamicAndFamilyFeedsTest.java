package io.github.khopland.varde.feed;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.KeyTopicHandler;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.PartitionedSource;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class DynamicAndFamilyFeedsTest {

    private final List<String> typedPayloads = new CopyOnWriteArrayList<>();
    private final List<String> keyIds = new CopyOnWriteArrayList<>();
    private final List<String> delayedIds = new CopyOnWriteArrayList<>();
    private final InMemorySource dispatchSource = new InMemorySource();

    private final List<String> reconcileProcessed = new CopyOnWriteArrayList<>();
    private final List<String> resetEvents = new CopyOnWriteArrayList<>();
    private final InMemorySource reconcileSource = new InMemorySource();
    private final PartitionedSource<String, Long> reconcilePartitioned = PartitionedSource.of(
        () -> Set.of("2026"), CursorCodec.number(),
        _ -> reconcileSource
    );

    private final List<String> supplierProcessed = new CopyOnWriteArrayList<>();
    private final Set<String> supplierActiveKeys = new LinkedHashSet<>(List.of("alpha"));
    private final Map<String, InMemorySource> supplierSources = new ConcurrentHashMap<>();
    private final PartitionedSource<String, Long> supplierPartitioned = PartitionedSource.of(
        () -> Set.copyOf(supplierActiveKeys), CursorCodec.number(),
        k -> supplierSources.computeIfAbsent(k, _k -> new InMemorySource())
    );

    private final VardeFeeds feeds = VardeFeeds.of(
        new DispatchFeed(dispatchSource),
        new ReconcileFeed(reconcilePartitioned, partition -> {
            resetEvents.add(partition);
            // Purge pending tasks on the target topic when the feed resets
            varde().cancelPending(ReconcileTargetHandler.class, partition + ":id-1");
            varde().cancelPending(ReconcileTargetHandler.class, partition + ":id-2");
        }),
        new SupplierFeed(supplierPartitioned)
    );

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .defaultTopicOptions(o -> o.concurrency(1).batchSize(1))
            .configure(feeds)
            .handler(new DispTypedHandler(typedPayloads))
            .handler(new DispKeysHandler(keyIds))
            .handler(new DispDelayedHandler(delayedIds))
            .handler(new ReconcileTargetHandler(reconcileProcessed))
            .handler(new SupTargetHandler(supplierProcessed))
        );

    private Varde varde() {
        return ext.varde();
    }

    private void pollFeed(String feedName) {
        try (var _ = ext.tester().claimOnly("feed." + feedName)) {
            ext.tester().awaitIdle();
        }
    }

    @Test
    void feedContextDispatchSupportsFilterPushReplaceCoalesceAndDelay() {
        dispatchSource.append(
            "skip:ignored",
            "replace:k1:v1",
            "replace:k1:v2",
            "coalesce:k2",
            "coalesce:k2",
            "delay:k3",
            "push:k4"
        );

        FeedClient<String> client = feeds.of(DispatchFeed.class);
        assertThat(client.name()).isEqualTo("dispatch-demo");
        pollFeed(client.name());

        // Drain typed & key topics: replace kept v2, coalesce collapsed duplicate k2, push kept k4
        ext.tester().drainOnly(DispTypedHandler.class);
        ext.tester().drainOnly(DispKeysHandler.class);
        assertThat(typedPayloads).containsExactly("k1=v2", "push:k4=push:k4");
        assertThat(keyIds).containsExactly("k2");

        // Delayed task is scheduled (not ready) before the delay elapses
        var delayedStats = ext.varde().admin().topic(DispDelayedHandler.class).stats();
        assertThat(delayedStats.ready()).isZero();
        assertThat(delayedStats.scheduled()).isEqualTo(1);
        try (var _ = ext.tester().claimOnly(DispDelayedHandler.class)) {
            ext.tester().awaitIdle();
        }
        assertThat(delayedIds).isEmpty();

        // Advance clock past delay -> delayed task runs
        ext.tester().advanceClock(Duration.ofMinutes(6));
        ext.tester().drainOnly(DispDelayedHandler.class);
        assertThat(delayedIds).containsExactly("k3");
    }

    @Test
    void resetRunsOnResetAndReadsAgain() {
        reconcileSource.append("id-1", "id-2");

        FeedClient<String> client = feeds.of(ReconcileFeed.class);
        pollFeed(client.name());
        assertThat(client.status().partitions()).hasSize(1);
        assertThat(client.status().partitions().getFirst().cursor()).isEqualTo("2");

        // Tasks are queued (not yet drained); reset cancels them via onReset,
        // resets the cursor to 0, and restarts polling
        client.reset();

        assertThat(resetEvents).containsExactly("2026");
        assertThat(client.status().partitions().getFirst().cursor()).isEqualTo("0");

        pollFeed(client.name());
        ext.tester().drainOnly(ReconcileTargetHandler.class);

        // Only the post-reset re-ingested tasks ran (the pre-reset ones were cancelled by onReset)
        assertThat(reconcileProcessed).containsExactly("2026:id-1", "2026:id-2");
        assertThat(client.status().partitions().getFirst().cursor()).isEqualTo("2");
    }

    @Test
    void partitionsComeAndGoAndFeedClientControls() {
        supplierSources.computeIfAbsent("alpha", _k -> new InMemorySource()).append("a1");
        supplierSources.computeIfAbsent("beta", _k -> new InMemorySource()).append("b1");

        assertThat(supplierSources.get("alpha").openCount.get()).isEqualTo(1);
        assertThat(supplierSources.get("beta").openCount.get()).isZero();

        FeedClient<String> client = feeds.of(SupplierFeed.class);
        pollFeed(client.name());
        ext.tester().drainOnly(SupTargetHandler.class);
        assertThat(supplierProcessed).containsExactly("alpha:a1");

        // Add beta, remove alpha
        supplierActiveKeys.remove("alpha");
        supplierActiveKeys.add("beta");
        client.pollNow();
        assertThat(supplierSources.get("alpha").closeCount.get()).isEqualTo(1);
        assertThat(supplierSources.get("beta").openCount.get()).isEqualTo(1);
        assertThat(supplierPartitioned.isActive("alpha")).isFalse();
        assertThat(supplierPartitioned.isActive("beta")).isTrue();

        pollFeed(client.name());
        ext.tester().drainOnly(SupTargetHandler.class);
        assertThat(supplierProcessed).containsExactly("alpha:a1", "beta:b1");

        // FeedClient pause/resume controls
        client.pause("maintenance", "ops");
        assertThat(client.status().paused()).isTrue();
        assertThat(client.status().pausedReason()).isEqualTo("maintenance");
        client.resume();
        assertThat(client.status().paused()).isFalse();

        // The polls that this ran and cancelled are the feed's own business
        client.complete();
        assertThat(ext.varde().admin().history().latest(null, 10)).isEmpty();
    }

    @Test
    void preStartRegisterAndOverrideFeedOptionsWorkAndFailFast() {
        // Already-started VardeFeeds rejects late registration
        assertThatThrownBy(() -> feeds.register(new ExtraFeed(new InMemorySource())))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("after Varde.start()");

        // Pre-start register() succeeds and overrideFeedOptions() wins over configure()
        InMemorySource src = new InMemorySource();
        src.append("m1", "m2", "m3", "m4");
        List<String> out = new CopyOnWriteArrayList<>();

        VardeFeeds localFeeds = VardeFeeds.builder()
            .defaultFeedOptions(o -> o.concurrency(2))
            .overrideFeedOptions(ConfigurableFeed.class, o -> o.pageSize(3).pollInterval(Duration.ofSeconds(7)))
            .build();

        try (Varde varde = Varde.builder(ext.dataSource())
            .schema("feed_reg_it")
            .defaultTopicOptions(o -> o.concurrency(1).batchSize(1))
            .configure(localFeeds)
            .handler(new ConfigurableOutHandler(out))
            .build()) {

            // Register before varde.start()
            localFeeds.register(new ConfigurableFeed(src));
            assertThat(localFeeds.isRegistered("configurable")).isTrue();
            Feed<?> compiled = localFeeds.feeds().getFirst();
            assertThat(compiled.name()).isEqualTo("configurable");
            assertThat(compiled.options().concurrency()).isEqualTo(2);
            assertThat(compiled.options().pageSize()).isEqualTo(3);
            assertThat(compiled.options().pollInterval()).isEqualTo(Duration.ofSeconds(7));

            varde.start();

            // Registering after varde.start() fails fast
            assertThatThrownBy(() -> localFeeds.register(new ExtraFeed(new InMemorySource())))
                .isInstanceOf(IllegalStateException.class);
        }

        // Unknown feed name in overrideFeedOptions fails fast on varde.start()
        VardeFeeds unknownOverrideFeeds = VardeFeeds.builder()
            .handler(new ConfigurableFeed(new InMemorySource()))
            .overrideFeedOptions("nonexistent-feed", o -> o.pageSize(5))
            .build();

        try (Varde varde = Varde.builder(ext.dataSource())
            .schema("feed_unknown_override_it")
            .configure(unknownOverrideFeeds)
            .build()) {
            assertThatThrownBy(varde::start)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("nonexistent-feed");
        }
    }

    // -------------------------------------------------------------------------
    // Topic & Feed handlers
    // -------------------------------------------------------------------------

    @VardeName("disp-typed")
    private static final class DispTypedHandler implements TopicHandler<String> {
        private final List<String> seen;

        DispTypedHandler(List<String> seen) {
            this.seen = seen;
        }

        @Override
        public void configure(TopicOptions.Builder options) {
            options.replaceable(true);
        }

        @Override
        public Decision handle(Task<String> task) {
            seen.add(task.identifier() + "=" + task.payload());
            return Decision.success();
        }
    }

    @VardeName("disp-keys")
    private static final class DispKeysHandler implements KeyTopicHandler {
        private final List<String> seen;

        DispKeysHandler(List<String> seen) {
            this.seen = seen;
        }

        @Override
        public Decision handle(String identifier) {
            seen.add(identifier);
            return Decision.success();
        }
    }

    @VardeName("disp-delayed")
    private static final class DispDelayedHandler implements KeyTopicHandler {
        private final List<String> seen;

        DispDelayedHandler(List<String> seen) {
            this.seen = seen;
        }

        @Override
        public Decision handle(String identifier) {
            seen.add(identifier);
            return Decision.success();
        }
    }

    @VardeName("reconcile-target")
    private static final class ReconcileTargetHandler implements KeyTopicHandler {
        private final List<String> seen;

        ReconcileTargetHandler(List<String> seen) {
            this.seen = seen;
        }

        @Override
        public Decision handle(String identifier) {
            seen.add(identifier);
            return Decision.success();
        }
    }

    @VardeName("sup-target")
    private static final class SupTargetHandler implements KeyTopicHandler {
        private final List<String> seen;

        SupTargetHandler(List<String> seen) {
            this.seen = seen;
        }

        @Override
        public Decision handle(String identifier) {
            seen.add(identifier);
            return Decision.success();
        }
    }

    @VardeName("configurable-out")
    private static final class ConfigurableOutHandler implements TopicHandler<String> {
        private final List<String> seen;

        ConfigurableOutHandler(List<String> seen) {
            this.seen = seen;
        }

        @Override
        public Decision handle(Task<String> task) {
            seen.add(task.payload());
            return Decision.success();
        }
    }

    @VardeName("dispatch-demo")
    private static final class DispatchFeed implements FeedHandler<String> {
        private final InMemorySource source;

        DispatchFeed(InMemorySource source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(10).pollInterval(Duration.ofSeconds(5));
        }

        @Override
        public boolean accept(String entry) {
            return !entry.startsWith("skip:");
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            String[] parts = entry.split(":");
            switch (parts[0]) {
                case "replace" -> ctx.replace(DispTypedHandler.class, parts[1], parts[2]);
                case "coalesce" -> ctx.coalesce(DispKeysHandler.class, parts[1]);
                case "delay" -> ctx.add(TaskDraft.builder(DispDelayedHandler.class, parts[1]).delay(Duration.ofMinutes(5)).build());
                default -> ctx.push(DispTypedHandler.class, entry, entry);
            }
        }
    }

    @VardeName("reconcile-feed")
    private static final class ReconcileFeed implements FeedHandler<String> {
        private final PartitionedSource<String, Long> source;
        private final Consumer<String> onReset;

        ReconcileFeed(PartitionedSource<String, Long> source, Consumer<String> onReset) {
            this.source = source;
            this.onReset = onReset;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(5));
        }

        @Override
        public void onEntry(String id, FeedContext ctx) {
            ctx.push(ReconcileTargetHandler.class, ctx.partition() + ":" + id);
        }

        @Override
        public void onReset(String partition) {
            onReset.accept(partition);
        }
    }

    @VardeName("supplier-feed")
    private static final class SupplierFeed implements FeedHandler<String> {
        private final PartitionedSource<String, Long> source;

        SupplierFeed(PartitionedSource<String, Long> source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(5));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(SupTargetHandler.class, ctx.partition() + ":" + entry);
        }
    }

    private static final class ConfigurableFeed implements FeedHandler<String> {
        private final InMemorySource source;

        ConfigurableFeed(InMemorySource source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pageSize(25).pollInterval(Duration.ofSeconds(30));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(ConfigurableOutHandler.class, entry, entry);
        }
    }

    private static final class ExtraFeed implements FeedHandler<String> {
        private final InMemorySource source;

        ExtraFeed(InMemorySource source) {
            this.source = source;
        }

        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(ConfigurableOutHandler.class, entry, entry);
        }
    }

    /** Minimal single-partition in-memory CursorSource for self-contained varde-feed tests. */
    private static final class InMemorySource implements CursorSource<String, Long> {
        private final List<String> items = new ArrayList<>();
        final AtomicInteger openCount = new AtomicInteger();
        final AtomicInteger closeCount = new AtomicInteger();

        synchronized void append(String... entries) {
            for (String e : entries) {
                items.add(e);
            }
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
        public synchronized Page<String, Long> read(String partition, Long cursor, int max) {
            int start = (int) Math.min(cursor, items.size());
            int end = Math.min(start + max, items.size());
            List<String> slice = List.copyOf(items.subList(start, end));
            return new Page<>(slice, (long) end, end < items.size());
        }

        @Override
        public void open() {
            openCount.incrementAndGet();
        }

        @Override
        public void close() {
            closeCount.incrementAndGet();
        }
    }
}
