package io.github.khopland.varde.feed;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.Db;
import io.github.khopland.varde.engine.SqlSchema;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.InternalTopicRegistrar;
import io.github.khopland.varde.extension.TopicExtension;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Durable feed reader for {@link Varde}. It starts and stops with the engine:
 *
 * <pre>{@code
 * VardeFeeds feeds = VardeFeeds.of(new ReleasesFeed());
 *
 * Varde varde = Varde.builder(dataSource)
 *     .configure(feeds)
 *     .handler(new ProcessReleaseHandler())
 *     .build();
 * varde.start();
 * }</pre>
 */
@Experimental
public final class VardeFeeds implements Consumer<Varde.Builder>, AutoCloseable {

    /** Header attached to every task enqueued by a bounded range replay. */
    public static final String REPLAY_HEADER = "varde-feed-replay";

    static final String REPLAY_LANE_PREFIX = "~replay/";
    private static final RetryPolicy FEED_RETRY = RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofMinutes(5)).forever();
    private static final Logger log = LoggerFactory.getLogger(VardeFeeds.class);

    /** What there is once the feeds have started. */
    record Running(Varde engine, DataSource dataSource, FeedStore store, FeedPoller poller, FeedKeeper keeper) {}

    private final Builder config;
    private final FeedLogs logs = new FeedLogs();
    /** Replaced, never changed. */
    private volatile Map<String, Feed<?>> feeds = Map.of();
    private boolean frozen;
    private volatile @Nullable ExtensionContext context;
    private volatile @Nullable Running running;
    private volatile boolean open;
    private final Deque<AutoCloseable> opened = new ArrayDeque<>();

    private VardeFeeds(Builder config) {
        this.config = config;
        config.handlers.forEach(this::register);
        config.publications.forEach(this::register);
    }

    public static Builder builder() {
        return new Builder();
    }

    public static VardeFeeds of(FeedHandler<?>... handlers) {
        return of(List.of(handlers));
    }

    public static VardeFeeds of(Collection<? extends FeedHandler<?>> handlers) {
        return builder().handlers(handlers).build();
    }

    // -------------------------------------------------------------------------
    // Registering
    // -------------------------------------------------------------------------

    /**
     * Registers a feed.
     *
     * @throws IllegalStateException after {@link Varde#start()}
     */
    public <E> void register(FeedHandler<E> handler) {
        register(Feed.resolveName(Objects.requireNonNull(handler, "handler").getClass()), handler);
    }

    /**
     * Registers where a {@link PublishedFeed} goes. Each of its sinks becomes a feed named
     * {@code <published feed>-to-<sink>}, which can be paused, sought, replayed and configured like any other.
     *
     * @throws IllegalStateException after {@link Varde#start()}
     */
    public synchronized <E> void register(FeedPublication<E> publication) {
        checkNotStarted(publication.name());
        FeedLogs.Log<E> log = logs.register(publication);
        publication.sinks().forEach((name, to) -> register(FeedPublication.relayName(publication.name(), name),
            new RelayHandler<>(new FeedLogSource<>(log, to.sink()), to.startAt())));
    }

    private synchronized <E> void register(String name, FeedHandler<E> handler) {
        checkNotStarted(name);
        FeedOptions.Builder options = FeedOptions.builder();
        config.defaults.accept(options);
        handler.configure(options);
        config.overrides.getOrDefault(name, _ -> {}).accept(options);
        Map<String, Feed<?>> next = new LinkedHashMap<>(feeds);
        if (next.putIfAbsent(name, new Feed<>(name, handler, options.build())) != null) {
            throw new IllegalArgumentException("Duplicate feed name: '" + name + "'");
        }
        feeds = Collections.unmodifiableMap(next);
    }

    private void checkNotStarted(String name) {
        if (frozen) {
            throw new IllegalStateException(
                "Cannot register feed '" + name + "' after Varde.start(); register all feeds before starting");
        }
    }

    /** The registered feeds, in order. */
    public List<Feed<?>> feeds() {
        return List.copyOf(feeds.values());
    }

    public boolean isRegistered(String feedName) {
        return feeds.containsKey(feedName);
    }

    Feed<?> require(String name) {
        Feed<?> feed = feeds.get(Objects.requireNonNull(name, "name"));
        if (feed == null) {
            throw new UnknownFeedException(name);
        }
        return feed;
    }

    // -------------------------------------------------------------------------
    // Operating
    // -------------------------------------------------------------------------

    /** Operates the feed of this handler. */
    @SuppressWarnings("unchecked")
    public <E> FeedClient<E> of(Class<? extends FeedHandler<E>> feedClass) {
        return (FeedClient<E>) feed(Feed.resolveName(feedClass));
    }

    /** Operates what {@code sink} of the published {@code feed} has sent. */
    @SuppressWarnings("unchecked")
    public <E> FeedClient<FeedEvent<E>> sink(Class<? extends PublishedFeed<E>> feed, String sink) {
        return (FeedClient<FeedEvent<E>>) feed(FeedPublication.relayName(FeedPublication.resolveName(feed), sink));
    }

    /** @throws UnknownFeedException if no feed of this name is registered */
    public FeedClient<?> feed(String name) {
        return admin().feed(name);
    }

    /** Operates feeds by name. */
    public FeedAdmin admin() {
        Running started = started();
        return new FeedAdmin(this, started, started.store());
    }

    // -------------------------------------------------------------------------
    // Publishing
    // -------------------------------------------------------------------------

    /**
     * Returns an implementation of {@code feed} that appends events to it. Make it once and hand it to
     * the code that appends, which then needs nothing else from here; the Spring Boot starter makes a
     * bean of it. {@link Varde#start()} fails if the feed has no {@link FeedPublication}.
     */
    public <F extends PublishedFeed<?>> F publisher(Class<F> feed) {
        return logs.publisher(Objects.requireNonNull(feed, "feed"));
    }

    /** Whether a {@link FeedPublication} serves a document at {@code path}. */
    public boolean serves(String path) {
        return logs.serves(Objects.requireNonNull(path, "path"));
    }

    /**
     * Answers a request for a served document. Call it from your web framework for {@code GET} and
     * {@code HEAD}, after checking that the caller may read the feed, and send what it returns. The Spring
     * Boot starter has {@code PublishedFeedEndpoints} for that.
     *
     * @param path        path in the application, as given to {@link FeedPublication#serve}
     * @param address     the full address requested, with its query: the document's links are made from it
     * @param ifNoneMatch the request's {@code If-None-Match} header, if it has one
     * @return empty if nothing is served at {@code path}
     */
    public Optional<FeedResponse> serve(String path, URI address, @Nullable String ifNoneMatch) {
        return logs.serve(Objects.requireNonNull(path, "path"), Objects.requireNonNull(address, "address"), ifNoneMatch);
    }

    // -------------------------------------------------------------------------
    // Starting and stopping
    // -------------------------------------------------------------------------

    /** Adds the feeds to an engine, for {@code Varde.builder(dataSource).configure(feeds)}. */
    @Override
    public void accept(Varde.Builder builder) {
        builder.extension(new Extension());
    }

    /** True once the feeds are read: after {@link Varde#start()}, or {@link #start()} without auto-start. */
    public boolean isRunning() {
        return open;
    }

    /** Starts reading, if {@link Builder#autoStart(boolean) autoStart(false)} is set. */
    public synchronized void start() {
        ExtensionContext started = context;
        if (started == null) {
            throw new IllegalStateException(
                "VardeFeeds must be registered via Varde.builder(ds).configure(feeds) and varde.start() called first");
        }
        if (open) {
            return;
        }
        Varde engine = started.varde();
        FeedStore store = new FeedStore(started.dataSource(), SqlSchema.of(engine.schema()), new Db(started::clockOffset));
        FeedObserver observer = config.observers.stream().<FeedObserver>map(QuietFeedObserver::new)
            .reduce(FeedObserver.NOOP, FeedObserver::and);
        FeedKeeper keeper = new FeedKeeper(feeds.values(), config.keeperInterval, () -> open, engine, store, logs);
        open = true;
        running = new Running(engine, started.dataSource(), store,
            new FeedPoller(() -> open, () -> engine instanceof VardeEngine node && node.isForcedStop(),
                engine, started.dataSource(), store, observer), keeper);
        try {
            createFeeds(store);
            for (Feed<?> feed : feeds.values()) {
                try {
                    feed.source().open();
                } catch (Exception e) {
                    throw new VardeException("Failed to open feed source for '" + feed.name() + "'", e);
                }
                opened.push(feed.source());
            }
        } catch (RuntimeException | Error e) {
            open = false;
            closeSources();
            throw e;
        }
        keeper.start();
    }

    private void createFeeds(FeedStore store) {
        store.create(feeds.values().stream().map(feed -> FeedStore.Start.feed(feed.name(), feed.options().startPaused())).toList());
        logs.start(store, started().engine());
    }

    private Running started() {
        Running started = running;
        if (started == null) {
            throw new IllegalStateException("VardeFeeds has not been started");
        }
        return started;
    }

    /** Pushes a poll for every partition of every feed that isn't paused, and then throws the first failure. */
    public void seedAllPartitions() {
        started().keeper().seedAll(false);
    }

    /**
     * Test support: returns every feed to where a first start leaves it. Deletes all partitions with their cursors,
     * replays, history, deduplication keys and pause flags, and every published feed's events, then registers the
     * feeds again and seeds their first polls. For tests sharing one database, such as {@code @VardeTest}, whose
     * {@code VardeTester.reset()} calls it after wiping the tasks while no worker claims; never on a live system.
     *
     * @throws IllegalStateException if the feeds have not started
     */
    public void resetForTests() {
        Running started = started();
        started.store().reset();
        createFeeds(started.store());
        started.keeper().seedAll(false);
    }

    @Override
    public synchronized void close() {
        if (open) {
            open = false;
            started().keeper().stop();
            closeSources();
        }
    }

    private void closeSources() {
        while (!opened.isEmpty()) {
            try {
                opened.pop().close();
            } catch (Exception e) {
                log.warn("Failed to close a feed source", e);
            }
        }
    }

    private <E> Decision poll(Feed<E> feed, Task<String> task) throws Exception {
        return open ? started().poller().handle(feed, task) : Decision.later(feed.options().pollInterval());
    }

    private final class Extension implements TopicExtension {
        @Override
        public String name() {
            return "varde-feed";
        }

        @Override
        public void onBeforeStart(InternalTopicRegistrar registrar) {
            synchronized (VardeFeeds.this) {
                frozen = true;
            }
            for (String name : config.overrides.keySet()) {
                if (!isRegistered(name)) {
                    throw new IllegalArgumentException("Feed options override configured for unknown feed '" + name
                        + "' (registered feeds: " + feeds.keySet() + ")");
                }
            }
            for (Feed<?> feed : feeds.values()) {
                registrar.register(topic(feed));
            }
        }

        private <E> InternalTopic<String> topic(Feed<E> feed) {
            return InternalTopic.of(feed.topicName(), Feed.POLL_PAYLOAD, TopicOptions.builder()
                .ordering(Ordering.SINGULAR).batchSize(1).concurrency(feed.options().concurrency())
                .retryPolicy(Objects.requireNonNullElse(feed.options().retryPolicy(), FEED_RETRY).notCounting(FeedChangedException.class))
                .build(), task -> poll(feed, task));
        }

        @Override
        public void onStart(ExtensionContext started) {
            context = started;
            logs.attach(started);
            if (config.autoStart) {
                VardeFeeds.this.start();
            }
        }

        @Override
        public void onClose() {
            VardeFeeds.this.close();
        }
    }

    public static final class Builder {
        private final List<FeedHandler<?>> handlers = new ArrayList<>();
        private final List<FeedPublication<?>> publications = new ArrayList<>();
        private final List<FeedObserver> observers = new ArrayList<>();
        private final Map<String, Consumer<FeedOptions.Builder>> overrides = new LinkedHashMap<>();
        private Consumer<FeedOptions.Builder> defaults = _ -> {};
        private Duration keeperInterval = Duration.ofMinutes(1);
        private boolean autoStart = true;

        private Builder() {}

        public Builder handler(FeedHandler<?> handler) {
            handlers.add(Objects.requireNonNull(handler, "handler"));
            return this;
        }

        public Builder handlers(Collection<? extends FeedHandler<?>> handlers) {
            handlers.forEach(this::handler);
            return this;
        }

        /** Publishes a feed of this application; see {@link FeedPublication}. */
        public Builder publish(FeedPublication<?> publication) {
            publications.add(Objects.requireNonNull(publication, "publication"));
            return this;
        }

        /** Sets options of every feed, before each handler's {@link FeedHandler#configure}. */
        public Builder defaultFeedOptions(Consumer<FeedOptions.Builder> customizer) {
            this.defaults = defaults.andThen(customizer);
            return this;
        }

        /** Sets options of one feed, after its {@link FeedHandler#configure}. */
        public Builder overrideFeedOptions(Class<? extends FeedHandler<?>> feedClass, Consumer<FeedOptions.Builder> override) {
            return overrideFeedOptions(Feed.resolveName(feedClass), override);
        }

        /** Sets options of one feed, after its {@link FeedHandler#configure}. */
        public Builder overrideFeedOptions(String feedName, Consumer<FeedOptions.Builder> override) {
            overrides.merge(feedName, override, Consumer::andThen);
            return this;
        }

        /** Whether the feeds start with the engine (default true), or wait for {@link VardeFeeds#start()}. */
        public Builder autoStart(boolean autoStart) {
            this.autoStart = autoStart;
            return this;
        }

        /** How often to look for new partitions and delete what is old (default 1 minute). */
        public Builder keeperInterval(Duration keeperInterval) {
            if (!keeperInterval.isPositive()) {
                throw new IllegalArgumentException("keeperInterval must be > 0");
            }
            this.keeperInterval = keeperInterval;
            return this;
        }

        /** Registers a {@link FeedObserver} told of every page read. */
        public Builder observer(FeedObserver observer) {
            observers.add(Objects.requireNonNull(observer, "observer"));
            return this;
        }

        public VardeFeeds build() {
            return new VardeFeeds(this);
        }
    }
}
