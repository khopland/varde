package io.github.khopland.varde.feed;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;

import io.github.khopland.varde.SpecResolver;
import io.github.khopland.varde.TypeRef;

/**
 * Where a {@link PublishedFeed} goes: the sinks it is pushed to, the documents it is served as, and
 * how long its events are kept.
 *
 * <pre>{@code
 * FeedPublication.of(OrderEvents.class, out -> out
 *     .to("kafka", KafkaSink.topic("orders", "kafka:9092"))
 *     .serve("/feeds/orders.atom", AtomFormat.of("Orders", (event, item) -> item.title(event.value().title()))));
 * }</pre>
 *
 * <p>Pass it to {@link VardeFeeds.Builder#publish(FeedPublication)}, or declare it as a bean with the
 * Spring Boot starter. Every application that appends to the feed needs one; it may have no
 * destinations if another application on the same database has them.
 *
 * @param <E> event type
 */
public final class FeedPublication<E> {

    public static final Duration DEFAULT_RETENTION = Duration.ofDays(7);
    public static final int DEFAULT_EVENTS_PER_DOCUMENT = 50;

    record Destination<E>(String name, FeedSink<E> sink, StartAt startAt) {}

    private final String name;
    private final TypeRef<E> eventType;
    private final Duration retention;
    private final int eventsPerDocument;
    private final List<Destination<E>> destinations;
    private final Map<String, FeedFormat<E>> documents;

    private FeedPublication(Builder<E> builder) {
        this.name = builder.name;
        this.eventType = builder.eventType;
        this.retention = builder.retention;
        this.eventsPerDocument = builder.eventsPerDocument;
        this.destinations = List.copyOf(builder.destinations.values());
        this.documents = Map.copyOf(builder.documents);
    }

    public static <E> FeedPublication<E> of(Class<? extends PublishedFeed<E>> feed, Consumer<Builder<E>> configure) {
        Builder<E> builder = new Builder<>(resolveName(feed), SpecResolver.resolveTypeRef(feed, PublishedFeed.class, 0));
        Objects.requireNonNull(configure, "configure").accept(builder);
        return new FeedPublication<>(builder);
    }

    static String resolveName(Class<?> feed) {
        if (!Objects.requireNonNull(feed, "feed").isInterface()) {
            throw new IllegalArgumentException(feed.getName() + " must be an interface that extends PublishedFeed");
        }
        return Feed.checkName(SpecResolver.resolveName(
            feed, PublishedFeed.class, Set.of(PublishedFeed.class)), feed);
    }

    /** The name a sink's progress is kept and operated under, as a feed of its own. */
    static String relayName(String feed, String destination) {
        return feed + "-to-" + destination;
    }

    /** Name of the published feed. */
    public String name() {
        return name;
    }

    TypeRef<E> eventType() {
        return eventType;
    }

    Duration retention() {
        return retention;
    }

    int eventsPerDocument() {
        return eventsPerDocument;
    }

    List<Destination<E>> destinations() {
        return destinations;
    }

    Map<String, FeedFormat<E>> documents() {
        return documents;
    }

    @Override
    public String toString() {
        return "FeedPublication[" + name + "]";
    }

    /** Configures a {@link FeedPublication}. */
    public static final class Builder<E> {

        private final String name;
        private final TypeRef<E> eventType;
        private final Map<String, Destination<E>> destinations = new LinkedHashMap<>();
        private final Map<String, FeedFormat<E>> documents = new LinkedHashMap<>();
        private Duration retention = DEFAULT_RETENTION;
        private int eventsPerDocument = DEFAULT_EVENTS_PER_DOCUMENT;

        private Builder(String name, TypeRef<E> eventType) {
            this.name = name;
            this.eventType = eventType;
        }

        /** Pushes the feed to {@code sink}, starting with the oldest event kept. */
        public Builder<E> to(String name, FeedSink<E> sink) {
            return to(name, sink, StartAt.OLDEST);
        }

        /**
         * Pushes the feed to {@code sink}.
         *
         * @param name identifies the sink's saved position. Under another name it starts over as a new one.
         */
        public Builder<E> to(String name, FeedSink<E> sink, StartAt startAt) {
            Objects.requireNonNull(name, "name");
            Feed.checkName(relayName(this.name, name), this.name + " to " + name);
            Destination<E> destination = new Destination<>(
                name, Objects.requireNonNull(sink, "sink"), Objects.requireNonNull(startAt, "startAt"));
            if (destinations.putIfAbsent(name, destination) != null) {
                throw new IllegalArgumentException("Published feed '" + this.name + "' already has a sink named '" + name + "'");
            }
            return this;
        }

        /**
         * Offers the newest events as a document that links to older ones. This opens no endpoint: the
         * application exposes the document, with its own access checks, through {@link VardeFeeds#serve} or,
         * with the Spring Boot starter, {@code PublishedFeedEndpoints}.
         *
         * @param path what the document is found by, and where the application is expected to expose it,
         *             such as {@code /feeds/orders.atom}
         */
        public Builder<E> serve(String path, FeedFormat<E> format) {
            Objects.requireNonNull(path, "path");
            Objects.requireNonNull(format, "format");
            if (!path.startsWith("/") || path.contains("?") || path.contains("#")) {
                throw new IllegalArgumentException("A document's path starts with '/' and has no query, not '" + path + "'");
            }
            if (documents.putIfAbsent(path, format) != null) {
                throw new IllegalArgumentException("Published feed '" + name + "' is already served at " + path);
            }
            return this;
        }

        /**
         * How long events are kept after they were published (default 7 days). They are then deleted
         * even if a sink hasn't sent them; that sink stops with an error rather than skip them.
         */
        public Builder<E> retention(Duration retention) {
            Objects.requireNonNull(retention, "retention");
            if (retention.isZero() || retention.isNegative()) {
                throw new IllegalArgumentException("retention must be > 0");
            }
            this.retention = retention;
            return this;
        }

        /** How many events each served document has (default {@value #DEFAULT_EVENTS_PER_DOCUMENT}). */
        public Builder<E> eventsPerDocument(int eventsPerDocument) {
            if (eventsPerDocument < 1) {
                throw new IllegalArgumentException("eventsPerDocument must be >= 1, not " + eventsPerDocument);
            }
            this.eventsPerDocument = eventsPerDocument;
            return this;
        }
    }
}
