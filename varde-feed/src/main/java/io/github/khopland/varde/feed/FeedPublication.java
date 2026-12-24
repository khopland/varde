package io.github.khopland.varde.feed;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.TypeRef;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * Where a {@link PublishedFeed} goes: the sinks it is pushed to, the documents it is served as, and
 * how long its events are kept.
 *
 * <pre>{@code
 * FeedPublication.of(OrderEvents.class)
 *     .to("kafka", KafkaSink.topic("orders", "kafka:9092"))
 *     .serve("/feeds/orders.atom", AtomFormat.of("Orders", (event, item) -> item.title(event.value().title())));
 * }</pre>
 *
 * <p>Pass it to {@link VardeFeeds.Builder#publish}, or declare it as a bean with the Spring Boot starter. Every
 * application that appends to the feed needs one; it may have no destinations if another application on the same
 * database has them. It never changes: each method returns a new one.
 *
 * @param name              name of the published feed
 * @param eventType         what is appended to it
 * @param sinks             what it is pushed to, by name
 * @param documents         what it is served as, by path
 * @param retention         how long events are kept
 * @param eventsPerDocument how many events each document has
 * @param <E>               event type
 */
@Experimental
public record FeedPublication<E>(String name, TypeRef<E> eventType, Map<String, Sink<E>> sinks, Map<String, FeedFormat<E>> documents,
                                 Duration retention, int eventsPerDocument) {

    public static final Duration DEFAULT_RETENTION = Duration.ofDays(7);
    public static final int DEFAULT_EVENTS_PER_DOCUMENT = 50;

    /** A sink, and where in the feed it starts. */
    public record Sink<E>(FeedSink<E> sink, StartAt startAt) {
        public Sink {
            Objects.requireNonNull(sink, "sink");
            Objects.requireNonNull(startAt, "startAt");
        }
    }

    public FeedPublication {
        Objects.requireNonNull(eventType, "eventType");
        if (!retention.isPositive()) {
            throw new IllegalArgumentException("retention must be > 0");
        }
        if (eventsPerDocument < 1) {
            throw new IllegalArgumentException("eventsPerDocument must be >= 1, not " + eventsPerDocument);
        }
        for (String sink : sinks.keySet()) {
            Feed.checkName(relayName(name, sink), name + " to " + sink);
        }
        for (String path : documents.keySet()) {
            if (!path.startsWith("/") || path.contains("?") || path.contains("#")) {
                throw new IllegalArgumentException("A document's path starts with '/' and has no query, not '" + path + "'");
            }
        }
    }

    /** Publishes {@code feed}, to nothing yet. */
    public static <E> FeedPublication<E> of(Class<? extends PublishedFeed<E>> feed) {
        return new FeedPublication<>(resolveName(feed), SpecResolver.resolveTypeRef(feed, PublishedFeed.class, 0), Map.of(), Map.of(),
            DEFAULT_RETENTION, DEFAULT_EVENTS_PER_DOCUMENT);
    }

    static String resolveName(Class<?> feed) {
        if (!Objects.requireNonNull(feed, "feed").isInterface()) {
            throw new IllegalArgumentException(feed.getName() + " must be an interface that extends PublishedFeed");
        }
        return Feed.checkName(SpecResolver.resolveName(feed, PublishedFeed.class, Set.of(PublishedFeed.class)), feed);
    }

    /** The name a sink's progress is kept and operated under, as a feed of its own. */
    static String relayName(String feed, String sink) {
        return feed + "-to-" + sink;
    }

    /** Pushes the feed to {@code sink}, starting with the oldest event kept. */
    public FeedPublication<E> to(String name, FeedSink<E> sink) {
        return to(name, sink, StartAt.OLDEST);
    }

    /**
     * Pushes the feed to {@code sink}.
     *
     * @param name identifies the sink's saved position. Under another name it starts over as a new one.
     */
    public FeedPublication<E> to(String name, FeedSink<E> sink, StartAt startAt) {
        return new FeedPublication<>(this.name, eventType, with(sinks, name, new Sink<>(sink, startAt)), documents, retention, eventsPerDocument);
    }

    /**
     * Offers the newest events as a document that links to older ones. This opens no endpoint: the
     * application exposes the document, with its own access checks, through {@link VardeFeeds#serve} or,
     * with the Spring Boot starter, {@code PublishedFeedEndpoints}.
     *
     * @param path what the document is found by, and where the application is expected to expose it,
     *             such as {@code /feeds/orders.atom}
     */
    public FeedPublication<E> serve(String path, FeedFormat<E> format) {
        return new FeedPublication<>(name, eventType, sinks, with(documents, path, format), retention, eventsPerDocument);
    }

    /**
     * How long events are kept after they were published (default 7 days). They are then deleted
     * even if a sink hasn't sent them; that sink stops with an error rather than skip them.
     */
    public FeedPublication<E> retention(Duration retention) {
        return new FeedPublication<>(name, eventType, sinks, documents, retention, eventsPerDocument);
    }

    /** How many events each served document has (default {@value #DEFAULT_EVENTS_PER_DOCUMENT}). */
    public FeedPublication<E> eventsPerDocument(int eventsPerDocument) {
        return new FeedPublication<>(name, eventType, sinks, documents, retention, eventsPerDocument);
    }

    private <T> Map<String, T> with(Map<String, T> destinations, String key, T destination) {
        Map<String, T> all = new LinkedHashMap<>(destinations);
        if (all.putIfAbsent(Objects.requireNonNull(key), Objects.requireNonNull(destination)) != null) {
            throw new IllegalArgumentException("Published feed '" + name + "' already goes to '" + key + "'");
        }
        return all;
    }
}
