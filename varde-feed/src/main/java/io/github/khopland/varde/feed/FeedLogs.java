package io.github.khopland.varde.feed;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;

import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Published feeds at run time: appending to them, waking their sinks, serving documents, and retention. */
final class FeedLogs {

    private static final Logger log = LoggerFactory.getLogger(FeedLogs.class);
    private static final Duration WAKE_DELAY = Duration.ofMillis(100);
    private static final int MAX_DELETE_BATCHES = 200;
    private static final String BEFORE = "before=";
    private static final String AFTER = "after=";
    private static final String LIMIT = "limit=";
    private static final String AT = "at=";
    private static final int MAX_QUERY_LIMIT = 1_000;

    /** Known once the engine starts. */
    private record Services(
        TransactionBinding transactions,
        InstantSource clock,
        Map<String, PayloadCodec<?>> codecByFeed
    ) {}

    private record Document<E>(FeedPublication<E> publication, FeedFormat<E> format) {}

    @SuppressWarnings("ArrayRecordComponent")
    private record Encoded(String feed, UUID id, @Nullable String key, String contentType, byte[] payload) {}

    private final Map<String, FeedPublication<?>> publications = new ConcurrentHashMap<>();
    private final Map<String, Document<?>> documents = new ConcurrentHashMap<>();
    private final Set<Class<?>> publishers = ConcurrentHashMap.newKeySet();
    private final BooleanSupplier running;
    private final Consumer<String> wakeRelay;
    private final Supplier<@Nullable Varde> engine;

    private final Set<String> appendedTo = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean wakeScheduled = new AtomicBoolean();

    private volatile @Nullable Services services;
    private volatile @Nullable FeedLogStore store;

    /**
     * @param wakeRelay polls the relay feed of this name now, if it is healthy
     * @param engine    the engine these feeds belong to, once it starts
     */
    FeedLogs(BooleanSupplier running, Consumer<String> wakeRelay, Supplier<@Nullable Varde> engine) {
        this.running = running;
        this.wakeRelay = wakeRelay;
        this.engine = engine;
    }

    <E> void register(FeedPublication<E> publication) {
        for (String path : publication.documents().keySet()) {
            Document<?> other = documents.get(path);
            if (other != null) {
                throw new IllegalArgumentException("Published feeds '" + other.publication().name() + "' and '"
                    + publication.name() + "' are both served at " + path);
            }
        }
        if (publications.putIfAbsent(publication.name(), publication) != null) {
            throw new IllegalArgumentException("Duplicate published feed name: '" + publication.name() + "'");
        }
        publication.documents().forEach((path, format) -> documents.put(path, new Document<>(publication, format)));
    }

    /** Returns an implementation of {@code feed}. One without a {@link FeedPublication} fails here or, before the start, there. */
    <F extends PublishedFeed<?>> F publisher(Class<F> feed) {
        F publisher = FeedPublisher.implement(this, feed);
        if (services != null) {
            requirePublished(feed);
        }
        publishers.add(feed);
        return publisher;
    }

    private String requirePublished(Class<?> feed) {
        String name = FeedPublication.resolveName(feed);
        if (!publications.containsKey(name)) {
            throw new IllegalArgumentException("'" + name + "' isn't published by this application: add a FeedPublication of "
                + feed.getSimpleName() + " (published: " + publications.keySet().stream().sorted().toList() + ")");
        }
        return name;
    }

    /** Resolves codecs, failing the start if an event type has none or an appended feed isn't published. */
    void attach(PayloadCodecs codecs, TransactionBinding transactions, InstantSource clock) {
        publishers.forEach(this::requirePublished);
        Map<String, PayloadCodec<?>> codecByFeed = new LinkedHashMap<>();
        for (FeedPublication<?> publication : publications.values()) {
            PayloadCodec<?> codec = codecs.codecFor(publication.eventType());
            if (codec == null) {
                throw new IllegalStateException("No payload codec for " + publication.eventType().type().getTypeName()
                    + ", the events of published feed '" + publication.name() + "'; register one with Varde.builder(...).codecs(...)");
            }
            codecByFeed.put(publication.name(), codec);
        }
        this.services = new Services(transactions, clock, Map.copyOf(codecByFeed));
    }

    void start(FeedLogStore created) {
        created.ensureLogs(publications.keySet().stream().sorted().toList(), services().clock().instant());
        this.store = created;
    }

    /** Test support: forgets every published event and registers the published feeds again. */
    void resetForTests() {
        FeedLogStore s = store();
        s.deleteAllForTests();
        appendedTo.clear();
        s.ensureLogs(publications.keySet().stream().sorted().toList(), services().clock().instant());
    }

    FeedLogStore store() {
        FeedLogStore s = store;
        if (s == null) {
            throw new IllegalStateException("VardeFeeds has not been started");
        }
        return s;
    }

    private Services services() {
        Services s = services;
        if (s == null) {
            throw new IllegalStateException("VardeFeeds is not attached to a started Varde engine");
        }
        return s;
    }

    void number(String feed, int wanted) {
        store().number(feed, wanted, services().clock().instant());
    }

    // -------------------------------------------------------------------------
    // Appending
    // -------------------------------------------------------------------------

    /** In the current task's completion, else in the caller's transaction, else at once. */
    void append(Class<?> feed, @Nullable String key, Object event) {
        Task<?> task = currentTask();
        String refusal = TopicScope.stagingRefusal();
        if (refusal != null) {
            throw new IllegalStateException(feed.getSimpleName() + ".append(...) can't be called " + refusal
                + ", with on(connection).append(...)");
        }
        if (task != null) {
            stage(task, feed, key, event);
            return;
        }
        Encoded encoded = encode(feed, key, event);
        Optional<TransactionBinding.ActiveTransaction> active = services().transactions().current();
        if (active.isPresent()) {
            Connection conn = active.get().connection().orElseThrow(
                () -> new VardeException("Active transaction is not bound to Varde's DataSource"));
            try {
                insert(conn, encoded);
            } finally {
                active.get().release(conn);
            }
            active.get().afterCommit(() -> wakeSoon(encoded.feed()));
            return;
        }
        store().append(encoded.feed(), encoded.id(), encoded.key(), encoded.contentType(), encoded.payload(),
            services().clock().instant());
        wakeSoon(encoded.feed());
    }

    /** The current task, unless another engine runs it: its completion may be in another database. */
    @SuppressWarnings("ReferenceEquality") // the same engine, not an equal one
    private @Nullable Task<?> currentTask() {
        Varde owner = TopicScope.currentOwner();
        return owner == null || owner == engine.get() ? TopicScope.current() : null;
    }

    void stage(Task<?> task, Class<?> feed, @Nullable String key, Object event) {
        Encoded encoded = encode(feed, key, event);
        task.onCommit(conn -> {
            store().append(conn, encoded.feed(), encoded.id(), encoded.key(), encoded.contentType(), encoded.payload(),
                services().clock().instant());
            wakeSoon(encoded.feed());
        });
    }

    void appendOn(Connection conn, Class<?> feed, @Nullable String key, Object event) {
        Encoded encoded = encode(feed, key, event);
        insert(conn, encoded);
        wakeSoon(encoded.feed());
    }

    private void insert(Connection conn, Encoded encoded) {
        try {
            store().append(conn, encoded.feed(), encoded.id(), encoded.key(), encoded.contentType(), encoded.payload(),
                services().clock().instant());
        } catch (SQLException e) {
            throw new VardeException("Failed to append to published feed " + encoded.feed(), e);
        }
    }

    @SuppressWarnings("unchecked")
    private Encoded encode(Class<?> feed, @Nullable String key, Object event) {
        Objects.requireNonNull(event, "event");
        Services started = services();
        String name = requirePublished(feed);
        PayloadCodec<Object> codec = (PayloadCodec<Object>) Objects.requireNonNull(started.codecByFeed().get(name), "codec");
        if (key != null && key.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("An event key can't contain a NUL character, which Postgres can't store");
        }
        store(); // fail now rather than in the task's completion
        return new Encoded(name, UUID.randomUUID(), key, codec.contentType(), codec.encode(event));
    }

    <E> List<FeedEvent<E>> decode(FeedPublication<E> publication, List<FeedLogStore.Row> rows) {
        @SuppressWarnings("unchecked")
        PayloadCodec<E> codec = (PayloadCodec<E>) Objects.requireNonNull(
            services().codecByFeed().get(publication.name()), "codec");
        List<FeedEvent<E>> events = new ArrayList<>(rows.size());
        for (FeedLogStore.Row row : rows) {
            E value;
            try {
                value = codec.decode(row.payload());
            } catch (RuntimeException e) {
                throw new VardeException("Failed to decode event " + row.position() + " of published feed '"
                    + publication.name() + "'", e);
            }
            if (value == null) {
                throw new VardeException("Event " + row.position() + " of published feed '" + publication.name()
                    + "' decoded to null");
            }
            events.add(new FeedEvent<>(publication.name(), row.position(), row.id(), row.key(), value,
                row.contentType(), row.payload(), row.appendedAt(), row.publishedAt()));
        }
        return events;
    }

    /**
     * Polls the feed's sinks shortly, when the append has most likely committed, once for all appends
     * until then. Best effort: a sink that isn't woken, or is woken too early, polls on its interval.
     */
    private void wakeSoon(String feed) {
        FeedPublication<?> publication = publications.get(feed);
        if (publication == null || publication.destinations().isEmpty()) {
            return;
        }
        appendedTo.add(feed);
        if (!wakeScheduled.compareAndSet(false, true)) {
            return;
        }
        Thread.ofVirtual().name("varde-feed-wake").start(() -> {
            try {
                Thread.sleep(WAKE_DELAY);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            wakeScheduled.set(false);
            for (String name : List.copyOf(appendedTo)) {
                appendedTo.remove(name);
                FeedPublication<?> woken = publications.get(name);
                if (woken == null) {
                    continue;
                }
                for (FeedPublication.Destination<?> destination : woken.destinations()) {
                    if (!running.getAsBoolean()) {
                        return;
                    }
                    String relay = FeedPublication.relayName(name, destination.name());
                    try {
                        wakeRelay.accept(relay);
                    } catch (RuntimeException e) {
                        log.debug("Failed to wake feed {}; it polls on its interval", relay, e);
                    }
                }
            }
        });
    }

    // -------------------------------------------------------------------------
    // Serving
    // -------------------------------------------------------------------------

    boolean serves(String path) {
        return documents.containsKey(path);
    }

    Optional<FeedResponse> serve(String path, URI address, @Nullable String ifNoneMatch) {
        Document<?> document = documents.get(path);
        return document == null ? Optional.empty() : Optional.of(render(document, address, ifNoneMatch));
    }

    private <E> FeedResponse render(Document<E> document, URI address, @Nullable String ifNoneMatch) {
        FeedPublication<E> publication = document.publication();
        @Nullable Long before = null;
        @Nullable Long after = null;
        @Nullable Integer requestedLimit = null;
        @Nullable Instant atTime = null;
        String query = address.getRawQuery();
        if (query != null) {
            for (String parameter : query.split("&", -1)) {
                if (parameter.startsWith(BEFORE)) {
                    try {
                        before = Long.parseLong(parameter.substring(BEFORE.length()));
                    } catch (NumberFormatException e) {
                        return badRequest("before must be a number");
                    }
                } else if (parameter.startsWith(AFTER)) {
                    try {
                        after = Long.parseLong(parameter.substring(AFTER.length()));
                    } catch (NumberFormatException e) {
                        return badRequest("after must be a number");
                    }
                } else if (parameter.startsWith(LIMIT)) {
                    try {
                        int parsed = Integer.parseInt(parameter.substring(LIMIT.length()));
                        if (parsed < 0 || parsed > MAX_QUERY_LIMIT) {
                            return badRequest("limit must be between 0 and " + MAX_QUERY_LIMIT);
                        }
                        requestedLimit = parsed;
                    } catch (NumberFormatException e) {
                        return badRequest("limit must be a number");
                    }
                } else if (parameter.startsWith(AT)) {
                    try {
                        String raw = java.net.URLDecoder.decode(parameter.substring(AT.length()), StandardCharsets.UTF_8);
                        atTime = Instant.parse(raw);
                    } catch (IllegalArgumentException | java.time.format.DateTimeParseException e) {
                        return badRequest("at must be an ISO-8601 instant");
                    }
                }
            }
        }
        if (before != null && after != null) {
            return badRequest("before and after cannot both be set");
        }
        int max = requestedLimit != null ? requestedLimit : publication.eventsPerDocument();
        boolean forward = after != null;
        @Nullable Long resolvedAt = null;
        if (atTime != null) {
            number(publication.name(), max);
            resolvedAt = store().positionAt(publication.name(), atTime);
            if (!forward && before == null) {
                after = resolvedAt;
                forward = true;
            }
        } else if (forward || before == null) {
            number(publication.name(), Math.max(1, max));
        }

        FeedLogStore.Window window;
        if (max == 0) {
            window = store().before(publication.name(), Long.MAX_VALUE, 0);
        } else if (forward) {
            window = store().after(publication.name(), Objects.requireNonNull(after), max + 1);
        } else {
            long cursor = before != null ? before : Long.MAX_VALUE;
            window = store().before(publication.name(), cursor, max + 1);
        }

        boolean more = max > 0 && window.rows().size() > max;
        List<FeedEvent<E>> events = max == 0
            ? List.of()
            : decode(publication, more ? window.rows().subList(0, max) : window.rows());
        URI older = (!forward && more) ? olderThan(address, events.getLast().position()) : null;
        Instant updated = events.isEmpty()
            ? window.createdAt()
            : (forward ? events.getLast().publishedAt() : events.getFirst().publishedAt());
        byte[] body;
        try {
            body = document.format().render(new FeedPage<>(
                publication.name(), events, address, older, updated, window.trimmed(), window.last(), more, resolvedAt));
        } catch (Exception e) {
            throw new VardeException("Failed to write published feed '" + publication.name() + "' as "
                + document.format().contentType(), e);
        }
        String etag = etag(body);
        return matches(ifNoneMatch, etag)
            ? new FeedResponse(304, document.format().contentType(), etag, new byte[0])
            : new FeedResponse(200, document.format().contentType(), etag, body);
    }

    private static FeedResponse badRequest(String message) {
        return new FeedResponse(400, "text/plain;charset=UTF-8", "", message.getBytes(StandardCharsets.UTF_8));
    }

    /** The same address with {@code before} set, keeping its other parameters. */
    private static URI olderThan(URI address, long position) {
        StringBuilder text = new StringBuilder();
        String full = address.toString();
        int end = full.indexOf('#') >= 0 ? full.indexOf('#') : full.length();
        int query = full.indexOf('?');
        text.append(full, 0, query >= 0 ? query : end).append('?');
        if (query >= 0) {
            for (String parameter : full.substring(query + 1, end).split("&", -1)) {
                if (!parameter.isEmpty() && !parameter.startsWith(BEFORE)) {
                    text.append(parameter).append('&');
                }
            }
        }
        return URI.create(text.append(BEFORE).append(position).toString());
    }

    private static String etag(byte[] body) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(body);
            return '"' + HexFormat.of().formatHex(digest, 0, 16) + '"';
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Every JDK has SHA-256", e);
        }
    }

    private static boolean matches(@Nullable String ifNoneMatch, String etag) {
        if (ifNoneMatch == null) {
            return false;
        }
        for (String candidate : ifNoneMatch.split(",", -1)) {
            String tag = candidate.strip();
            if (tag.equals("*") || (tag.startsWith("W/") ? tag.substring(2) : tag).equals(etag)) {
                return true;
            }
        }
        return false;
    }

    // -------------------------------------------------------------------------
    // Retention
    // -------------------------------------------------------------------------

    void deleteOldEvents() {
        for (FeedPublication<?> publication : publications.values()) {
            String feed = publication.name();
            try {
                number(feed, 0); // so that a feed nobody reads grows old too
                Instant cutoff = services().clock().instant().minus(publication.retention());
                for (int i = 0; i < MAX_DELETE_BATCHES && running.getAsBoolean(); i++) {
                    if (store().deleteBefore(feed, cutoff) < FeedLogStore.DELETE_BATCH) {
                        break;
                    }
                }
            } catch (RuntimeException e) {
                if (!running.getAsBoolean()) {
                    return; // interrupted by the feeds stopping
                }
                log.warn("Failed to delete old events of published feed '{}'; trying again later", feed, e);
            }
        }
    }
}
