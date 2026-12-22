package io.github.khopland.varde.feed;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.TransactionBinding.ActiveTransaction;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.feed.source.FeedSource;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Published feeds at run time: appending to them, waking their sinks, serving documents, and retention. */
final class FeedLogs {

    private static final Logger logger = LoggerFactory.getLogger(FeedLogs.class);
    /** Before the name of a published feed in its own row, which no feed's name can begin with. */
    private static final String OWN_ROW = "~";
    private static final Duration WAKE_DELAY = Duration.ofMillis(100);
    private static final int MAX_DELETE_BATCHES = 200;
    private static final int MAX_QUERY_LIMIT = 1_000;

    private record Document<E>(Log<E> log, FeedFormat<E> format) {}

    private record Started(Varde engine, FeedStore store) {}

    /** A published feed: its codec from when the engine starts, and its row of {@code varde.feed} from when the feeds do. */
    final class Log<E> {
        final FeedPublication<E> publication;
        private volatile @Nullable PayloadCodec<E> codec;
        private volatile long id;

        Log(FeedPublication<E> publication) {
            this.publication = publication;
        }

        @SuppressWarnings("unchecked") // the codec of E
        void attach(ExtensionContext attached) {
            codec = (PayloadCodec<E>) attached.codecs().codecFor(publication.eventType());
            if (codec == null) {
                throw new IllegalStateException("No payload codec for " + publication.eventType().type().getTypeName()
                    + ", the events of published feed '" + publication.name() + "'; register one with Varde.builder(...).codecs(...)");
            }
        }

        private PayloadCodec<E> codec() {
            return Objects.requireNonNull(codec, "codec");
        }

        /** Events after a position, up to another; see {@link FeedStore#events}. */
        FeedStore.Events events(long after, long upto, int limit, boolean newestFirst, int number) {
            return started().store().events(id, after, upto, limit, newestFirst, number);
        }

        /** The position before the first event published at or after {@code time}. */
        long positionAt(Instant time) {
            events(0, 0, 0, false, FeedStore.NUMBER_ALL);
            return started().store().positionAt(id, time);
        }

        long behind(long position) {
            return started().store().eventsBehind(id, position);
        }

        List<FeedEvent<E>> decode(List<FeedStore.Event> rows) {
            List<FeedEvent<E>> events = new ArrayList<>(rows.size());
            for (FeedStore.Event row : rows) {
                try {
                    E value = Objects.requireNonNull(codec().decode(row.payload()), "decoded to null");
                    events.add(new FeedEvent<>(publication.name(), row.position(), row.id(), row.key(), value,
                        row.contentType(), row.payload(), row.appendedAt(), row.publishedAt()));
                } catch (RuntimeException e) {
                    throw new VardeException(
                        "Failed to decode event " + row.position() + " of published feed '" + publication.name() + "'", e);
                }
            }
            return events;
        }
    }

    private final Map<String, Log<?>> logs = new ConcurrentHashMap<>();
    private final Map<String, Document<?>> documents = new ConcurrentHashMap<>();
    private final Set<Class<?>> publishers = ConcurrentHashMap.newKeySet();
    /** The published feeds appended to since their sinks were last woken. */
    private final Set<Log<?>> appendedTo = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean waking = new AtomicBoolean();
    private volatile @Nullable ExtensionContext context;
    private volatile @Nullable Started started;

    <E> Log<E> register(FeedPublication<E> publication) {
        Log<E> added = new Log<>(publication);
        for (String path : publication.documents().keySet()) {
            Document<?> other = documents.get(path);
            if (other != null) {
                throw new IllegalArgumentException("Published feeds '" + other.log().publication.name() + "' and '"
                    + publication.name() + "' are both served at " + path);
            }
        }
        if (logs.putIfAbsent(publication.name(), added) != null) {
            throw new IllegalArgumentException("Duplicate published feed name: '" + publication.name() + "'");
        }
        publication.documents().forEach((path, format) -> documents.put(path, new Document<>(added, format)));
        return added;
    }

    /** Returns an implementation of {@code feed}. One without a {@link FeedPublication} fails here or, before the start, there. */
    <F extends PublishedFeed<?>> F publisher(Class<F> feed) {
        F publisher = FeedPublisher.implement(this, feed);
        if (context != null) {
            published(feed);
        }
        publishers.add(feed);
        return publisher;
    }

    private Log<?> published(Class<?> feed) {
        String name = FeedPublication.resolveName(feed);
        Log<?> published = logs.get(name);
        if (published == null) {
            throw new IllegalArgumentException("'" + name + "' isn't published by this application: add a FeedPublication of "
                + feed.getSimpleName() + " (published: " + new TreeSet<>(logs.keySet()) + ")");
        }
        return published;
    }

    /** Resolves codecs, failing the start if an event type has none or an appended feed isn't published. */
    void attach(ExtensionContext attached) {
        publishers.forEach(this::published);
        logs.values().forEach(log -> log.attach(attached));
        context = attached;
    }

    /** Called again after the tables were emptied in a test. */
    void start(FeedStore store, Varde engine) {
        store.create(logs.keySet().stream().map(name -> FeedStore.Start.feed(OWN_ROW + name, false)).toList());
        logs.forEach((name, log) -> log.id = Objects.requireNonNull(store.row(OWN_ROW + name, "")).id());
        appendedTo.clear();
        started = new Started(engine, store);
    }

    private Started started() {
        Started s = started;
        if (s == null) {
            throw new IllegalStateException("VardeFeeds has not been started");
        }
        return s;
    }

    // -------------------------------------------------------------------------
    // Appending
    // -------------------------------------------------------------------------

    /** In a given transaction or a task's completion, else the current task's, else in the caller's transaction, else at once. */
    void append(@Nullable Connection connection, @Nullable Task<?> given, Class<?> feed, List<@Nullable String> keys, List<?> events) {
        String refusal = connection == null && given == null ? TopicScope.stagingRefusal() : null;
        if (refusal != null) {
            throw new IllegalStateException(feed.getSimpleName() + ".append(...) can't be called " + refusal
                + ", with on(connection).append(...)");
        }
        if (keys.stream().anyMatch(key -> key != null && key.indexOf('\0') >= 0)) {
            throw new IllegalArgumentException("An event key can't contain a NUL character, which Postgres can't store");
        }
        @SuppressWarnings("unchecked") // the interface's events, of which it takes no others
        Log<Object> to = (Log<Object>) published(feed);
        PayloadCodec<Object> codec = to.codec();
        List<byte[]> payloads = events.stream().map(event -> codec.encode(Objects.requireNonNull(event, "event"))).toList();
        FeedStore store = started().store();
        Consumer<@Nullable Connection> append = conn -> store.append(conn, to.id, codec.contentType(), keys, payloads);
        Task<?> task = connection != null || given != null ? given : currentTask();
        ActiveTransaction active = connection != null || task != null ? null
            : Objects.requireNonNull(context).transactionBinding().current().orElse(null);
        if (task != null) {
            task.onCommit(conn -> {
                append.accept(conn);
                wake(to, false);
            });
        } else if (active == null) {
            append.accept(connection);
            wake(to, connection == null);
        } else {
            Connection conn = active.connection().orElseThrow(
                () -> new VardeException("Active transaction is not bound to Varde's DataSource"));
            try {
                append.accept(conn);
            } finally {
                active.release(conn);
            }
            active.afterCommit(() -> wake(to, true));
        }
    }

    /** The current task, unless another engine runs it: its completion may be in another database. */
    @SuppressWarnings("ReferenceEquality") // the same engine, not an equal one
    private @Nullable Task<?> currentTask() {
        Varde owner = TopicScope.currentOwner();
        Started s = started;
        return owner == null || (s != null && owner == s.engine()) ? TopicScope.current() : null;
    }

    /**
     * Polls the feed's sinks: at once if the append has committed, or else shortly, when it most likely has. After that, all
     * appends of the next moments get one poll. Best effort: a sink that isn't woken, or is too early, polls on its interval.
     */
    private void wake(Log<?> appended, boolean committed) {
        if (appended.publication.sinks().isEmpty()) {
            return;
        }
        appendedTo.add(appended);
        if (waking.compareAndSet(false, true)) {
            Thread.ofVirtual().name("varde-feed-wake").start(() -> {
                try {
                    if (!committed) {
                        Thread.sleep(WAKE_DELAY);
                    }
                    while (!appendedTo.isEmpty()) {
                        for (Log<?> woken : List.copyOf(appendedTo)) {
                            appendedTo.remove(woken);
                            for (String sink : woken.publication.sinks().keySet()) {
                                started().engine().push(TaskDraft.builderInternal(Feed.topicName(FeedPublication.relayName(
                                    woken.publication.name(), sink)), Feed.POLL_PAYLOAD, FeedSource.SINGLE).coalesce().build());
                            }
                        }
                        Thread.sleep(WAKE_DELAY);
                    }
                } catch (InterruptedException | RuntimeException e) {
                    appendedTo.clear();
                    logger.debug("Failed to wake the sinks of published feeds; they poll on their interval", e);
                }
                waking.set(false);
                appendedTo.stream().findAny().ifPresent(late -> wake(late, false)); // appended to since the loop ended
            });
        }
    }

    // -------------------------------------------------------------------------
    // Serving
    // -------------------------------------------------------------------------

    boolean serves(String path) {
        return documents.containsKey(path);
    }

    Optional<FeedResponse> serve(String path, URI address, @Nullable String ifNoneMatch) {
        Document<?> document = documents.get(path);
        return document == null ? Optional.empty() : Optional.of(respond(document, address, ifNoneMatch));
    }

    /** What a request asks for: {@code ?before=} or {@code ?after=} a position, {@code ?at=} a time, {@code ?limit=}. */
    private record Query(@Nullable Long before, @Nullable Long after, @Nullable Instant at, @Nullable Long limit) {

        static Query of(URI address) {
            Map<String, String> given = new HashMap<>();
            for (String parameter : Objects.requireNonNullElse(address.getRawQuery(), "").split("&", -1)) {
                int equals = parameter.indexOf('=');
                if (equals > 0) {
                    given.put(parameter.substring(0, equals), parameter.substring(equals + 1));
                }
            }
            Query query = new Query(value(given, "before", "a number", Long::valueOf), value(given, "after", "a number", Long::valueOf),
                value(given, "at", "an ISO-8601 instant", text -> Instant.parse(URLDecoder.decode(text, StandardCharsets.UTF_8))),
                value(given, "limit", "a number", Long::valueOf));
            if (query.before != null && query.after != null) {
                throw new IllegalArgumentException("before and after cannot both be set");
            }
            if (query.limit != null && (query.limit < 0 || query.limit > MAX_QUERY_LIMIT)) {
                throw new IllegalArgumentException("limit must be between 0 and " + MAX_QUERY_LIMIT);
            }
            return query;
        }

        private static <T> @Nullable T value(Map<String, String> given, String name, String what, Function<String, T> parse) {
            String text = given.get(name);
            try {
                return text != null ? parse.apply(text) : null;
            } catch (RuntimeException e) {
                throw new IllegalArgumentException(name + " must be " + what, e);
            }
        }
    }

    private <E> FeedResponse respond(Document<E> document, URI address, @Nullable String ifNoneMatch) {
        Query query;
        try {
            query = Query.of(address);
        } catch (IllegalArgumentException e) {
            return new FeedResponse(400, "text/plain;charset=UTF-8", "",
                Objects.toString(e.getMessage()).getBytes(StandardCharsets.UTF_8));
        }
        String type = document.format().contentType();
        byte[] body;
        try {
            body = document.format().render(page(document.log(), address, query));
        } catch (VardeException e) {
            throw e;
        } catch (Exception e) {
            throw new VardeException("Failed to write published feed '" + document.log().publication.name() + "' as " + type, e);
        }
        String etag = etag(body);
        boolean unchanged = ifNoneMatch != null && Arrays.stream(ifNoneMatch.split(",", -1)).map(String::strip)
            .anyMatch(tag -> tag.equals("*") || tag.equals(etag) || tag.equals("W/" + etag));
        return new FeedResponse(unchanged ? 304 : 200, type, etag, unchanged ? new byte[0] : body);
    }

    private <E> FeedPage<E> page(Log<E> log, URI address, Query query) {
        int max = query.limit() != null ? query.limit().intValue() : log.publication.eventsPerDocument();
        Long at = query.at() != null ? log.positionAt(query.at()) : null;
        Long after = query.after() != null || query.before() != null ? query.after() : at;
        FeedStore.Events read = log.events(after != null ? after : 0,
            query.before() != null ? query.before() - 1 : Long.MAX_VALUE, max == 0 ? 0 : max + 1, after == null,
            query.before() != null ? 0 : after != null ? max + 1 : FeedStore.NUMBER_ALL);
        boolean more = max > 0 && read.rows().size() > max;
        List<FeedEvent<E>> events = log.decode(more ? read.rows().subList(0, max) : read.rows());
        URI older = after == null && more ? olderThan(address, events.getLast().position()) : null;
        Instant updated = events.isEmpty() ? read.createdAt()
            : (after != null ? events.getLast() : events.getFirst()).publishedAt();
        return new FeedPage<>(log.publication.name(), events, address, older, updated, read.trimmed(), read.last(), more, at);
    }

    /** The same address with {@code before} set, keeping its other parameters. */
    private static URI olderThan(URI address, long position) {
        String[] parts = address.toString().split("#", 2)[0].split("\\?", 2);
        String kept = parts.length < 2 ? "" : Arrays.stream(parts[1].split("&", -1))
            .filter(parameter -> !parameter.isEmpty() && !parameter.startsWith("before=")).map(parameter -> parameter + "&")
            .collect(Collectors.joining());
        return URI.create(parts[0] + "?" + kept + "before=" + position);
    }

    private static String etag(byte[] body) {
        try {
            return '"' + HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(body), 0, 16) + '"';
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Every JDK has SHA-256", e);
        }
    }

    // -------------------------------------------------------------------------
    // Retention
    // -------------------------------------------------------------------------

    /** Stops early when the thread is interrupted, as it is when the feeds stop. */
    void deleteOldEvents() {
        for (Log<?> log : logs.values()) {
            try {
                log.events(0, 0, 0, false, FeedStore.NUMBER_ALL); // so that a feed nobody reads grows old too
                long deleted = FeedStore.BATCH;
                for (int i = 0; i < MAX_DELETE_BATCHES && deleted == FeedStore.BATCH && !Thread.currentThread().isInterrupted(); i++) {
                    deleted = started().store().trimEvents(log.id, log.publication.retention());
                }
            } catch (RuntimeException e) {
                if (!Thread.currentThread().isInterrupted()) {
                    logger.warn("Failed to delete old events of published feed '{}'; trying again later", log.publication.name(), e);
                }
            }
        }
    }
}
