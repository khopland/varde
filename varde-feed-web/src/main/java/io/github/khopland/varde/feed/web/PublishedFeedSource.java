package io.github.khopland.varde.feed.web;

import java.io.IOException;
import java.net.URI;
import java.time.Instant;
import java.util.List;

import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.ReverseCursorSource;
import io.github.khopland.varde.feed.source.TimeSeekable;
import io.github.khopland.varde.feed.web.SequenceJsonFormat.Document;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.json.JsonMapper;

/**
 * A published feed of another application that uses Varde, served with {@link SequenceJsonFormat}. The cursor is the
 * position of the last event read.
 *
 * @param <E> event type
 */
@Experimental
public final class PublishedFeedSource<E> implements ReverseCursorSource<PublishedEntry<E>, Long>, Bounded<PublishedEntry<E>, Long>,
    TimeSeekable<Long>, Lag<Long> {

    /** A published feed refuses to give more events at once. */
    private static final int MOST = 1_000;

    private final URI endpoint;
    private final Http http;
    private final JsonMapper mapper;
    private final JavaType type;

    private PublishedFeedSource(URI endpoint, Http http, JsonMapper mapper, JavaType type) {
        this.endpoint = endpoint;
        this.http = http;
        this.mapper = mapper;
        this.type = type;
    }

    public static <E> PublishedFeedSource<E> of(String endpoint, Class<E> eventType, HttpOption... http) {
        JsonMapper mapper = JsonMapper.shared();
        return new PublishedFeedSource<>(URI.create(endpoint), new Http(http), mapper,
            mapper.getTypeFactory().constructParametricType(Document.class, eventType));
    }

    /** This source reading the events with this mapper rather than Jackson's shared one. */
    public PublishedFeedSource<E> mapper(JsonMapper mapper) {
        return new PublishedFeedSource<>(endpoint, http, mapper, type);
    }

    @Override
    public String description() {
        return "Published feed " + Http.safe(endpoint);
    }

    @Override
    public void close() {
        http.close();
    }

    @Override
    public CursorCodec<Long> cursors() {
        return CursorCodec.number();
    }

    @Override
    public Long beginning(String partition) throws Exception {
        return fetch("", 0).trimmed();
    }

    @Override
    public Long latest(String partition) throws Exception {
        return fetch("", 0).last();
    }

    @Override
    public Long at(String partition, Instant time) throws Exception {
        Long position = fetch("&at=" + time, 0).atPosition();
        if (position == null) {
            throw new IOException(description() + " doesn't tell the position at a time");
        }
        return position;
    }

    @Override
    public long behind(String partition, Long cursor) throws Exception {
        return Math.max(0, latest(partition) - cursor);
    }

    @Override
    public Long after(String partition, PublishedEntry<E> entry) {
        return entry.position();
    }

    @Override
    public Page<PublishedEntry<E>, Long> read(String partition, Long cursor, int max) throws Exception {
        Document<E> document = fetch("&after=" + cursor, max);
        if (cursor < document.trimmed()) {
            throw new IllegalStateException("Events " + (cursor + 1) + " to " + document.trimmed() + " of " + description()
                + " were deleted by its retention before they were read here. Reset to the beginning to go on with the oldest left");
        }
        List<PublishedEntry<E>> events = document.events();
        return events.isEmpty() ? Page.empty(cursor) : Page.of(events, events.getLast().position(), document.more());
    }

    @Override
    public Page<PublishedEntry<E>, Long> readBackward(String partition, Long cursor, @Nullable Long stopAfter, int max) throws Exception {
        Document<E> document = fetch("&before=" + (cursor + 1), max);
        long floor = Math.max(document.trimmed(), stopAfter != null ? stopAfter : 0);
        List<PublishedEntry<E>> events = document.events().stream().takeWhile(event -> event.position() > floor).toList();
        long next = events.isEmpty() ? floor : Math.max(floor, events.getLast().position() - 1);
        return Page.of(events, next, document.more() && next > floor);
    }

    private Document<E> fetch(String query, int max) throws Exception {
        String address = endpoint + (endpoint.toString().contains("?") ? "&" : "?") + "limit=";
        return http.page(size -> URI.create(address + size + query), Math.min(max, MOST),
            response -> mapper.readValue(http.body(response, http.maxSize, 200), type));
    }
}
