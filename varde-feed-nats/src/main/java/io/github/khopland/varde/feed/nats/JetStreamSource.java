package io.github.khopland.varde.feed.nats;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.ReverseCursorSource;
import io.github.khopland.varde.feed.source.TimeSeekable;

import io.nats.client.Connection;
import io.nats.client.JetStreamApiException;
import io.nats.client.api.MessageGetRequest;
import io.nats.client.api.MessageInfo;
import io.nats.client.api.RetentionPolicy;
import io.nats.client.api.StreamInfo;
import io.nats.client.api.StreamInfoOptions;

import org.jspecify.annotations.Nullable;

/**
 * A JetStream stream as a feed: it is read by one node at a time, from a sequence Varde keeps and
 * moves in the commit that pushes what was read.
 *
 * <p>A cursor is the next stream sequence to read, so operators can seek to a sequence, to the end,
 * or to a time, and replay part of the stream. How far a partition is behind is the stream's last
 * sequence less the cursor, shown in the {@code feeds} view and the feed metrics. A source reads
 * one stream and exposes one partition named {@code "0"}.
 *
 * <p>Reads use JetStream message lookups by sequence, so no consumer is kept on the server between
 * reads and no messages are acknowledged. A cursor past the stream's last sequence waits for no
 * messages. Only streams with Limits retention are accepted; a cursor older than the stream's first
 * kept sequence is read from that first kept sequence.
 *
 */
public final class JetStreamSource implements ReverseCursorSource<JetStreamMessage, Long>, Bounded<JetStreamMessage, Long>,
    TimeSeekable<Long>, Lag<Long> {

    static final String PARTITION = "0";

    private final Connection connection;
    private final String stream;
    private final @Nullable String subjectFilter;

    private JetStreamSource(Builder builder) {
        this.connection = builder.connection;
        this.stream = builder.stream;
        this.subjectFilter = builder.subjectFilter;
    }

    /** Starts a source for {@code stream}, giving each {@link JetStreamMessage} as it is. */
    public static Builder builder(Connection connection, String stream) {
        return new Builder(connection, stream);
    }

    /** The stream name. */
    public String stream() {
        return stream;
    }

    /** {@code JetStream stream <name>}. */
    @Override
    public String description() {
        return "JetStream stream " + stream;
    }

    @Override
    public List<String> partitions() throws Exception {
        streamInfo();
        return List.of(PARTITION);
    }

    @Override
    public CursorCodec<Long> cursors() {
        return CursorCodec.number();
    }

    /** The first sequence still kept in the stream. */
    @Override
    public Long beginning(String partition) throws Exception {
        checkPartition(partition);
        return Math.max(1, streamInfo().getStreamState().getFirstSequence());
    }

    /** The sequence after the stream's last message. */
    @Override
    public Long latest(String partition) throws Exception {
        checkPartition(partition);
        return streamInfo().getStreamState().getLastSequence() + 1;
    }

    /** The messages after the cursor: the stream's last sequence plus one, less the cursor, or 0 past it. */
    @Override
    public long behind(String partition, Long cursor) throws Exception {
        return Math.max(0, latest(partition) - cursor);
    }

    /** The first sequence at or after {@code time}, or the sequence after the last message. */
    @Override
    public Long at(String partition, Instant time) throws Exception {
        checkPartition(partition);
        java.time.ZonedDateTime at = java.time.ZonedDateTime.ofInstant(time, java.time.ZoneOffset.UTC);
        MessageGetRequest request = subjectFilter == null
            ? MessageGetRequest.firstForStartTime(at)
            : MessageGetRequest.firstForStartTimeAndSubject(at, subjectFilter);
        MessageInfo info = getMessage(request);
        if (info == null || info.getSeq() < 1) {
            return latest(partition);
        }
        return info.getSeq();
    }

    @Override
    public Long after(String partition, JetStreamMessage entry) {
        checkPartition(partition);
        return entry.sequence() + 1;
    }

    @Override
    public int compare(String partition, Long left, Long right) {
        checkPartition(partition);
        return Long.compare(left, right);
    }

    /**
     * Reads messages at and after the cursor, oldest first. A cursor before the stream's first kept
     * sequence starts at that first kept sequence. Messages deleted from the middle of the stream are
     * skipped. With a {@linkplain Builder#subjectFilter subject filter}, only matching messages are
     * returned and their sequence is still the cursor.
     */
    @Override
    public Page<JetStreamMessage, Long> read(String partition, Long cursor, int max) throws Exception {
        checkPartition(partition);
        if (max < 1) {
            throw new IllegalArgumentException("max must be >= 1, not " + max);
        }
        StreamInfo info = streamInfo();
        long firstKept = Math.max(1, info.getStreamState().getFirstSequence());
        long last = info.getStreamState().getLastSequence();
        long first = Math.max(cursor, firstKept);
        if (first > last) {
            long next = Math.max(cursor, last + 1);
            return next == cursor ? Page.empty(cursor) : Page.last(List.of(), next);
        }
        List<JetStreamMessage> entries = new ArrayList<>(Math.min(max, 16));
        long next = first;
        long seq = first;
        while (seq <= last && entries.size() < max) {
            MessageInfo message = subjectFilter == null ? getMessage(seq) : nextMatching(seq);
            long consumed = seq + 1;
            if (message != null && message.isMessage() && message.getSeq() >= seq && message.getSeq() <= last) {
                entries.add(decode(message));
                next = message.getSeq() + 1;
                consumed = next;
            }
            seq = consumed;
        }
        if (entries.size() < max) {
            next = last + 1;
        }
        boolean more = next <= last;
        if (entries.isEmpty() && !more) {
            return Page.last(List.of(), next);
        }
        return Page.of(entries, next, more);
    }

    @Override
    public Page<JetStreamMessage, Long> readBackward(String partition, Long cursor, @Nullable Long stopAfter, int max) throws Exception {
        checkPartition(partition);
        if (max < 1) {
            throw new IllegalArgumentException("max must be >= 1, not " + max);
        }
        StreamInfo info = streamInfo();
        long firstKept = Math.max(1, info.getStreamState().getFirstSequence());
        long lastKept = info.getStreamState().getLastSequence();
        long floor = Math.max(firstKept, stopAfter == null ? firstKept : stopAfter);
        long end = Math.min(cursor - 1, lastKept);
        if (end < floor) {
            return Page.empty(stopAfter == null ? firstKept : stopAfter);
        }
        List<JetStreamMessage> entries = new ArrayList<>(Math.min(max, 16));
        long next = floor;
        for (long seq = end; seq >= floor && entries.size() < max; seq--) {
            MessageInfo message = subjectFilter == null ? getMessage(seq) : matchingAt(seq);
            if (message == null || !message.isMessage()) {
                continue;
            }
            entries.add(decode(message));
            next = seq;
        }
        boolean more = next > floor;
        if (entries.isEmpty()) {
            return more ? Page.of(List.of(), next, true) : Page.last(List.of(), stopAfter == null ? firstKept : stopAfter);
        }
        return Page.of(entries, next, more);
    }

    private JetStreamMessage decode(MessageInfo info) {
        if (!info.isMessage()) {
            throw new IllegalStateException("JetStream stream " + stream + " gave no message at sequence " + info.getSeq());
        }
        return JetStreamMessage.from(info);
    }

    private @Nullable MessageInfo getMessage(long seq) throws IOException, JetStreamApiException {
        try {
            MessageInfo info = subjectFilter == null
                ? connection.jetStreamManagement().getMessage(stream, seq)
                : connection.jetStreamManagement().getMessage(stream, MessageGetRequest.forSequence(seq));
            if (info == null || !info.isMessage()) {
                return null;
            }
            String subject = info.getSubject();
            if (subjectFilter != null && (subject == null || !subjectMatches(subject))) {
                return null;
            }
            return info;
        } catch (JetStreamApiException e) {
            if (isNotFound(e)) {
                return null;
            }
            throw e;
        }
    }

    /** Next message at or after {@code seq} matching the subject filter, or null. */
    private @Nullable MessageInfo nextMatching(long seq) throws IOException, JetStreamApiException {
        if (subjectFilter == null) {
            return getMessage(seq);
        }
        try {
            MessageInfo info = connection.jetStreamManagement().getNextMessage(stream, seq, subjectFilter);
            return info != null && info.isMessage() ? info : null;
        } catch (JetStreamApiException e) {
            if (isNotFound(e)) {
                return null;
            }
            throw e;
        }
    }

    /** Message at {@code seq} only if it matches the subject filter (or any, when no filter). */
    private @Nullable MessageInfo matchingAt(long seq) throws IOException, JetStreamApiException {
        MessageInfo info = getMessage(seq);
        if (info == null || !info.isMessage()) {
            return null;
        }
        String subject = info.getSubject();
        if (subjectFilter != null && (subject == null || !subjectMatches(subject))) {
            return null;
        }
        return info;
    }

    private boolean subjectMatches(String subject) {
        if (subjectFilter == null) {
            return true;
        }
        // NATS subject wildcards: * one token, > tail.
        String filter = subjectFilter;
        if (!filter.contains("*") && !filter.contains(">")) {
            return filter.equals(subject);
        }
        String[] f = filter.split("\\.", -1);
        String[] s = subject.split("\\.", -1);
        int i = 0;
        for (; i < f.length; i++) {
            String token = f[i];
            if (">".equals(token)) {
                return i == f.length - 1 && i < s.length;
            }
            if (i >= s.length) {
                return false;
            }
            if (!"*".equals(token) && !token.equals(s[i])) {
                return false;
            }
        }
        return i == s.length;
    }

    private @Nullable MessageInfo getMessage(MessageGetRequest request) throws IOException, JetStreamApiException {
        try {
            MessageInfo info = connection.jetStreamManagement().getMessage(stream, request);
            return info != null && info.isMessage() ? info : null;
        } catch (JetStreamApiException e) {
            if (isNotFound(e)) {
                return null;
            }
            throw e;
        }
    }

    private StreamInfo streamInfo() throws IOException, JetStreamApiException {
        StreamInfo info = connection.jetStreamManagement().getStreamInfo(stream, StreamInfoOptions.allSubjects());
        if (info.getConfiguration().getRetentionPolicy() != RetentionPolicy.Limits) {
            throw new IllegalStateException(
                "JetStream stream " + stream + " must use Limits retention; a feed source never acks");
        }
        return info;
    }

    private static boolean isNotFound(JetStreamApiException e) {
        return e.getApiErrorCode() == 10037 || e.getErrorCode() == 404;
    }

    private void checkPartition(String partition) {
        if (!PARTITION.equals(partition)) {
            throw new IllegalArgumentException("JetStream stream " + stream + " has no partition '" + partition + "'");
        }
    }

    @Override
    public String toString() {
        return "JetStreamSource[" + stream + (subjectFilter == null ? "" : ", filter=" + subjectFilter) + "]";
    }

    /** Sets up a {@link JetStreamSource}. */
    public static final class Builder {

        private final Connection connection;
        private final String stream;
        private @Nullable String subjectFilter;

        private Builder(Connection connection, String stream) {
            this.connection = Objects.requireNonNull(connection, "connection");
            this.stream = Objects.requireNonNull(stream, "stream");
        }

        /** Reads only messages whose subject matches this filter (or exact subject). */
        public Builder subjectFilter(String subjectFilter) {
            this.subjectFilter = Objects.requireNonNull(subjectFilter, "subjectFilter");
            return this;
        }

        public JetStreamSource build() {
            return new JetStreamSource(this);
        }
    }
}
