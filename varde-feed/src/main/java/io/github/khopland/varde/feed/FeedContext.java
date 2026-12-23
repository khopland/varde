package io.github.khopland.varde.feed;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Objects;

import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.KeyTopicSpec;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeException;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * What {@link FeedHandler#onEntry(Object, FeedContext)} and {@link FeedHandler#onPage(List, FeedContext)} write with.
 * Tasks pushed here and SQL on {@link #connection()} commit together with the feed's new position, or, for an
 * {@link io.github.khopland.varde.feed.source.AckSource}, before the deliveries are acknowledged.
 */
@Experimental
public final class FeedContext {

    private final String partition;
    private final FeedTx tx;

    FeedContext(String partition, FeedTx tx) {
        this.partition = partition;
        this.tx = tx;
    }

    /** The partition, or the lane of an acknowledged feed, that is being read. */
    public String partition() {
        return partition;
    }

    /**
     * The connection whose transaction moves the feed. It is taken from the pool on the first call, so a handler that
     * only pushes tasks holds none while it runs. Do not commit, roll back or close it.
     */
    public Connection connection() {
        try {
            return tx.forHandler();
        } catch (SQLException e) {
            throw new VardeException("Failed to open a connection for a feed", e);
        }
    }

    /** Pushes a task with {@link Insertion#APPEND}. */
    public <T> void push(Class<? extends TopicSpec<T>> topic, String identifier, @Nullable T payload) {
        add(TaskDraft.of(topic, identifier, payload));
    }

    /** Pushes a task without a payload with {@link Insertion#APPEND}. */
    public void push(Class<? extends KeyTopicSpec> topic, String identifier) {
        add(TaskDraft.of(topic, identifier));
    }

    /** Pushes a task with {@link Insertion#REPLACE}. */
    public <T> void replace(Class<? extends TopicSpec<T>> topic, String identifier, @Nullable T payload) {
        add(TaskDraft.builder(topic, identifier).payload(payload).replace().build());
    }

    /** Pushes a task without a payload with {@link Insertion#REPLACE}. */
    public void replace(Class<? extends KeyTopicSpec> topic, String identifier) {
        add(TaskDraft.builder(topic, identifier).replace().build());
    }

    /** Pushes a task with {@link Insertion#COALESCE}. */
    public <T> void coalesce(Class<? extends TopicSpec<T>> topic, String identifier, @Nullable T payload) {
        add(TaskDraft.builder(topic, identifier).payload(payload).coalesce().build());
    }

    /** Pushes a task without a payload with {@link Insertion#COALESCE}. */
    public void coalesce(Class<? extends KeyTopicSpec> topic, String identifier) {
        add(TaskDraft.builder(topic, identifier).coalesce().build());
    }

    /** Pushes a task with any option, from {@link TaskDraft#builder}. */
    public void add(TaskDraft<?> draft) {
        tx.add(Objects.requireNonNull(draft, "draft"));
    }
}
