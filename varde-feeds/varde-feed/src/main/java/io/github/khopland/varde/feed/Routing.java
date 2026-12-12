package io.github.khopland.varde.feed;

import java.util.List;

import io.github.khopland.varde.TaskDraft;

/**
 * Maps a single feed entry to zero, one, or many {@link TaskDraft}s to enqueue atomically with the
 * cursor advance (or before broker acknowledgement).
 */
@FunctionalInterface
public interface Routing<E> {

    List<TaskDraft<?>> route(E entry) throws Exception;
}
