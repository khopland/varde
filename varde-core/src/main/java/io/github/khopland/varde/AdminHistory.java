package io.github.khopland.varde;

import java.util.List;
import org.jspecify.annotations.Nullable;

/**
 * Who did what by hand, and when: {@link VardeAdmin#history()}. It has every change made through {@link VardeAdmin}, whether
 * the application, an endpoint or the dashboard called it, for as long as {@link Varde.Builder#adminHistoryRetention} says.
 * What Varde does by itself, such as purging what its retention no longer keeps, is not in it.
 *
 * <p>Every list has the latest first. Pass {@code null} as {@code beforeId} for the first page, then the
 * {@link AdminAction#id()} of the last one for the next.
 */
public interface AdminHistory {

    /** What was done to anything. */
    List<AdminAction> latest(@Nullable Long beforeId, int limit);

    /** What was done to a topic and to its tasks, also if it has been deleted. Leaves out its batches. */
    List<AdminAction> ofTopic(String topic, @Nullable Long beforeId, int limit);

    /** What was done to a task. A revived or replayed one goes on as another task, with a history of its own. */
    List<AdminAction> ofTask(long taskId, @Nullable Long beforeId, int limit);
}
