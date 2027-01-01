package io.github.khopland.varde;

import java.time.Instant;

import org.jspecify.annotations.Nullable;

/** Dead letters of a topic grouped by normalized error signature ({@link TopicAdmin#deadLetterGroups(int)}). */
public record DeadLetterGroup(
    String signature,
    long count,
    Instant oldestDeadAt,
    Instant newestDeadAt,
    long sampleTaskId,
    String sampleIdentifier,
    @Nullable String sampleError
) {}
