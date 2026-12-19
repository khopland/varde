package io.github.khopland.varde.recurring;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;

import org.jspecify.annotations.Nullable;

/**
 * Snapshot of a registered schedule stored in {@code varde.schedule}, returned by
 * {@link VardeScheduler#list()} and {@link VardeScheduler#find(String)}.
 */
public record ScheduleInfo(
    String name,
    String topicName,
    String identifier,
    @Nullable String cronExpression,
    @Nullable Duration interval,
    ZoneId zone,
    boolean paused,
    Instant nextFireAt,
    @Nullable Instant lastFiredAt,
    Instant updatedAt
) {}
