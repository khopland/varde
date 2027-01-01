package io.github.khopland.varde;

import java.time.Instant;
import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;

/** Outcome counts for one topic over {@code [from, to)}; {@link #counts()} holds every {@link TaskOutcome}. */
public record OutcomeCounts(String topic, Instant from, Instant to, Map<TaskOutcome, Long> counts) {

    public OutcomeCounts {
        EnumMap<TaskOutcome, Long> all = new EnumMap<>(TaskOutcome.class);
        for (TaskOutcome o : TaskOutcome.values()) {
            all.put(o, counts.getOrDefault(o, 0L));
        }
        counts = Collections.unmodifiableMap(all);
    }

    public long count(TaskOutcome outcome) {
        return counts.getOrDefault(outcome, 0L);
    }

    public long total() {
        return counts.values().stream().mapToLong(Long::longValue).sum();
    }
}
