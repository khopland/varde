package io.github.khopland.varde;

import java.util.Map;

import org.jspecify.annotations.Nullable;

/**
 * How a batch's members ended, handed to its {@code onComplete} task ({@link Task#batchSummary()}). Every member that
 * was added to the batch is counted exactly once: {@code total == succeeded + deadLettered + cancelled + filtered +
 * expired}.
 *
 * @param batchId      the batch
 * @param name         the name given to {@link Batches#create(String)}
 * @param total        members added to the batch, follow-ups included
 * @param succeeded    members that succeeded
 * @param deadLettered members that ended as dead letters (and were not revived into the batch before it completed)
 * @param cancelled    members that were cancelled or replaced
 * @param filtered     members a handler filtered out
 * @param expired      members whose TTL ran out before they ran
 */
public record BatchSummary(
    long batchId,
    String name,
    int total,
    int succeeded,
    int deadLettered,
    int cancelled,
    int filtered,
    int expired
) {
    /** System-metadata key prefix of the summary on an {@code onComplete} task. */
    static final String META_PREFIX = "batch_summary.";

    /** True when every member succeeded. */
    public boolean allSucceeded() {
        return succeeded == total;
    }

    /** The summary carried in an {@code onComplete} task's system metadata, or {@code null} if it has none. */
    public static @Nullable BatchSummary fromSystemMeta(Map<String, String> systemMeta) {
        String id = systemMeta.get(META_PREFIX + "id");
        if (id == null) {
            return null;
        }
        try {
            return new BatchSummary(
                Long.parseLong(id),
                systemMeta.getOrDefault(META_PREFIX + "name", ""),
                count(systemMeta, "total"),
                count(systemMeta, "succeeded"),
                count(systemMeta, "dead_lettered"),
                count(systemMeta, "cancelled"),
                count(systemMeta, "filtered"),
                count(systemMeta, "expired")
            );
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static int count(Map<String, String> systemMeta, String key) {
        String raw = systemMeta.get(META_PREFIX + key);
        return raw != null ? Integer.parseInt(raw) : 0;
    }
}
