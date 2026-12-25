package io.github.khopland.varde.resilience;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeAdmin.RateLimitOverride;
import io.github.khopland.varde.extension.ClaimGate.ClaimPermit;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** The limits that operators set in the database, read again every so often by whichever worker is about to claim. */
final class RateOverrides {

    private static final Logger log = LoggerFactory.getLogger(RateOverrides.class);
    private static final Duration MIN_DEFER = Duration.ofMillis(1);

    private final String limit;
    private final Duration every;
    private final VardeAdmin admin;
    private final InstantSource clock;
    /** Told what the overrides are now, and to have them returned by {@link #get} from then on. */
    private final Consumer<Runnable> onChange;
    private final ReentrantLock lock = new ReentrantLock();
    private volatile Map<String, Rate> current = Map.of();
    private volatile Instant next = Instant.MIN;
    /** Guarded by lock. Rows that make no sense, so that each is reported once and not every time. */
    private Set<RateLimitOverride> skipped = Set.of();

    RateOverrides(String limit, Duration every, VardeAdmin admin, InstantSource clock, Consumer<Runnable> onChange) {
        this.limit = limit;
        this.every = every;
        this.admin = admin;
        this.clock = clock;
        this.onChange = onChange;
    }

    @Nullable Rate get(String name) {
        return current.get(name);
    }

    int size() {
        return current.size();
    }

    void refreshIfDue() {
        if (isDue() && lock.tryLock()) {
            try {
                if (isDue()) { // another worker may have done it meanwhile
                    load();
                }
            } finally {
                lock.unlock();
            }
        }
    }

    void refresh() {
        lock.lock();
        try {
            load();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Wakes a deferred worker no later than the overrides are due: one that is set meanwhile then applies on time, also when
     * the old rate made the worker wait far longer for its next token.
     */
    ClaimPermit untilDue(ClaimPermit permit) {
        if (!(permit instanceof ClaimPermit.Defer(Duration delay))) {
            return permit;
        }
        Duration left = Duration.between(clock.instant(), next);
        return left.compareTo(delay) >= 0 ? permit : ClaimPermit.defer(left.compareTo(MIN_DEFER) < 0 ? MIN_DEFER : left);
    }

    private boolean isDue() {
        Instant now = clock.instant();
        // Also when the clock was set back
        return !now.isBefore(next) || Duration.between(now, next).compareTo(every) > 0;
    }

    private void load() {
        try {
            Map<String, Rate> loaded = new HashMap<>();
            Set<RateLimitOverride> malformed = new HashSet<>();
            for (RateLimitOverride row : admin.cluster().rateLimits()) {
                try {
                    loaded.put(row.topic(), Rate.of(row.permits(), row.per(), row.burst()));
                } catch (RuntimeException e) { // one bad row must not keep the other topics on their old limits
                    malformed.add(row);
                    if (!skipped.contains(row)) {
                        log.warn("Rate limit '{}' ignores the malformed limit set for '{}': {}", limit, row.topic(), e.toString());
                    }
                }
            }
            skipped = malformed;
            if (!loaded.equals(current)) {
                onChange.accept(() -> current = Map.copyOf(loaded));
                log.info("Rate limit '{}' found {} limit(s) set in the database", limit, loaded.size());
            }
        } catch (RuntimeException e) {
            log.warn("Rate limit '{}' could not read the limits set in the database: {}", limit, e.toString());
        } finally {
            next = clock.instant().plus(every);
        }
    }
}
