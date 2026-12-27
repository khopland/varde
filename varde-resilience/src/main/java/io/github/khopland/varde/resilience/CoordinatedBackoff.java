package io.github.khopland.varde.resilience;

import java.sql.Array;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.stream.Collectors;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.engine.ExtensionJdbc;
import io.github.khopland.varde.extension.BatchInterceptor;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.TaskInterceptor;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Shares downstream rate-limit / {@code 429 Retry-After} backoff signals across all nodes in the cluster via Postgres
 * ({@code varde.claim_backoff}) so every node pauses claiming together instead of burning retries.
 *
 * <pre>{@code
 * CoordinatedBackoff backoff = CoordinatedBackoff.builder()
 *     .topics(StripeChargeHandler.class, StripeRefundHandler.class)
 *     .sharedScope("stripe-api")
 *     .retryAfter(ex -> ex instanceof RateLimitedException r ? r.retryAfter() : null)
 *     .build();
 * }</pre>
 *
 * <p>On the claim hot path, {@link ClaimGate#beforeClaim} only performs a single volatile read (zero SQL queries).
 * A lightweight background virtual thread polls {@code varde.claim_backoff} every {@link Builder#syncInterval}
 * (default 1 s) so backoff signals propagate across nodes within a second.
 */
public final class CoordinatedBackoff implements TopicExtension {

    private static final Logger log = LoggerFactory.getLogger(CoordinatedBackoff.class);
    private static final String UPSERT_SQL = ExtensionJdbc.loadSqlResource(CoordinatedBackoff.class, "sql/backoff_upsert.sql");
    private static final String POLL_SQL = ExtensionJdbc.loadSqlResource(CoordinatedBackoff.class, "sql/backoff_poll.sql");

    /** Called when a scope enters or extends a cluster-wide backoff window. */
    @FunctionalInterface
    public interface BackoffListener {
        void onBackoff(String scopeKey, Instant pausedUntil, @Nullable String reason);
    }

    private final String name;
    private final BiPredicate<String, TopicOptions> appliesTo;
    private final @Nullable String sharedScope;
    private final Function<Throwable, @Nullable Duration> retryAfterExtractor;
    private final Duration minBackoff;
    private final Duration maxBackoff;
    private final Duration syncInterval;
    private final Duration resumeJitter;
    private final boolean uncountedRetry;
    private final @Nullable BackoffListener listener;

    private final Map<String, ScopeState> scopes = new ConcurrentHashMap<>();
    private final AtomicBoolean running = new AtomicBoolean();
    private volatile @Nullable ExtensionContext context;
    private volatile InstantSource clock = InstantSource.system();
    private volatile Set<String> activeScopes = Set.of();
    private volatile @Nullable Thread poller;
    private volatile boolean pollFailing;

    private CoordinatedBackoff(Builder builder) {
        this.name = builder.nameOrDefault();
        this.appliesTo = builder.appliesTo;
        this.sharedScope = builder.sharedScope;
        this.retryAfterExtractor = Objects.requireNonNull(builder.retryAfterExtractor, "retryAfter extractor is required");
        this.minBackoff = builder.minBackoff;
        this.maxBackoff = builder.maxBackoff;
        this.syncInterval = builder.syncInterval;
        this.resumeJitter = builder.resumeJitter;
        this.uncountedRetry = builder.uncountedRetry;
        this.listener = builder.listener;
    }

    public static Builder builder() {
        return new Builder();
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public boolean appliesTo(String topic, TopicOptions options) {
        return appliesTo.test(topic, options);
    }

    /** Whether {@code topic} is currently paused by a coordinated backoff signal. */
    public boolean isPaused(String topic) {
        ScopeState state = scopes.get(scopeFor(topic));
        if (state == null) {
            return false;
        }
        Instant until = state.pausedUntil.get();
        return until != null && until.isAfter(clock.instant());
    }

    /** When the current backoff window for {@code topic} ends, or {@code null} if not paused. */
    public @Nullable Instant pausedUntil(String topic) {
        ScopeState state = scopes.get(scopeFor(topic));
        if (state == null) {
            return null;
        }
        Instant until = state.pausedUntil.get();
        return until != null && until.isAfter(clock.instant()) ? until : null;
    }

    /** Manually broadcasts a backoff signal for {@code topic} across the cluster. */
    public void signalBackoff(String topic, Duration delay, @Nullable String reason) {
        recordBackoff(scopeFor(topic), clamp(delay), reason);
    }

    @Override
    public void onStart(ExtensionContext context) {
        this.context = context;
        this.clock = context.clock();
        Set<String> matchedTopics = context.workerTopics().entrySet().stream()
            .filter(e -> appliesTo(e.getKey(), e.getValue()))
            .map(Map.Entry::getKey)
            .collect(Collectors.toUnmodifiableSet());
        this.activeScopes = matchedTopics.stream()
            .map(this::scopeFor)
            .collect(Collectors.toUnmodifiableSet());
        for (String scope : activeScopes) {
            scopes.computeIfAbsent(scope, _ -> new ScopeState());
        }
        if (!activeScopes.isEmpty() && running.compareAndSet(false, true)) {
            poller = Thread.ofVirtual().name("varde-backoff-" + name).start(this::pollLoop);
        }
    }

    @Override
    public void onClose() {
        running.set(false);
        Thread t = poller;
        if (t != null) {
            t.interrupt();
        }
    }

    @Override
    public ClaimGate claimGate(String topic, TopicOptions options) {
        String scope = scopeFor(topic);
        ScopeState state = scopes.computeIfAbsent(scope, _ -> new ScopeState());
        return maxTasks -> {
            Instant until = state.pausedUntil.get();
            if (until == null) {
                return ClaimGate.ClaimPermit.allow(maxTasks);
            }
            Instant now = clock.instant();
            if (!until.isAfter(now)) {
                return ClaimGate.ClaimPermit.allow(maxTasks);
            }
            Duration left = Duration.between(now, until);
            Duration jitter = resumeJitter.isZero()
                ? Duration.ZERO
                : Duration.ofMillis(ThreadLocalRandom.current().nextLong(resumeJitter.toMillis() + 1));
            return ClaimGate.ClaimPermit.defer(left.plus(jitter));
        };
    }

    @Override
    public TaskInterceptor taskInterceptor(String topic, TopicOptions options) {
        String scope = scopeFor(topic);
        return (task, next) -> {
            try {
                Decision decision = next.proceed();
                Duration extracted = extractFromDecision(decision);
                if (extracted != null) {
                    Duration clamped = clamp(extracted);
                    Throwable cause = causeOf(decision);
                    recordBackoff(scope, clamped, reasonOf(cause));
                    if (uncountedRetry && decision instanceof Decision.Retry && cause != null) {
                        return Decision.retryUncounted(clamped, cause);
                    }
                }
                return decision;
            } catch (Exception e) {
                Throwable cause = HandlerFailure.cause(e, List.of(task), options);
                if (cause != null) {
                    Duration extracted = extractDelay(cause);
                    if (extracted != null) {
                        Duration clamped = clamp(extracted);
                        recordBackoff(scope, clamped, reasonOf(cause));
                        if (uncountedRetry) {
                            return Decision.retryUncounted(clamped, cause);
                        }
                    }
                }
                throw e;
            }
        };
    }

    @Override
    public BatchInterceptor batchInterceptor(String topic, TopicOptions options) {
        String scope = scopeFor(topic);
        return (tasks, next) -> {
            try {
                Map<Long, Decision> decisions = next.proceed();
                Duration longest = null;
                Throwable longestCause = null;
                for (Decision d : decisions.values()) {
                    Duration extracted = extractFromDecision(d);
                    if (extracted != null && (longest == null || extracted.compareTo(longest) > 0)) {
                        longest = extracted;
                        longestCause = causeOf(d);
                    }
                }
                if (longest != null) {
                    Duration clamped = clamp(longest);
                    recordBackoff(scope, clamped, reasonOf(longestCause));
                    if (uncountedRetry) {
                        Map<Long, Decision> rewritten = new LinkedHashMap<>(decisions.size());
                        for (Map.Entry<Long, Decision> entry : decisions.entrySet()) {
                            Throwable c = causeOf(entry.getValue());
                            if (entry.getValue() instanceof Decision.Retry && c != null && extractDelay(c) != null) {
                                rewritten.put(entry.getKey(), Decision.retryUncounted(clamped, c));
                            } else {
                                rewritten.put(entry.getKey(), entry.getValue());
                            }
                        }
                        return rewritten;
                    }
                }
                return decisions;
            } catch (Exception e) {
                Throwable cause = HandlerFailure.cause(e, tasks, options);
                if (cause != null) {
                    Duration extracted = extractDelay(cause);
                    if (extracted != null) {
                        Duration clamped = clamp(extracted);
                        recordBackoff(scope, clamped, reasonOf(cause));
                        if (uncountedRetry) {
                            Decision d = Decision.retryUncounted(clamped, cause);
                            Map<Long, Decision> rewritten = new LinkedHashMap<>(tasks.size());
                            for (Task<?> t : tasks) {
                                rewritten.put(t.id(), d);
                            }
                            return rewritten;
                        }
                    }
                }
                throw e;
            }
        };
    }

    @Override
    public Map<String, String> diagnostics() {
        Instant now = clock.instant();
        Map<String, String> out = new LinkedHashMap<>();
        activeScopes.stream().sorted().forEach(scope -> {
            ScopeState state = scopes.get(scope);
            Instant until = state != null ? state.pausedUntil.get() : null;
            if (state != null && until != null && until.isAfter(now)) {
                long secs = Math.max(1, Duration.between(now, until).toSeconds());
                String why = state.reason;
                out.put(scope, "PAUSED (" + secs + "s left" + (why != null ? ": " + why : "") + ")");
            } else {
                out.put(scope, "ACTIVE");
            }
        });
        return out;
    }

    /** Forces one synchronous poll from Postgres (useful in tests). */
    void pollOnce() {
        ExtensionContext ctx = context;
        if (ctx == null || activeScopes.isEmpty()) {
            return;
        }
        String[] keys = activeScopes.toArray(String[]::new);
        Instant now = clock.instant();
        try {
            Map<String, BackoffRow> remote = ExtensionJdbc.inAutoCommit(ctx.dataSource(), conn -> {
                Map<String, BackoffRow> found = new LinkedHashMap<>();
                Array arr = conn.createArrayOf("text", keys);
                try (PreparedStatement ps = conn.prepareStatement(POLL_SQL)) {
                    ps.setArray(1, arr);
                    ps.setTimestamp(2, Timestamp.from(now));
                    try (ResultSet rs = ps.executeQuery()) {
                        while (rs.next()) {
                            found.put(rs.getString(1), new BackoffRow(rs.getTimestamp(2).toInstant(), rs.getString(3)));
                        }
                    }
                } finally {
                    arr.free();
                }
                return found;
            });
            for (Map.Entry<String, BackoffRow> entry : remote.entrySet()) {
                ScopeState state = scopes.computeIfAbsent(entry.getKey(), _ -> new ScopeState());
                updateLocal(entry.getKey(), state, entry.getValue().pausedUntil(), entry.getValue().reason());
            }
            if (pollFailing) {
                pollFailing = false;
                log.info("CoordinatedBackoff '{}' reconnected to Postgres", name);
            }
        } catch (SQLException e) {
            if (!pollFailing) {
                pollFailing = true;
                log.warn("CoordinatedBackoff '{}' failed to poll varde.claim_backoff: {}", name, e.toString());
            }
        }
    }

    private void pollLoop() {
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            pollOnce();
            try {
                Thread.sleep(syncInterval);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    private void recordBackoff(String scopeKey, Duration delay, @Nullable String reason) {
        Instant now = clock.instant();
        Instant until = now.plus(delay);
        ScopeState state = scopes.computeIfAbsent(scopeKey, _ -> new ScopeState());
        boolean extended = updateLocal(scopeKey, state, until, reason);
        ExtensionContext ctx = context;
        if (ctx != null && extended) {
            try {
                ExtensionJdbc.inAutoCommit(ctx.dataSource(), conn -> {
                    try (PreparedStatement ps = conn.prepareStatement(UPSERT_SQL)) {
                        ps.setString(1, scopeKey);
                        ps.setTimestamp(2, Timestamp.from(until));
                        ps.setString(3, reason);
                        ps.setLong(4, ctx.nodeId());
                        ps.setTimestamp(5, Timestamp.from(now));
                        try (ResultSet rs = ps.executeQuery()) {
                            if (rs.next()) {
                                Instant effective = rs.getTimestamp(1).toInstant();
                                updateLocal(scopeKey, state, effective, reason);
                            }
                        }
                    }
                    return null;
                });
            } catch (SQLException e) {
                log.warn("CoordinatedBackoff '{}' failed to publish backoff for '{}': {}", name, scopeKey, e.toString());
            }
        }
    }

    private boolean updateLocal(String scopeKey, ScopeState state, Instant until, @Nullable String reason) {
        while (true) {
            Instant current = state.pausedUntil.get();
            if (current != null && !until.isAfter(current)) {
                return false;
            }
            if (state.pausedUntil.compareAndSet(current, until)) {
                state.reason = reason;
                BackoffListener cb = listener;
                if (cb != null) {
                    try {
                        cb.onBackoff(scopeKey, until, reason);
                    } catch (RuntimeException e) {
                        log.warn("CoordinatedBackoff '{}' listener failed: {}", name, e.toString());
                    }
                }
                return true;
            }
        }
    }

    private String scopeFor(String topic) {
        return sharedScope != null ? sharedScope : topic;
    }

    private @Nullable Duration extractFromDecision(Decision decision) {
        Throwable cause = causeOf(decision);
        return cause != null ? extractDelay(cause) : null;
    }

    private static @Nullable Throwable causeOf(Decision decision) {
        return switch (decision) {
            case Decision.Retry r -> r.cause();
            case Decision.DeadLetter d -> d.cause();
            default -> null;
        };
    }

    private @Nullable Duration extractDelay(Throwable cause) {
        for (Throwable t = cause; t != null; t = t.getCause()) {
            Duration d = retryAfterExtractor.apply(t);
            if (d != null) {
                return d;
            }
        }
        return null;
    }

    private Duration clamp(Duration delay) {
        if (delay.compareTo(minBackoff) < 0) {
            return minBackoff;
        }
        if (delay.compareTo(maxBackoff) > 0) {
            return maxBackoff;
        }
        return delay;
    }

    private static @Nullable String reasonOf(@Nullable Throwable cause) {
        if (cause == null) {
            return null;
        }
        String msg = cause.getMessage();
        String text = cause.getClass().getSimpleName() + (msg != null ? ": " + msg : "");
        return text.length() <= 200 ? text : text.substring(0, 200);
    }

    private record BackoffRow(Instant pausedUntil, @Nullable String reason) {}

    private static final class ScopeState {
        final AtomicReference<@Nullable Instant> pausedUntil = new AtomicReference<>();
        volatile @Nullable String reason;
    }

    public static final class Builder extends ExtensionBuilder<Builder> {
        private @Nullable String sharedScope;
        private @Nullable Function<Throwable, @Nullable Duration> retryAfterExtractor;
        private Duration minBackoff = Duration.ofSeconds(1);
        private Duration maxBackoff = Duration.ofMinutes(15);
        private Duration syncInterval = Duration.ofSeconds(1);
        private Duration resumeJitter = Duration.ofSeconds(1);
        private boolean uncountedRetry = true;
        private @Nullable BackoffListener listener;

        private Builder() {
            super("coordinated-backoff");
        }

        @Override
        Builder self() {
            return this;
        }

        /** Shares one backoff scope across all matching topics (for example {@code "stripe-api"}). */
        public Builder sharedScope(String scopeKey) {
            if (Objects.requireNonNull(scopeKey, "scopeKey").isBlank()) {
                throw new IllegalArgumentException("scopeKey must not be blank");
            }
            this.sharedScope = scopeKey;
            return this;
        }

        /**
         * Extracts a backoff duration (for example from an HTTP 429 {@code Retry-After} exception), or returns
         * {@code null} when the exception is not a downstream rate-limit signal.
         */
        public Builder retryAfter(Function<Throwable, @Nullable Duration> extractor) {
            this.retryAfterExtractor = Objects.requireNonNull(extractor, "extractor");
            return this;
        }

        /** Lower bound on applied backoff duration (default 1 s). */
        public Builder minBackoff(Duration minBackoff) {
            this.minBackoff = positive(minBackoff, "minBackoff");
            return this;
        }

        /** Upper bound on applied backoff duration (default 15 min). */
        public Builder maxBackoff(Duration maxBackoff) {
            this.maxBackoff = positive(maxBackoff, "maxBackoff");
            return this;
        }

        /** How often each node polls {@code varde.claim_backoff} for signals from peer nodes (default 1 s). */
        public Builder syncInterval(Duration syncInterval) {
            this.syncInterval = positive(syncInterval, "syncInterval");
            return this;
        }

        /** Random jitter added when resuming after backoff expires so nodes do not thunder-herd (default 1 s). */
        public Builder resumeJitter(Duration resumeJitter) {
            if (Objects.requireNonNull(resumeJitter, "resumeJitter").isNegative()) {
                throw new IllegalArgumentException("resumeJitter must not be negative");
            }
            this.resumeJitter = resumeJitter;
            return this;
        }

        /**
         * When {@code true} (default), tasks that trigger a backoff signal are retried uncounted so they do not
         * consume retry attempts during a downstream 429 burst. A task that its handler gives up on with
         * {@link Decision#deadLetter(Throwable)} still becomes a dead letter.
         */
        public Builder uncountedRetry(boolean uncountedRetry) {
            this.uncountedRetry = uncountedRetry;
            return this;
        }

        /** Optional listener notified when a backoff window is entered or extended. */
        public Builder onBackoff(BackoffListener listener) {
            this.listener = Objects.requireNonNull(listener, "listener");
            return this;
        }

        public CoordinatedBackoff build() {
            if (retryAfterExtractor == null) {
                throw new IllegalStateException("retryAfter extractor is required");
            }
            if (maxBackoff.compareTo(minBackoff) < 0) {
                throw new IllegalArgumentException("maxBackoff must be >= minBackoff");
            }
            return new CoordinatedBackoff(this);
        }
    }
}
