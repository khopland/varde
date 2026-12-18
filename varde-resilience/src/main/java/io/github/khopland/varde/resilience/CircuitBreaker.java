package io.github.khopland.varde.resilience;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiPredicate;
import java.util.function.Predicate;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.SpecResolver;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.extension.BatchInterceptor;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.TaskInterceptor;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;

/**
 * Stops claiming from a topic while the system its handler calls is failing, then lets one task
 * through to test whether it has recovered.
 *
 * <pre>{@code
 * CircuitBreaker breaker = CircuitBreaker.builder()
 *     .topics(PaymentHandler.class)
 *     .failureThreshold(5)                        // 5 failures in a row open the circuit
 *     .openDuration(Duration.ofSeconds(30))       // stay open this long, then probe with one task
 *     .failureWhen(e -> e instanceof IOException) // only these count; other errors are the task's own fault
 *     .build();
 * Varde.builder(dataSource).extension(breaker)...
 * }</pre>
 *
 * <p>Each topic it applies to has a circuit of its own:
 * <ul>
 *   <li><b>closed</b>: claims run normally. A failure (a retry or dead-letter decision, or a thrown
 *       exception, whose cause matches {@link Builder#failureWhen}) counts; a success resets the count.
 *       When the count reaches {@link Builder#failureThreshold}, the circuit opens.</li>
 *   <li><b>open</b>: workers do not claim (they sleep until the open period ends, without polling
 *       Postgres). Tasks stay queued; nothing is failed or dead-lettered on their behalf.</li>
 *   <li><b>half-open</b>: after {@link Builder#openDuration}, one worker claims one task. If it succeeds
 *       the circuit closes and every worker is woken; if it fails the circuit opens again. A probe that ends
 *       without an outcome (its payload did not decode, or it was released on a pause) is replaced by another.</li>
 * </ul>
 *
 * <p>Tasks already claimed when the circuit opens still run, and their outcomes still count. Decisions
 * that are neither success nor failure (filtered, later, cancelled) leave the circuit as it is. The state
 * is per node, held in memory: each node finds out about an outage on its own.
 *
 * <p>{@link #state(String)} and {@link io.github.khopland.varde.VardeHealth#extensionDiagnostics()} report
 * each circuit; an open circuit never changes the node's health status.
 */
public final class CircuitBreaker implements TopicExtension {

    /** The state of one topic's circuit. */
    public enum State { CLOSED, OPEN, HALF_OPEN }

    /** While a probe runs in half-open state, other workers check back this often. */
    static final Duration PROBE_RECHECK = Duration.ofMillis(200);

    private final String name;
    private final BiPredicate<String, TopicOptions> appliesTo;
    private final int failureThreshold;
    private final Duration openDuration;
    private final Predicate<Throwable> failureWhen;
    private final Map<String, Circuit> circuits = new ConcurrentHashMap<>();
    private volatile InstantSource clock = InstantSource.system();
    private volatile @Nullable ExtensionContext context;

    private CircuitBreaker(Builder builder) {
        this.name = builder.name;
        this.appliesTo = builder.appliesTo;
        this.failureThreshold = builder.failureThreshold;
        this.openDuration = builder.openDuration;
        this.failureWhen = builder.failureWhen;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** The state of {@code topic}'s circuit ({@link State#CLOSED} for a topic it has not seen). */
    public State state(String topic) {
        Circuit circuit = circuits.get(topic);
        return circuit == null ? State.CLOSED : circuit.state();
    }

    /** The state of {@code topic}'s circuit. */
    public State state(Class<? extends TopicSpec<?>> topic) {
        return state(SpecResolver.topicName(Objects.requireNonNull(topic, "topic")));
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public boolean appliesTo(String topic, TopicOptions options) {
        return appliesTo.test(topic, options);
    }

    @Override
    public void onStart(ExtensionContext context) {
        this.context = context;
        this.clock = context.clock();
    }

    @Override
    public void onClose() {
        this.context = null;
    }

    @Override
    public ClaimGate claimGate(String topic, TopicOptions options) {
        Circuit circuit = circuit(topic);
        return new ClaimGate() {
            @Override
            public ClaimPermit beforeClaim(int maxTasks) {
                return circuit.beforeClaim(maxTasks);
            }

            @Override
            public void afterClaim(int allowed, int claimed) {
                circuit.afterClaim(claimed);
            }

            @Override
            public void onBatchFinished(int claimed) {
                circuit.onBatchFinished();
            }
        };
    }

    @Override
    public TaskInterceptor taskInterceptor(String topic, TopicOptions options) {
        Circuit circuit = circuit(topic);
        return (task, next) -> {
            Decision decision;
            try {
                decision = next.proceed();
            } catch (Throwable t) {
                circuit.record(classify(t));
                throw t;
            }
            circuit.record(classify(decision));
            return decision;
        };
    }

    @Override
    public BatchInterceptor batchInterceptor(String topic, TopicOptions options) {
        Circuit circuit = circuit(topic);
        return (batch, next) -> {
            Map<Long, Decision> decisions;
            try {
                // A null result fails the whole batch in the engine, so count it here as the same failure
                decisions = Objects.requireNonNull(next.proceed(), "BatchHandler returned null");
            } catch (Throwable t) {
                circuit.record(classify(t));
                throw t;
            }
            List<Outcome> outcomes = new ArrayList<>(batch.size());
            for (Task<?> task : batch) {
                outcomes.add(classify(decisions.get(task.id())));
            }
            circuit.recordAll(outcomes);
            return decisions;
        };
    }

    @Override
    public Map<String, String> diagnostics() {
        Map<String, String> out = new LinkedHashMap<>();
        Instant now = clock.instant();
        circuits.entrySet().stream()
            .sorted(Map.Entry.comparingByKey())
            .forEach(e -> out.put(e.getKey(), e.getValue().describe(now)));
        return out;
    }

    private Circuit circuit(String topic) {
        return circuits.computeIfAbsent(topic, Circuit::new);
    }

    private Outcome classify(Throwable failure) {
        return failureWhen.test(failure) ? Outcome.FAILURE : Outcome.NEUTRAL;
    }

    private Outcome classify(@Nullable Decision decision) {
        return switch (decision) {
            case null -> Outcome.SUCCESS;
            case Decision.Success _ -> Outcome.SUCCESS;
            case Decision.Retry r -> classify(r.cause());
            case Decision.DeadLetter d -> classify(d.cause());
            case Decision.Filtered _, Decision.Later _, Decision.Cancelled _, Decision.Suspend _ -> Outcome.NEUTRAL;
        };
    }

    private enum Outcome { SUCCESS, FAILURE, NEUTRAL }

    /** One topic's circuit. All state changes happen under its own monitor. */
    private final class Circuit {
        private final String topic;
        private State state = State.CLOSED;
        private int consecutiveFailures;
        private @Nullable Instant openUntil;
        private boolean probeClaimed;

        Circuit(String topic) {
            this.topic = topic;
        }

        synchronized State state() {
            return state;
        }

        synchronized ClaimGate.ClaimPermit beforeClaim(int maxTasks) {
            Instant now = clock.instant();
            if (state == State.OPEN) {
                Instant until = Objects.requireNonNull(openUntil);
                if (now.isBefore(until)) {
                    return ClaimGate.ClaimPermit.defer(Duration.between(now, until));
                }
                state = State.HALF_OPEN;
                probeClaimed = false;
            }
            if (state == State.HALF_OPEN) {
                if (probeClaimed) {
                    return ClaimGate.ClaimPermit.defer(PROBE_RECHECK);
                }
                probeClaimed = true;
                return ClaimGate.ClaimPermit.allow(1);
            }
            return ClaimGate.ClaimPermit.allow(maxTasks);
        }

        synchronized void afterClaim(int claimed) {
            if (state == State.HALF_OPEN && claimed == 0) {
                // Nothing to probe with: let the next claim try again
                probeClaimed = false;
            }
        }

        /**
         * A probe can finish without an outcome: its payload did not decode, its batch context could not be created,
         * or it was released on a pause or drain. Nothing else would give the slot back, and the topic would never
         * claim again.
         */
        void onBatchFinished() {
            synchronized (this) {
                if (state != State.HALF_OPEN || !probeClaimed) {
                    return;
                }
                probeClaimed = false;
            }
            wake();
        }

        void record(Outcome outcome) {
            recordAll(List.of(outcome));
        }

        /** Counts one batch as a unit: workers are woken only if the circuit is closed after the last outcome. */
        void recordAll(List<Outcome> outcomes) {
            boolean closed;
            synchronized (this) {
                boolean wasClosed = state == State.CLOSED;
                outcomes.forEach(this::apply);
                closed = !wasClosed && state == State.CLOSED;
            }
            if (closed) {
                wake();
            }
        }

        /** Caller holds the monitor. */
        private void apply(Outcome outcome) {
            switch (outcome) {
                case SUCCESS -> {
                    consecutiveFailures = 0;
                    if (state != State.CLOSED) {
                        state = State.CLOSED;
                        openUntil = null;
                        probeClaimed = false;
                    }
                }
                case FAILURE -> {
                    consecutiveFailures++;
                    if (state == State.HALF_OPEN || (state == State.CLOSED && consecutiveFailures >= failureThreshold)) {
                        state = State.OPEN;
                        openUntil = clock.instant().plus(openDuration);
                        probeClaimed = false;
                    }
                }
                case NEUTRAL -> {
                    if (state == State.HALF_OPEN) {
                        // The probe told us nothing: probe again with the next task
                        probeClaimed = false;
                    }
                }
            }
        }

        private void wake() {
            ExtensionContext ctx = context;
            if (ctx != null) {
                ctx.wakeTopic(topic);
            }
        }

        synchronized String describe(Instant now) {
            if (state == State.OPEN && openUntil != null) {
                long seconds = Math.max(0, Duration.between(now, openUntil).toSeconds());
                return "OPEN (probe in " + seconds + "s)";
            }
            if (state == State.CLOSED && consecutiveFailures > 0) {
                return "CLOSED (" + consecutiveFailures + "/" + failureThreshold + " failures)";
            }
            return state.name();
        }
    }

    public static final class Builder {
        private String name = "circuit-breaker";
        private BiPredicate<String, TopicOptions> appliesTo = (topic, options) -> true;
        private int failureThreshold = 5;
        private Duration openDuration = Duration.ofSeconds(30);
        private Predicate<Throwable> failureWhen = _ -> true;

        private Builder() {}

        /** Name in logs and diagnostics (default {@code circuit-breaker}); give each instance its own. */
        public Builder name(String name) {
            this.name = Objects.requireNonNull(name, "name");
            return this;
        }

        /** Only these topics get a circuit (default: every topic this node processes). */
        @SafeVarargs
        public final Builder topics(Class<? extends TopicSpec<?>>... topics) {
            Set<String> names = new HashSet<>();
            for (Class<? extends TopicSpec<?>> topic : topics) {
                names.add(SpecResolver.topicName(Objects.requireNonNull(topic, "topic")));
            }
            return appliesTo((topic, options) -> names.contains(topic));
        }

        /** Only these topic names get a circuit (default: every topic this node processes). */
        public Builder topicNames(String... topicNames) {
            Set<String> names = new HashSet<>();
            for (String topic : topicNames) {
                names.add(Objects.requireNonNull(topic, "topic"));
            }
            return appliesTo((topic, options) -> names.contains(topic));
        }

        /** Only topics matching this predicate get a circuit. */
        public Builder appliesTo(BiPredicate<String, TopicOptions> appliesTo) {
            this.appliesTo = Objects.requireNonNull(appliesTo, "appliesTo");
            return this;
        }

        /** Consecutive failures that open the circuit (default 5). */
        public Builder failureThreshold(int failureThreshold) {
            if (failureThreshold < 1) {
                throw new IllegalArgumentException("failureThreshold must be >= 1");
            }
            this.failureThreshold = failureThreshold;
            return this;
        }

        /** How long the circuit stays open before it probes with one task (default 30 s). */
        public Builder openDuration(Duration openDuration) {
            Objects.requireNonNull(openDuration, "openDuration");
            if (openDuration.isNegative() || openDuration.isZero()) {
                throw new IllegalArgumentException("openDuration must be > 0");
            }
            this.openDuration = openDuration;
            return this;
        }

        /**
         * Which failures count toward opening the circuit (default: all). Use it to count only errors
         * that mean the downstream system is unhealthy (timeouts, 5xx), not bad input in one task.
         */
        public Builder failureWhen(Predicate<Throwable> failureWhen) {
            this.failureWhen = Objects.requireNonNull(failureWhen, "failureWhen");
            return this;
        }

        public CircuitBreaker build() {
            return new CircuitBreaker(this);
        }
    }
}
