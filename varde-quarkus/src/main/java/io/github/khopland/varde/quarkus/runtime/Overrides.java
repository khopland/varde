package io.github.khopland.varde.quarkus.runtime;

import java.time.Duration;
import java.util.OptionalDouble;
import java.util.OptionalLong;

import io.github.khopland.varde.DeadLetterAutoRevive;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicHealthPolicy;
import io.github.khopland.varde.TopicOptions;

import org.jspecify.annotations.Nullable;

/** Puts the options that the configuration has over those of the code. */
final class Overrides {
    private Overrides() {}

    /** Over the options of one topic. */
    static TopicOptions apply(VardeConfig.Topic from, TopicOptions base) {
        TopicOptions.Builder to = base.toBuilder()
            .retryPolicy(apply(from.retry(), base.retryPolicy()))
            .retention(apply(from.retention(), base.retention()))
            .deadLetterAutoRevive(apply(from.deadLetterAutoRevive(), base.deadLetterAutoRevive()))
            .healthPolicy(apply(from.health(), base.healthPolicy()));
        fields(from, to);
        return to.build();
    }

    /** Over the engine's defaults. */
    static void defaults(VardeConfig.Topic from, TopicOptions.Builder to) {
        if (isSet(from.retry())) {
            to.retryPolicy(apply(from.retry(), TopicOptions.defaults().retryPolicy()));
        }
        Retention retention = apply(from.retention(), Retention.defaults());
        if (!retention.equals(Retention.defaults())) { // or else it would win over Varde.Builder.defaultRetention
            to.retention(retention);
        }
        if (isSet(from.deadLetterAutoRevive())) {
            to.deadLetterAutoRevive(apply(from.deadLetterAutoRevive(), null));
        }
        if (isSet(from.health())) {
            to.healthPolicy(apply(from.health(), null));
        }
        fields(from, to);
    }

    private static void fields(VardeConfig.Topic from, TopicOptions.Builder to) {
        from.ordering().ifPresent(to::ordering);
        from.laneBlocking().ifPresent(to::laneBlocking);
        from.synchronousCommit().ifPresent(to::synchronousCommit);
        from.concurrency().ifPresent(to::concurrency);
        from.clusterConcurrency().ifPresent(to::clusterConcurrency);
        from.maxConcurrencyPerKey().ifPresent(to::maxConcurrencyPerKey);
        from.batchSize().ifPresent(to::batchSize);
        from.pollInterval().ifPresent(to::pollInterval);
        from.listeningPollInterval().ifPresent(to::listeningPollInterval);
        from.batchDeadline().ifPresent(to::batchDeadline);
        from.executionTimeout().ifPresent(to::executionTimeout);
        from.settingsVersion().ifPresent(to::settingsVersion);
        from.startPaused().ifPresent(to::startPaused);
        from.replaceable().ifPresent(to::replaceable);
        from.aliases().ifPresent(to::aliases);
    }

    static boolean isSet(VardeConfig.Retry from) {
        return from.initialDelay().isPresent() || from.maxDelay().isPresent() || from.multiplier().isPresent()
            || from.jitter().isPresent() || from.maxAttempts().isPresent() || from.budget().isPresent() || from.forever().isPresent();
    }

    static RetryPolicy apply(VardeConfig.Retry from, RetryPolicy base) {
        RetryPolicy policy = base;
        if (from.initialDelay().isPresent() || from.maxDelay().isPresent()) {
            policy = policy.withBackoff(from.initialDelay().orElse(base.initialDelay()), from.maxDelay().orElse(base.maxDelay()));
        }
        if (from.multiplier().isPresent()) {
            policy = policy.withMultiplier(from.multiplier().getAsDouble());
        }
        if (from.jitter().isPresent()) {
            policy = policy.withJitter(from.jitter().getAsDouble());
        }
        if (from.forever().orElse(false)) {
            return policy.forever();
        }
        if (from.budget().isPresent()) {
            return policy.giveUpAfter(from.budget().get());
        }
        return from.maxAttempts().isPresent() ? policy.attempts(from.maxAttempts().getAsInt()) : policy;
    }

    private static Retention apply(VardeConfig.Retention from, Retention base) {
        Retention kept = base;
        kept = from.succeeded().map(kept::withSucceeded).orElse(kept);
        kept = from.filtered().map(kept::withFiltered).orElse(kept);
        kept = from.cancelled().map(kept::withCancelled).orElse(kept);
        kept = from.expired().map(kept::withExpired).orElse(kept);
        kept = from.discarded().map(kept::withDiscarded).orElse(kept);
        return from.deadLetters().map(kept::withDeadLetters).orElse(kept);
    }

    private static boolean isSet(VardeConfig.AutoRevive from) {
        return from.enabled().isPresent() || from.after().isPresent() || from.maxRevives().isPresent() || from.forever().isPresent();
    }

    private static @Nullable DeadLetterAutoRevive apply(VardeConfig.AutoRevive from, @Nullable DeadLetterAutoRevive base) {
        if (!isSet(from)) {
            return base;
        }
        if (!from.enabled().orElse(true)) {
            return null;
        }
        boolean forever = from.forever().orElse(false);
        if (forever && from.maxRevives().isPresent()) {
            throw new IllegalArgumentException("dead-letter-auto-revive can't have both forever=true and max-revives");
        }
        Duration after = from.after().orElse(base != null ? base.after() : null);
        if (after == null) {
            throw new IllegalArgumentException("dead-letter-auto-revive needs an after");
        }
        Integer inherited = base != null ? base.maxRevives() : null;
        return new DeadLetterAutoRevive(after,
            forever ? null : from.maxRevives().isPresent() ? Integer.valueOf(from.maxRevives().getAsInt()) : inherited);
    }

    private static boolean isSet(VardeConfig.TopicHealth from) {
        return from.enabled().isPresent() || from.maxFailureRate().isPresent() || from.maxIdleTime().isPresent()
            || from.failureWindow().isPresent() || from.minSamples().isPresent() || from.maxQueueSize().isPresent();
    }

    private static @Nullable TopicHealthPolicy apply(VardeConfig.TopicHealth from, @Nullable TopicHealthPolicy base) {
        if (!isSet(from)) {
            return base;
        }
        if (!from.enabled().orElse(true)) {
            return null;
        }
        return new TopicHealthPolicy(
            boxed(from.maxFailureRate(), base != null ? base.maxFailureRate() : null),
            from.maxIdleTime().orElse(base != null ? base.maxIdleTime() : null),
            from.failureWindow().orElse(base != null ? base.failureWindow() : TopicHealthPolicy.DEFAULT_FAILURE_WINDOW),
            from.minSamples().orElse(base != null ? base.minSamples() : TopicHealthPolicy.DEFAULT_MIN_SAMPLES),
            boxed(from.maxQueueSize(), base != null ? base.maxQueueSize() : null));
    }

    private static @Nullable Double boxed(OptionalDouble value, @Nullable Double other) {
        return value.isPresent() ? Double.valueOf(value.getAsDouble()) : other;
    }

    private static @Nullable Long boxed(OptionalLong value, @Nullable Long other) {
        return value.isPresent() ? Long.valueOf(value.getAsLong()) : other;
    }
}
