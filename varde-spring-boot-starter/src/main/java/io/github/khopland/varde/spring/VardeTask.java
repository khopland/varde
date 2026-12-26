package io.github.khopland.varde.spring;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeName;

import org.springframework.aot.hint.annotation.Reflective;

/**
 * Makes a method of a Spring bean the handler of a topic, for handlers that need no more than a method.
 *
 * <p>The topic can be declared directly by name — paired with a {@link TopicRef} constant for type-safe pushing — or via
 * a {@link TopicSpec} interface:
 *
 * {@snippet :
 * @Service
 * class Emails {
 *     static final TopicRef<Signup> WELCOME = TopicRef.of("welcome-email", Signup.class);
 *
 *     @VardeTask(name = "welcome-email", ordering = Ordering.SINGULAR, concurrency = 4, maxAttempts = 5)
 *     void sendWelcome(Signup signup) { ... }
 * }
 *
 * varde.push(Emails.WELCOME, signup.userId(), signup);
 * }
 *
 * <p>The method may take the payload, the {@link Task}, both or neither, in any order. It returns nothing, which
 * succeeds, or a {@link Decision}. An exception it throws fails the attempt, which is retried as the topic's options say.
 * A call goes through the bean's proxy, so {@code @Transactional} and other advice on the method apply.
 *
 * <p>Inline options override {@code varde.defaults.*} and are themselves overridden by {@code varde.topics.<name>.*}.
 * For full options in code, batches or pipelines, write a {@link TopicHandler} or {@code Pipeline} bean instead.
 */
@Documented
@Reflective
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface VardeTask {

    /** Marker sentinel meaning no {@link TopicSpec} class was supplied. */
    interface NoSpec extends TopicSpec<Void> {}

    /**
     * The {@link TopicSpec} interface whose tasks the method handles. Optional when {@link #name()} or
     * {@link VardeName} is set on the method.
     */
    Class<? extends TopicSpec<?>> value() default NoSpec.class;

    /**
     * Explicit persisted topic name (supports {@code ${...}} Spring placeholders). Mutually exclusive with
     * {@link #value()}. Never derived silently from the Java method name.
     */
    String name() default "";

    /** Ordering mode (unset inherits {@code varde.defaults.ordering} / {@link Ordering#FIFO}). */
    Ordering[] ordering() default {};

    /** Lane blocking policy for {@link Ordering#SINGULAR} topics (unset inherits default). */
    LaneBlocking[] laneBlocking() default {};

    /** Per-node concurrency ({@code -1} inherits default). */
    int concurrency() default -1;

    /** Cluster-wide concurrency limit ({@code -1} inherits default). */
    int clusterConcurrency() default -1;

    /** Maximum tasks per claim batch ({@code -1} inherits default). */
    int batchSize() default -1;

    /** Maximum concurrency per fairness key for {@link Ordering#FAIR} topics ({@code -1} inherits default). */
    int maxConcurrencyPerKey() default -1;

    /** Maximum attempts ({@link RetryPolicy#attempts(int)}; {@code -1} inherits default). */
    int maxAttempts() default -1;

    /** Whether the {@code replace()} / {@code cancelPending()} index is enabled (unset inherits default). */
    boolean[] replaceable() default {};

    /** Hard per-execution timeout, e.g. {@code "2m"} or {@code "30s"} (supports {@code ${...}}). */
    String executionTimeout() default "";

    /** Stored settings version for safe rolling upgrades ({@code -1} inherits default). */
    int settingsVersion() default -1;
}
