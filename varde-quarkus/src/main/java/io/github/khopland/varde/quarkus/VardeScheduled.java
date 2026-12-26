package io.github.khopland.varde.quarkus;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

import io.github.khopland.varde.Task;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * Runs a method of a CDI bean on a schedule of {@code varde-recurring}, which must be a dependency: once per firing in the
 * whole cluster, however many nodes run, and again after a failure as a task would be.
 *
 * {@snippet :
 * @VardeScheduled(cron = "0 7 * * 1-5", zone = "Europe/Oslo")
 * void sendDailyDigest() { ... }
 *
 * @VardeScheduled(fixedRate = "15m")
 * void refreshRates() { ... }
 * }
 *
 * <p>Each such method gets a topic {@code scheduled.<name>} of its own, whose options
 * {@code quarkus.varde.topics."scheduled.<name>".*} sets. The method takes nothing or the {@link Task}, and returns nothing
 * or a {@code Decision}. The values may hold {@code ${...}} for a configuration property.
 */
@Documented
@Experimental
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface VardeScheduled {
    /**
     * The schedule's name, which must stay the same across deploys: renaming it starts a new schedule. By default the
     * bean's class and the method, such as {@code report-service.send-daily-digest}.
     */
    String name() default "";

    /**
     * A cron expression of five fields, such as {@code 0 7 * * 1-5} for 07:00 on weekdays. Exactly one of this and
     * {@link #fixedRate()} is set.
     */
    String cron() default "";

    /** The time between firings, such as {@code 15m}, {@code 2h} or {@code PT30S}. */
    String fixedRate() default "";

    /** The time zone of {@link #cron()}. */
    String zone() default "UTC";
}
