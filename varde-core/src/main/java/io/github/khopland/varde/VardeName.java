package io.github.khopland.varde;

import io.github.khopland.varde.extension.SpecResolver;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Declares an explicit persisted name for a Varde topic, feed, workflow, signal, or published
 * workflow state class.
 *
 * <p>When omitted, {@link SpecResolver} derives a deterministic kebab-case name from the class
 * name (stripping conventional suffixes such as {@code Handler}, {@code Topic}, {@code Feed}, or
 * {@code Workflow}). Adding {@code @VardeName} pins the persisted name so renaming the Java class
 * never changes the database identifier.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target({ElementType.TYPE, ElementType.METHOD})
public @interface VardeName {

    /** Explicit persisted name (for example {@code "order-fulfillment"} or {@code "orders.v1"}). */
    String value();
}
