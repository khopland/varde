package io.github.khopland.varde.quarkus.runtime;

import java.time.Duration;
import java.util.NoSuchElementException;
import java.util.Optional;

import io.quarkus.runtime.configuration.DurationConverter;
import io.smallrye.common.expression.Expression;
import org.eclipse.microprofile.config.ConfigProvider;

/** Reads {@code ${property}} and {@code ${property:default}} in annotations. */
final class Placeholders {
    private Placeholders() {}

    static String resolve(String value) {
        if (!value.contains("${")) {
            return value.strip();
        }
        return Expression.compile(value, Expression.Flag.LENIENT_SYNTAX, Expression.Flag.NO_TRIM).evaluate((context, out) -> {
            Optional<String> found = ConfigProvider.getConfig().getOptionalValue(context.getKey(), String.class);
            if (found.isPresent()) {
                out.append(found.get());
            } else if (context.hasDefault()) {
                context.expandDefault();
            } else {
                throw new NoSuchElementException("There is no property " + context.getKey());
            }
        }).strip();
    }

    static Duration duration(String value) {
        Duration duration = DurationConverter.parseDuration(value);
        if (duration == null) {
            throw new IllegalArgumentException("'" + value + "' is no duration");
        }
        return duration;
    }
}
