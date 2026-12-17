package io.github.khopland.varde.extension;

import java.util.Objects;
import java.util.function.Consumer;

import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;

import org.jspecify.annotations.Nullable;

/**
 * Internal/SPI topic descriptor used by companion modules ({@code varde-feed}, {@code varde-flow},
 * {@code varde-crypto}) and the core engine to register topics without a {@link
 * io.github.khopland.varde.TopicSpec} class.
 *
 * @param options    final options, used as they are
 * @param configurer applied on top of the engine's default options in {@code start()}; exclusive with {@code options}
 * @param <T>        payload type
 */
public record InternalTopic<T>(
    String name,
    TypeRef<T> payloadType,
    @Nullable TopicOptions options,
    @Nullable Consumer<TopicOptions.Builder> configurer,
    @Nullable TaskHandler<T> singleHandler,
    @Nullable BatchHandler<T> batchHandler
) {
    public InternalTopic {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(payloadType, "payloadType");
        if (name.isBlank()) {
            throw new IllegalArgumentException("Topic name must not be blank");
        }
        if (options != null && configurer != null) {
            throw new IllegalArgumentException("InternalTopic cannot have both options and a configurer");
        }
        if (singleHandler != null && batchHandler != null) {
            throw new IllegalArgumentException("InternalTopic cannot have both singleHandler and batchHandler");
        }
    }

    public static <T> InternalTopic<T> of(String name, Class<T> payloadClass, TopicOptions options, TaskHandler<T> handler) {
        return of(name, TypeRef.of(payloadClass), options, handler);
    }

    public static <T> InternalTopic<T> of(String name, TypeRef<T> payloadType, TopicOptions options, TaskHandler<T> handler) {
        return new InternalTopic<>(
            name,
            payloadType,
            Objects.requireNonNull(options, "options"),
            null,
            Objects.requireNonNull(handler, "handler"),
            null
        );
    }

    public static <T> InternalTopic<T> batch(String name, TypeRef<T> payloadType, TopicOptions options, BatchHandler<T> handler) {
        return new InternalTopic<>(
            name,
            payloadType,
            Objects.requireNonNull(options, "options"),
            null,
            null,
            Objects.requireNonNull(handler, "handler")
        );
    }

    /** Like {@link #of}, but {@code configurer} starts from the engine's default options. */
    public static <T> InternalTopic<T> configured(
        String name,
        TypeRef<T> payloadType,
        Consumer<TopicOptions.Builder> configurer,
        TaskHandler<T> handler
    ) {
        return new InternalTopic<>(
            name,
            payloadType,
            null,
            Objects.requireNonNull(configurer, "configurer"),
            Objects.requireNonNull(handler, "handler"),
            null
        );
    }

    /** Like {@link #batch}, but {@code configurer} starts from the engine's default options. */
    public static <T> InternalTopic<T> configuredBatch(
        String name,
        TypeRef<T> payloadType,
        Consumer<TopicOptions.Builder> configurer,
        BatchHandler<T> handler
    ) {
        return new InternalTopic<>(
            name,
            payloadType,
            null,
            Objects.requireNonNull(configurer, "configurer"),
            null,
            Objects.requireNonNull(handler, "handler")
        );
    }

    public static <T> InternalTopic<T> producerOnly(String name, TypeRef<T> payloadType, @Nullable TopicOptions options) {
        return new InternalTopic<>(name, payloadType, options, null, null, null);
    }

    public boolean hasWorker() {
        return singleHandler != null || batchHandler != null;
    }

    /** True when this registration declares and owns the topic's persisted settings. */
    public boolean ownsSettings() {
        return options != null || configurer != null;
    }

    public InternalTopic<T> withOptions(TopicOptions updated) {
        return new InternalTopic<>(name, payloadType, updated, null, singleHandler, batchHandler);
    }
}
