package io.github.khopland.varde.recurring;

import java.time.Duration;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.KeyTopicSpec;
import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.TypeRef;

import org.jspecify.annotations.Nullable;

/**
 * Definition of a recurring task schedule (cron or fixed-rate) targeting a {@link TopicSpec}.
 *
 * @param <T> payload type
 */
public record RecurringSchedule<T>(
    String name,
    String topicName,
    TypeRef<T> payloadType,
    String identifier,
    @Nullable T payload,
    Map<String, String> headers,
    @Nullable CronExpression cron,
    @Nullable Duration interval,
    ZoneId zone
) {

    public RecurringSchedule {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(topicName, "topicName");
        Objects.requireNonNull(payloadType, "payloadType");
        Objects.requireNonNull(identifier, "identifier");
        Objects.requireNonNull(headers, "headers");
        Objects.requireNonNull(zone, "zone");
        if (name.isBlank()) {
            throw new IllegalArgumentException("Schedule name must not be blank");
        }
        if (topicName.isBlank()) {
            throw new IllegalArgumentException("Topic name must not be blank");
        }
        if ((cron == null) == (interval == null)) {
            throw new IllegalArgumentException("Exactly one of cron or interval must be set");
        }
        if (interval != null && interval.toMillis() <= 0) {
            throw new IllegalArgumentException("interval must be >= 1 millisecond");
        }
        headers = Map.copyOf(headers);
    }

    public RecurringSchedule<T> withHeaders(Map<String, String> headers) {
        return new RecurringSchedule<>(name, topicName, payloadType, identifier, payload, headers, cron, interval, zone);
    }

    public static <T> RecurringSchedule<T> fixedRate(
        String name,
        Class<? extends TopicSpec<T>> topic,
        String identifier,
        @Nullable T payload,
        Duration interval
    ) {
        SpecResolver.TopicDescriptor<T> desc = SpecResolver.resolveTopic(topic);
        return new RecurringSchedule<>(
            name, desc.name(), desc.payloadType(), identifier, payload, Map.of(), null, interval, ZoneOffset.UTC);
    }

    public static RecurringSchedule<Void> fixedRate(
        String name,
        Class<? extends KeyTopicSpec> topic,
        String identifier,
        Duration interval
    ) {
        return fixedRate(name, topic, identifier, null, interval);
    }

    public static <T> RecurringSchedule<T> cron(
        String name,
        Class<? extends TopicSpec<T>> topic,
        String identifier,
        @Nullable T payload,
        String cronExpression,
        ZoneId zone
    ) {
        SpecResolver.TopicDescriptor<T> desc = SpecResolver.resolveTopic(topic);
        return new RecurringSchedule<>(
            name, desc.name(), desc.payloadType(), identifier, payload, Map.of(),
            CronExpression.parse(cronExpression), null, zone);
    }

    public static RecurringSchedule<Void> cron(
        String name,
        Class<? extends KeyTopicSpec> topic,
        String identifier,
        String cronExpression,
        ZoneId zone
    ) {
        return cron(name, topic, identifier, null, cronExpression, zone);
    }
}
