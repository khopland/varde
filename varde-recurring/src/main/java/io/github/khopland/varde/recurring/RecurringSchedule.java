package io.github.khopland.varde.recurring;

import java.time.Duration;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.TypeRef;

import org.jspecify.annotations.Nullable;

/**
 * Definition of a recurring task schedule (cron or fixed-rate) targeting a {@link TopicRef}.
 *
 * @param <T> payload type
 */
public final class RecurringSchedule<T> {

    private final String name;
    private final String topicName;
    private final TypeRef<T> payloadType;
    private final String identifier;
    private final @Nullable T payload;
    private final Map<String, String> headers;
    private final @Nullable CronExpression cron;
    private final @Nullable Duration interval;
    private final ZoneId zone;

    RecurringSchedule(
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
        this.name = name;
        this.topicName = topicName;
        this.payloadType = payloadType;
        this.identifier = identifier;
        this.payload = payload;
        this.headers = Map.copyOf(headers);
        this.cron = cron;
        this.interval = interval;
        this.zone = zone;
    }

    public String name() {
        return name;
    }

    public String topicName() {
        return topicName;
    }

    public TypeRef<T> payloadType() {
        return payloadType;
    }

    public String identifier() {
        return identifier;
    }

    public @Nullable T payload() {
        return payload;
    }

    public Map<String, String> headers() {
        return headers;
    }

    public @Nullable CronExpression cron() {
        return cron;
    }

    public @Nullable Duration interval() {
        return interval;
    }

    public ZoneId zone() {
        return zone;
    }

    public RecurringSchedule<T> withHeaders(Map<String, String> headers) {
        return new RecurringSchedule<>(name, topicName, payloadType, identifier, payload, headers, cron, interval, zone);
    }

    public static <T> RecurringSchedule<T> fixedRate(
        String name,
        TopicRef<T> topic,
        String identifier,
        @Nullable T payload,
        Duration interval
    ) {
        Objects.requireNonNull(topic, "topic");
        return new RecurringSchedule<>(
            name, topic.name(), topic.payloadType(), identifier, payload, Map.of(), null, interval, ZoneOffset.UTC);
    }

    public static RecurringSchedule<Void> fixedRate(
        String name,
        TopicRef<Void> topic,
        String identifier,
        Duration interval
    ) {
        return fixedRate(name, topic, identifier, null, interval);
    }

    public static <T> RecurringSchedule<T> cron(
        String name,
        TopicRef<T> topic,
        String identifier,
        @Nullable T payload,
        String cronExpression,
        ZoneId zone
    ) {
        Objects.requireNonNull(topic, "topic");
        return new RecurringSchedule<>(
            name, topic.name(), topic.payloadType(), identifier, payload, Map.of(),
            CronExpression.parse(cronExpression), null, zone);
    }

    public static RecurringSchedule<Void> cron(
        String name,
        TopicRef<Void> topic,
        String identifier,
        String cronExpression,
        ZoneId zone
    ) {
        return cron(name, topic, identifier, null, cronExpression, zone);
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) {
            return true;
        }
        return o instanceof RecurringSchedule<?> other
            && name.equals(other.name)
            && topicName.equals(other.topicName)
            && payloadType.equals(other.payloadType)
            && identifier.equals(other.identifier)
            && Objects.equals(payload, other.payload)
            && headers.equals(other.headers)
            && Objects.equals(cron, other.cron)
            && Objects.equals(interval, other.interval)
            && zone.equals(other.zone);
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, topicName, payloadType, identifier, payload, headers, cron, interval, zone);
    }

    @Override
    public String toString() {
        return "RecurringSchedule["
            + "name=" + name
            + ", topicName=" + topicName
            + ", payloadType=" + payloadType
            + ", identifier=" + identifier
            + ", payload=" + (payload == null ? "null" : "...")
            + ", headers=" + headers.keySet()
            + ", cron=" + cron
            + ", interval=" + interval
            + ", zone=" + zone
            + ']';
    }
}
