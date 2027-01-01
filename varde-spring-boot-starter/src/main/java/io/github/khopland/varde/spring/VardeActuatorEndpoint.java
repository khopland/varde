package io.github.khopland.varde.spring;

import java.security.Principal;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.ConcurrencyOverride;
import io.github.khopland.varde.SelectorScope;
import io.github.khopland.varde.TaskSelector;
import io.github.khopland.varde.TaskSummary;
import io.github.khopland.varde.TopicAdmin;
import io.github.khopland.varde.TopicInfo;
import io.github.khopland.varde.TopicQueueSnapshot;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.actuate.endpoint.SecurityContext;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.actuate.endpoint.annotation.Selector;
import org.springframework.boot.actuate.endpoint.annotation.WriteOperation;

/**
 * Spring Boot Actuator endpoint ({@code /actuator/varde}) for inspecting and managing Varde topics and
 * the concurrency that is set for them while nodes run.
 */
@Endpoint(id = "varde")
public class VardeActuatorEndpoint {

    /** Optional section contributed to {@link #overview()} by companion modules (UI, schedules). */
    interface ActuatorSection {
        String key();

        @Nullable Object read();
    }

    /** Aggregated queue counts summed across all topic snapshots (computed in memory, no extra SQL). */
    public record QueueTotals(long ready, long active, long scheduled, long suspended, long deadLetters) {}

    /**
     * A task as Actuator shows it, among a topic's dead letters and in the preview of a {@code dry-run}. It leaves out the
     * payload, the headers and the error, which can hold personal data or credentials.
     */
    public record RedactedTask(
        long taskId,
        String state,
        String identifier,
        int claims,
        int failures,
        @Nullable Long parentId,
        @Nullable Long rootId,
        Instant createdAt,
        @Nullable Instant completedAt
    ) {
        static RedactedTask from(TaskSummary summary) {
            return new RedactedTask(
                summary.taskId(),
                summary.state(),
                summary.identifier(),
                summary.claims(),
                summary.failures(),
                summary.parentId(),
                summary.rootId(),
                summary.createdAt(),
                summary.completedAt()
            );
        }
    }

    private final Varde varde;
    private final VardeAdmin admin;
    private final List<ActuatorSection> sections;

    public VardeActuatorEndpoint(Varde varde) {
        this(varde, VardeAdminProperties.DEFAULT_QUERY_TIMEOUT, List.of());
    }

    VardeActuatorEndpoint(Varde varde, Duration queryTimeout, List<ActuatorSection> sections) {
        this.varde = Objects.requireNonNull(varde, "varde");
        this.admin = Objects.requireNonNull(queryTimeout, "queryTimeout").isZero()
            ? varde.admin()
            : varde.admin().withQueryTimeout(queryTimeout);
        this.sections = List.copyOf(sections);
    }

    @ReadOperation
    public Map<String, Object> overview() {
        VardeHealth health = varde.health();
        List<TopicQueueSnapshot> snapshots = admin.cluster().queueSnapshots();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("schema", varde.schema());
        out.put("mode", health.producerOnly() ? "producer-only" : "worker");
        out.put("health", health);
        out.put("totals", sumTotals(snapshots));
        out.put("topics", admin.cluster().topics());
        out.put("nodes", admin.cluster().nodes());
        out.put("snapshots", snapshots);
        out.put("concurrencies", admin.cluster().concurrencies());
        for (ActuatorSection section : sections) {
            Object value = section.read();
            if (value != null) {
                out.put(section.key(), value);
            }
        }
        return out;
    }

    @ReadOperation
    public @Nullable Map<String, Object> topic(@Selector String topic) {
        TopicInfo info = admin.cluster().topics().stream()
            .filter(t -> t.name().equals(topic))
            .findFirst()
            .orElse(null);
        if (info == null) {
            return null;
        }
        TopicAdmin topicAdmin = admin.topic(topic);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("topic", topic);
        out.put("info", info);
        out.put("stats", topicAdmin.stats());
        // Redacted summaries only: never expose raw payloads, headers, or exception text (PII) via Actuator.
        out.put("deadLetters", admin.query(
                SelectorScope.DEAD_LETTER,
                TaskSelector.builder(topic).limit(50).build(),
                true)
            .stream()
            .map(RedactedTask::from)
            .toList());
        out.put("activeTasks", topicAdmin.activeTasks(50));
        topicAdmin.concurrency().ifPresent(concurrency -> out.put("concurrency", concurrency));
        return out;
    }

    @WriteOperation
    public Map<String, Object> action(
        @Selector String topic,
        String action,
        @Nullable Integer limit,
        @Nullable SelectorScope scope,
        @Nullable Integer perNode,
        @Nullable Integer globalMax,
        @Nullable Integer batchSize,
        SecurityContext security
    ) {
        Objects.requireNonNull(action, "action");
        VardeAdmin admin = caller(security);
        int effectiveLimit = limit != null ? limit : 100;
        return switch (action) {
            case "pause" -> Map.of("paused", admin.topic(topic).pause());
            case "resume" -> Map.of("resumed", admin.topic(topic).resume());
            case "revive" -> Map.of("revived",
                admin.tasks(TaskSelector.builder(topic).limit(effectiveLimit).build()).revive());
            case "discard" -> Map.of("discarded",
                admin.tasks(TaskSelector.builder(topic).limit(effectiveLimit).build()).discard());
            case "dry-run" -> {
                SelectorScope effectiveScope = scope != null ? scope : SelectorScope.DEAD_LETTER;
                TaskSelector selector = TaskSelector.builder(topic).limit(effectiveLimit).build();
                yield Map.of(
                    "count", admin.count(effectiveScope, selector),
                    "preview", admin.preview(effectiveScope, selector).stream().map(RedactedTask::from).toList());
            }
            case "concurrency" -> {
                ConcurrencyOverride.Spec spec = ConcurrencyOverride.Spec.builder()
                    .perNode(perNode)
                    .globalMax(globalMax)
                    .batchSize(batchSize)
                    .build();
                yield Map.of("concurrency", admin.topic(topic).setConcurrency(spec));
            }
            case "clear-concurrency" -> Map.of("cleared", admin.topic(topic).clearConcurrency());
            default -> throw new IllegalArgumentException(
                "Unknown action '" + action + "' (expected: pause, resume, revive, discard, dry-run, concurrency, clear-concurrency)");
        };
    }

    private static QueueTotals sumTotals(List<TopicQueueSnapshot> snapshots) {
        long ready = 0;
        long active = 0;
        long scheduled = 0;
        long suspended = 0;
        long deadLetters = 0;
        for (TopicQueueSnapshot s : snapshots) {
            ready += s.ready();
            active += s.active();
            scheduled += s.scheduled();
            suspended += s.suspended();
            deadLetters += s.deadLetter();
        }
        return new QueueTotals(ready, active, scheduled, suspended, deadLetters);
    }

    /** The admin API for whoever sent the request, whose name goes into its history if they are signed in. */
    private VardeAdmin caller(SecurityContext security) {
        Principal user = security.getPrincipal();
        return user == null || user.getName() == null || user.getName().isBlank() ? admin : admin.by(user.getName());
    }
}
