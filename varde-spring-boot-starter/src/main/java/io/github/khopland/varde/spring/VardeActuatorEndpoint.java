package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.actuate.endpoint.annotation.DeleteOperation;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.actuate.endpoint.annotation.Selector;
import org.springframework.boot.actuate.endpoint.annotation.WriteOperation;

/**
 * Spring Boot Actuator endpoint ({@code /actuator/varde}) for inspecting and managing Varde topics and
 * cluster-wide live rate-limit overrides.
 */
@Endpoint(id = "varde")
public class VardeActuatorEndpoint {

    private final Varde varde;
    private final VardeAdmin admin;

    public VardeActuatorEndpoint(Varde varde) {
        this.varde = Objects.requireNonNull(varde, "varde");
        this.admin = varde.admin();
    }

    @ReadOperation
    public Map<String, Object> overview() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("health", varde.health());
        out.put("topics", admin.topics());
        out.put("nodes", admin.nodes());
        out.put("snapshots", admin.queueSnapshots());
        out.put("rateLimits", admin.rateLimits());
        return out;
    }

    @ReadOperation
    public Map<String, Object> topic(@Selector String topic) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("topic", topic);
        out.put("stats", admin.stats(topic));
        out.put("deadLetters", admin.deadLetters(topic, 50));
        out.put("activeTasks", admin.activeTasks(topic, 50));
        return out;
    }

    @WriteOperation
    public Map<String, Object> action(
        @Selector String topic,
        String action,
        @Nullable Integer permits,
        @Nullable Duration per,
        @Nullable Integer burst,
        @Nullable Integer limit,
        VardeAdmin.@Nullable SelectorScope scope
    ) {
        Objects.requireNonNull(action, "action");
        int effectiveLimit = limit != null ? limit : 100;
        return switch (action) {
            case "pause" -> Map.of("paused", admin.pause(topic));
            case "resume" -> Map.of("resumed", admin.resume(topic));
            case "revive" -> Map.of("revived",
                admin.reviveDeadLetters(VardeAdmin.Selector.builder(topic).limit(effectiveLimit).build()));
            case "discard" -> Map.of("discarded",
                admin.discardDeadLetters(VardeAdmin.Selector.builder(topic).limit(effectiveLimit).build()));
            case "dry-run" -> {
                VardeAdmin.SelectorScope effectiveScope = scope != null ? scope : VardeAdmin.SelectorScope.DEAD_LETTER;
                VardeAdmin.Selector selector = VardeAdmin.Selector.builder(topic).limit(effectiveLimit).build();
                yield Map.of(
                    "count", admin.count(effectiveScope, selector),
                    "preview", admin.preview(effectiveScope, selector));
            }
            case "rate-limit" -> {
                if (permits == null || per == null) {
                    throw new IllegalArgumentException("permits and per are required for action 'rate-limit'");
                }
                int effectiveBurst = burst != null ? burst : permits;
                yield Map.of("rateLimit", admin.setRateLimit(topic, permits, per, effectiveBurst));
            }
            default -> throw new IllegalArgumentException(
                "Unknown action '" + action + "' (expected: pause, resume, revive, discard, dry-run, rate-limit)");
        };
    }

    @DeleteOperation
    public Map<String, Boolean> clearRateLimit(@Selector String topic) {
        return Map.of("cleared", admin.clearRateLimit(topic));
    }
}
