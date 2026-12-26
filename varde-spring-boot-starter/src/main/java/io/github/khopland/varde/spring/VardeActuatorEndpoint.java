package io.github.khopland.varde.spring;

import java.security.Principal;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.actuate.endpoint.SecurityContext;
import org.springframework.boot.actuate.endpoint.annotation.DeleteOperation;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.actuate.endpoint.annotation.Selector;
import org.springframework.boot.actuate.endpoint.annotation.WriteOperation;

/**
 * Spring Boot Actuator endpoint ({@code /actuator/varde}) for inspecting and managing Varde topics and
 * the rate limits and concurrency that are set for them while nodes run.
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
        out.put("topics", admin.cluster().topics());
        out.put("nodes", admin.cluster().nodes());
        out.put("snapshots", admin.cluster().queueSnapshots());
        out.put("rateLimits", admin.cluster().rateLimits());
        out.put("concurrencies", admin.cluster().concurrencies());
        return out;
    }

    @ReadOperation
    public Map<String, Object> topic(@Selector String topic) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("topic", topic);
        out.put("stats", admin.topic(topic).stats());
        out.put("deadLetters", admin.topic(topic).deadLetters(50));
        out.put("activeTasks", admin.topic(topic).activeTasks(50));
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
        VardeAdmin.@Nullable SelectorScope scope,
        @Nullable Integer perNode,
        @Nullable Integer cluster,
        SecurityContext security
    ) {
        Objects.requireNonNull(action, "action");
        VardeAdmin admin = caller(security);
        int effectiveLimit = limit != null ? limit : 100;
        return switch (action) {
            case "pause" -> Map.of("paused", admin.topic(topic).pause());
            case "resume" -> Map.of("resumed", admin.topic(topic).resume());
            case "revive" -> Map.of("revived",
                admin.tasks(VardeAdmin.Selector.builder(topic).limit(effectiveLimit).build()).revive());
            case "discard" -> Map.of("discarded",
                admin.tasks(VardeAdmin.Selector.builder(topic).limit(effectiveLimit).build()).discard());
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
                yield Map.of("rateLimit", admin.topic(topic).setRateLimit(permits, per, effectiveBurst));
            }
            case "concurrency" -> Map.of("concurrency", admin.topic(topic).setConcurrency(perNode, cluster));
            case "clear-concurrency" -> Map.of("cleared", admin.topic(topic).clearConcurrency());
            default -> throw new IllegalArgumentException(
                "Unknown action '" + action + "' (expected: pause, resume, revive, discard, dry-run, rate-limit, concurrency, clear-concurrency)");
        };
    }

    @DeleteOperation
    public Map<String, Boolean> clearRateLimit(@Selector String topic, SecurityContext security) {
        return Map.of("cleared", caller(security).topic(topic).clearRateLimit());
    }

    /** The admin API for whoever sent the request, whose name goes into its history if they are signed in. */
    private VardeAdmin caller(SecurityContext security) {
        Principal user = security.getPrincipal();
        return user == null || user.getName() == null || user.getName().isBlank() ? admin : admin.by(user.getName());
    }
}
