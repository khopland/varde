package io.github.khopland.varde.quarkus.runtime;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import io.github.khopland.varde.BatchContextRegistration;
import io.github.khopland.varde.HeaderKey;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.PayloadUpcasters;
import io.github.khopland.varde.RetentionPurgeCallback;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.engine.Debugger;
import io.github.khopland.varde.extension.TopicExtension;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.quarkus.VardeConfigurer;

import io.quarkus.arc.All;
import io.quarkus.arc.Unremovable;
import io.quarkus.runtime.LaunchMode;
import jakarta.annotation.Priority;
import jakarta.enterprise.inject.Produces;
import jakarta.enterprise.inject.Reserve;
import jakarta.inject.Singleton;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.json.JsonMapper;

/** Makes {@link Varde} from the configuration and the beans of the application, unless it has a {@link Varde} of its own. */
@Singleton
public final class VardeProducer {
    private static final Duration NODE_LEASE = Duration.ofSeconds(30);
    private static final Duration DEV_NODE_LEASE = Duration.ofSeconds(6);
    private static final Duration HEARTBEAT_INTERVAL = Duration.ofSeconds(5);
    private static final Duration DRAIN_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration DEV_TIMING = Duration.ofSeconds(2);

    @Produces
    @Singleton
    @Reserve
    @Priority(0)
    @Unremovable
    Varde varde(
        VardeDatabase database,
        VardeConfig config,
        JsonMapper mapper,
        @All List<VardeModule> modules,
        @All List<PayloadCodecs> codecs,
        @All List<PayloadUpcasters> upcasters,
        @All List<VardeObserver> observers,
        @All List<RetentionPurgeCallback> purgeCallbacks,
        @All List<TopicExtension> extensions,
        @All List<BatchContextRegistration<?>> batchContexts,
        @All List<VardeConfigurer> configurers
    ) {
        Varde.Builder builder = Varde.builder(database.own())
            .transactionBinding(database.transactions())
            .schema(config.schema())
            .migrateSchema(config.migrateSchema())
            .synchronousCommit(config.synchronousCommit())
            .listenNotifications(config.listenNotifications())
            .listenUrl(config.listenUrl().orElse(null))
            .processingEnabled(config.mode() == VardeConfig.Mode.WORKER)
            .includeTopics(config.worker().includeTopics().orElse(List.of()))
            .excludeTopics(config.worker().excludeTopics().orElse(List.of()))
            .startNewTopicsPaused(config.startNewTopicsPaused())
            .nodeRetention(config.nodeRetention())
            .batchRetention(config.batchRetention())
            .adminHistoryRetention(config.adminHistoryRetention())
            .maxPayloadBytes(config.maxPayloadBytes())
            .propagateHeaders(propagated(config.headers()))
            .defaultTopicOptions(options -> Overrides.defaults(config.defaults(), options))
            .extension(new RequestScope());
        timings(database, config, builder);
        config.nodeName().ifPresent(builder::nodeName);
        config.maxDbInFlight().ifPresent(builder::maxDbInFlight);
        config.health().maxTotalQueueSize().ifPresent(builder::maxTotalQueueSize);
        config.mdcHeaders().ifPresent(headers -> builder.observer(VardeObserver.mdc(headers)));

        codecs.forEach(builder::codecs);
        if (codecs.stream().noneMatch(JacksonPayloadCodecs.class::isInstance)) {
            builder.codecs(new JacksonPayloadCodecs(mapper));
        }
        upcasters.forEach(builder::upcasters);
        observers.forEach(builder::observer);
        purgeCallbacks.forEach(builder::retentionPurgeCallback);
        extensions.forEach(builder::extension);
        batchContexts.forEach(builder::batchContext);
        modules.forEach(module -> module.configure(builder));
        configurers.forEach(configurer -> configurer.configure(builder));
        config.topics().forEach((name, topic) -> builder.overrideTopicOptions(name, options -> Overrides.apply(topic, options)));
        return builder.build();
    }

    private static void timings(VardeDatabase database, VardeConfig config, Varde.Builder builder) {
        boolean dev = LaunchMode.current() == LaunchMode.DEVELOPMENT;
        boolean fast = dev && config.dev().fastLifecycle();
        // quarkus:dev always opens a debug port, so there a debugger can come at any time
        boolean debugging = config.debugging().orElseGet(() -> Debugger.startedThisJvm() || (dev && Debugger.isPossible()));
        Duration heartbeat = config.heartbeatInterval().orElse(fast ? DEV_TIMING : HEARTBEAT_INTERVAL);
        builder.debugging(debugging)
            .heartbeatInterval(heartbeat)
            .shutdownDrainTimeout(config.shutdownDrainTimeout().orElse(fast ? DEV_TIMING : DRAIN_TIMEOUT));
        boolean shortLease = fast && DEV_NODE_LEASE.compareTo(heartbeat.multipliedBy(2)) >= 0;
        @Nullable Duration lease = config.nodeLease().orElse(debugging ? null : shortLease ? DEV_NODE_LEASE : NODE_LEASE);
        if (lease != null) {
            builder.nodeLease(lease);
        }
        if (config.dedicatedHeartbeatPool()) {
            builder.heartbeatDataSource(database.heartbeats(lease != null ? lease : NODE_LEASE));
        }
    }

    private static List<HeaderKey<String>> propagated(VardeConfig.Headers headers) {
        List<String> names = headers.propagate().orElse(List.of());
        Map<String, String> mdc = headers.mdc();
        for (String name : mdc.keySet()) {
            if (!names.contains(name)) {
                throw new IllegalArgumentException(
                    "quarkus.varde.headers.mdc has '" + name + "', which is not one of quarkus.varde.headers.propagate");
            }
        }
        return names.stream().map(name -> {
            String key = mdc.get(name);
            return key != null ? header(name).withMdcKey(key) : header(name);
        }).toList();
    }

    static HeaderKey<String> header(String name) {
        return Stream.of(HeaderKey.CORRELATION_ID, HeaderKey.TENANT_ID, HeaderKey.ACTOR_ID)
            .filter(known -> known.name().equals(name)).findFirst().orElseGet(() -> HeaderKey.ofString(name));
    }
}
