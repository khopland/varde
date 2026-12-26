package io.github.khopland.varde.engine;

import io.github.khopland.varde.BatchContextRegistration;
import io.github.khopland.varde.FailureLogs;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.PayloadUpcasters;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetentionPurgeCallback;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.TopicExtension;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;

/** What {@code Varde.builder()} collected. */
public record EngineConfig(
    DataSource dataSource,
    DataSource heartbeatDataSource,
    String nodeName,
    boolean migrateSchema,
    boolean defaultSynchronousCommit,
    boolean listenNotifications,
    @Nullable String listenUrl,
    boolean processingEnabled,
    List<String> includeTopicGlobs,
    List<String> excludeTopicGlobs,
    Consumer<TopicOptions.Builder> defaultTopicOptions,
    Map<String, List<UnaryOperator<TopicOptions>>> topicOverrides,
    Duration heartbeatInterval,
    Duration nodeLease,
    boolean debugging,
    @Nullable FailureLogs failureLogs,
    Duration nodeRetention,
    Duration batchRetention,
    Duration adminHistoryRetention,
    Duration shutdownDrainTimeout,
    @Nullable Integer maxDbInFlight,
    int maxPayloadBytes,
    @Nullable Long maxTotalQueueSize,
    TransactionBinding transactionBinding,
    Supplier<Duration> clockOffsetSupplier,
    VardeObserver observer,
    List<RetentionPurgeCallback> globalPurgeCallbacks,
    Map<String, List<RetentionPurgeCallback>> topicPurgeCallbacks,
    List<TopicExtension> extensions,
    List<BatchContextRegistration<?>> batchContexts,
    PayloadCodecs codecs,
    PayloadUpcasters upcasters,
    PropagatedHeaders headers,
    Retention defaultRetention,
    boolean startNewTopicsPaused,
    SqlSchema schema
) {
    public EngineConfig {
        codecs = upcasters.applyTo(codecs);
        includeTopicGlobs = List.copyOf(includeTopicGlobs);
        excludeTopicGlobs = List.copyOf(excludeTopicGlobs);
        topicOverrides = copy(topicOverrides);
        globalPurgeCallbacks = List.copyOf(globalPurgeCallbacks);
        topicPurgeCallbacks = copy(topicPurgeCallbacks);
        extensions = List.copyOf(extensions);
        batchContexts = List.copyOf(batchContexts);
    }

    /** How many database calls this node makes at once. */
    int databaseSlots() {
        return maxDbInFlight != null ? maxDbInFlight : Math.min(16, PoolInfo.maximumSize(dataSource).orElse(16));
    }

    private static <V> Map<String, List<V>> copy(Map<String, List<V>> byTopic) {
        Map<String, List<V>> copy = new LinkedHashMap<>();
        byTopic.forEach((topic, values) -> copy.put(topic, List.copyOf(values)));
        return Collections.unmodifiableMap(copy);
    }
}
