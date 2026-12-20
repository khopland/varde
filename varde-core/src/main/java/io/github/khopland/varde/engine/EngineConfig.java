package io.github.khopland.varde.engine;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

import javax.sql.DataSource;

import io.github.khopland.varde.BatchContextRegistration;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.RetentionPurgeCallback;
import io.github.khopland.varde.extension.TopicExtension;
import io.github.khopland.varde.TransactionBinding;

import org.jspecify.annotations.Nullable;

/** Everything {@link VardeEngine} is built from, as {@code Varde.Builder} collected it. */
public record EngineConfig(
    DataSource dataSource,
    DataSource heartbeatDataSource,
    String nodeName,
    boolean migrateSchema,
    boolean defaultSynchronousCommit,
    DataSource maintenanceDataSource,
    Duration reindexInterval,
    double reindexBloatThreshold,
    boolean listenNotifications,
    boolean processingEnabled,
    List<String> includeTopicGlobs,
    List<String> excludeTopicGlobs,
    Consumer<TopicOptions.Builder> defaultTopicOptions,
    Map<String, List<UnaryOperator<TopicOptions>>> topicOverrides,
    Duration heartbeatInterval,
    Duration nodeLease,
    Duration nodeRetention,
    Duration batchRetention,
    Duration shutdownDrainTimeout,
    int maxDbInFlight,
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
    Retention defaultRetention,
    boolean startNewTopicsPaused,
    SqlSchema schema
) {
}
