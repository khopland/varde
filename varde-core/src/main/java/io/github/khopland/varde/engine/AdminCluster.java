package io.github.khopland.varde.engine;

import io.github.khopland.varde.ClusterAdmin;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.TaskProgress;
import io.github.khopland.varde.VardeAdmin.ConcurrencyOverride;
import io.github.khopland.varde.VardeAdmin.IndexStats;
import io.github.khopland.varde.VardeAdmin.NodeInfo;
import io.github.khopland.varde.VardeAdmin.OutcomeCounts;
import io.github.khopland.varde.VardeAdmin.QueueState;
import io.github.khopland.varde.VardeAdmin.QueuedTask;
import io.github.khopland.varde.VardeAdmin.SelectorScope;
import io.github.khopland.varde.VardeAdmin.TopicInfo;
import io.github.khopland.varde.VardeAdmin.TopicQueueSnapshot;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.jspecify.annotations.Nullable;

/** Cluster-wide admin views for {@link EngineAdmin}. */
final class AdminCluster implements ClusterAdmin {

    private static final int MAX_NODES = 200;

    private static final Sql TOPICS = Sql.load("admin/topics");
    private static final Sql NODES = Sql.load("node/list");
    private static final Sql INDEX_STATS = Sql.load("admin/index_stats");
    private static final Sql PROGRESS = Sql.load("node/progress");

    private final EngineAdmin admin;

    AdminCluster(EngineAdmin admin) {
        this.admin = admin;
    }

    @Override
    public List<TopicInfo> topics() {
        Set<String> local = admin.engine.processingTopicNames();
        return admin.list(admin.db.sql(TOPICS), rs -> {
            Integer[] days = (Integer[]) rs.getArray("retention").getArray();
            return TopicInfo.builder(rs.getString("name"), Ordering.fromCode(rs.getShort("ordering")),
                    Retention.defaults()
                        .withSucceeded(Duration.ofDays(days[0]))
                        .withFiltered(Duration.ofDays(days[4]))
                        .withCancelled(Duration.ofDays(days[1]))
                        .withExpired(Duration.ofDays(days[2]))
                        .withDiscarded(Duration.ofDays(days[3]))
                        .withDeadLetters(days[5] != null ? Duration.ofDays(days[5]) : null))
                .pausedAt(Db.instant(rs, "paused_at"))
                .processingLocally(local.contains(rs.getString("name")))
                .pausedReason(rs.getString("paused_reason"))
                .pausedBy(rs.getString("paused_by"))
                .laneBlocking(LaneBlocking.fromCode(rs.getShort("lane_blocking")))
                .build();
        });
    }

    @Override
    public List<QueuedTask> queuedTasks(@Nullable QueueState state, long afterTaskId, int limit) {
        return queued(null, state, afterTaskId, limit);
    }

    /** On one topic, or on all of them. */
    List<QueuedTask> queued(@Nullable String topic, @Nullable QueueState state, long afterTaskId, int limit) {
        List<QueuedTask> tasks = admin.list(AdminTarget.queued(topic, state, afterTaskId)
                .bind(admin.db.sql(EngineAdmin.listSql(SelectorScope.QUEUE))).set("limit", EngineAdmin.checkLimit(limit)),
            rs -> QueuedTask.builder(rs.getLong("id"), rs.getString("topic"), rs.getString("identifier"),
                    QueueState.valueOf(rs.getString("state").toUpperCase(Locale.ROOT)),
                    Db.time(rs, "created_at"), Db.time(rs, "run_at"))
                .priority(rs.getInt("priority"))
                .claims(rs.getInt("claims"))
                .failures(rs.getInt("failures"))
                .expiresAt(Db.instant(rs, "expires_at"))
                .nodeName(rs.getString("node"))
                .cancelRequestedAt(Db.instant(rs, "cancel_requested_at"))
                .suspendReason(rs.getString("last_error"))
                .build());
        Map<Long, TaskProgress> progress = progress(tasks.stream()
            .filter(t -> t.state() == QueueState.ACTIVE).map(t -> new Claim(t.taskId(), t.claims())).toList());
        return progress.isEmpty() ? tasks : tasks.stream()
            .map(t -> t.toBuilder().progress(progress.get(t.taskId())).build())
            .toList();
    }

    private record Claim(long taskId, int claims) {}

    /**
     * What running tasks last said about their progress. This node knows of its own at once; of the others' it knows what
     * their last heartbeat sent. Each is about the claim that holds the task now, or left out.
     */
    private Map<Long, TaskProgress> progress(List<Claim> running) {
        if (running.isEmpty()) {
            return Map.of();
        }
        Map<Long, TaskProgress> found = new HashMap<>();
        List<Long> elsewhere = new ArrayList<>();
        for (Claim claim : running) {
            ActiveTaskHandle<?> task = admin.engine.activeTasks.get(claim.taskId());
            TaskProgress local = task != null && task.row.claimToken() == claim.claims() && task.node == admin.engine.lease.id
                ? task.progress() : null;
            if (local != null) {
                found.put(claim.taskId(), local);
            } else {
                elsewhere.add(claim.taskId());
            }
        }
        if (!elsewhere.isEmpty()) {
            for (Map.Entry<Long, TaskProgress> entry : admin.list(admin.db.sql(PROGRESS).set("ids", elsewhere), rs -> Map.entry(rs.getLong("task_id"),
                new TaskProgress(Math.clamp(rs.getInt("percent"), 0, 100), rs.getString("detail"),
                    Instant.ofEpochMilli(rs.getLong("reported_ms")))))) {
                found.putIfAbsent(entry.getKey(), entry.getValue());
            }
        }
        return found;
    }

    @Override
    public List<NodeInfo> nodes() {
        return admin.list(admin.db.sql(NODES).set("limit", MAX_NODES), rs -> NodeInfo.builder(
                rs.getLong("id"), rs.getString("name"), Db.time(rs, "started_at"), Db.time(rs, "heartbeat_at"),
                Db.time(rs, "expires_at"))
            .stoppedAt(Db.instant(rs, "stopped_at"))
            .alive(rs.getBoolean("live"))
            .topics(List.of((String[]) rs.getArray("topics").getArray()))
            .build());
    }

    @Override
    public List<TopicQueueSnapshot> queueSnapshots() {
        return admin.snapshots(null);
    }

    @Override
    public List<OutcomeCounts> outcomeCounts(Instant from, Instant to) {
        return admin.counts(null, from, to);
    }

    @Override
    public List<ConcurrencyOverride> concurrencies() {
        return admin.list(admin.db.sql(AdminTopic.CONCURRENCIES).set("topic", null), AdminTopic::concurrency);
    }

    @Override
    public List<IndexStats> indexStats() {
        return admin.list(admin.db.sql(INDEX_STATS), rs ->
            new IndexStats(rs.getString("name"), rs.getLong("size"), rs.getDouble("bloat"), rs.getBoolean("valid")));
    }
}
