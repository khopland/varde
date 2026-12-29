package io.github.khopland.varde.engine;

import io.github.khopland.varde.ClusterAdmin;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.VardeAdmin.ConcurrencyOverride;
import io.github.khopland.varde.VardeAdmin.IndexStats;
import io.github.khopland.varde.VardeAdmin.NodeInfo;
import io.github.khopland.varde.VardeAdmin.OutcomeCounts;
import io.github.khopland.varde.VardeAdmin.TopicInfo;
import io.github.khopland.varde.VardeAdmin.TopicQueueSnapshot;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;

/** Cluster-wide admin views for {@link EngineAdmin}. */
final class AdminCluster implements ClusterAdmin {

    private static final int MAX_NODES = 200;

    private static final Sql TOPICS = Sql.load("admin/topics");
    private static final Sql NODES = Sql.load("node/list");
    private static final Sql INDEX_STATS = Sql.load("admin/index_stats");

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
