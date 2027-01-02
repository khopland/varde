package io.github.khopland.varde.engine;

import io.github.khopland.varde.ConcurrencyOverride;
import io.github.khopland.varde.TaskProgress;
import io.github.khopland.varde.engine.TaskStore.Held;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import org.jspecify.annotations.Nullable;

/**
 * This node's row in {@code varde.node}. Its heartbeats keep the lease that lets it claim. When they stop, the node is
 * fenced: it claims and commits nothing, because other nodes may run its tasks again. It tries again with every heartbeat,
 * and goes on as a new node if its lease has run out.
 */
final class NodeLease {

    private static final Sql REGISTER = Sql.load("node/register");
    private static final Sql HEARTBEAT = Sql.load("node/heartbeat");
    private static final Sql CANCEL_REQUESTS = Sql.load("node/cancel_requests");
    private static final Sql FOLLOWED = Sql.load("topic/followed");
    private static final Sql CLOCK = Sql.load("node/clock");
    private static final Sql HELD = Sql.load("node/held");
    private static final Sql STOP = Sql.load("node/stop");
    private static final Sql TOPICS = Sql.load("node/topics");
    private static final Sql LOCK_TIMEOUT = Sql.load("node/lock_timeout");

    /** The most tasks whose progress one heartbeat sends. */
    private static final int MAX_PROGRESS_ENTRIES = 1_000;
    private static final int REGISTER_ATTEMPTS = 8;

    private final VardeEngine engine;
    private final NanoClock clock;
    /** Held while the lease is written, so that a stop or a test clock change never meets a heartbeat. */
    final ReentrantLock lock = new ReentrantLock(true);
    volatile long id = -1;
    volatile boolean fenced;
    volatile boolean healthy;
    /** Of the nodes that run tasks, the one with the lowest id does the housekeeping for all. As of the last heartbeat. */
    private volatile boolean leader;
    /** What a node that runs no tasks last saw: whether any other does. */
    private volatile boolean workersLive = true;
    volatile @Nullable Instant lastHeartbeatAt;
    private volatile long renewedNanos;
    /** A claim or commit failed without an answer: the database may hold tasks for this node that it does not run. */
    volatile boolean suspectLost;
    /** Heartbeats since the last suspicion, or -1 if there never was one; guarded by lock, as is what the last look found. */
    private long sinceSuspected = -1;
    private Map<Long, Held> lost = Map.of();
    /** When the Postgres started that this node last heard from; guarded by lock once the node runs. */
    private @Nullable Instant server;

    NodeLease(VardeEngine engine) {
        this(engine, NanoClock.SYSTEM);
    }

    NodeLease(VardeEngine engine, NanoClock clock) {
        this.engine = engine;
        this.clock = clock;
    }

    /** A node that runs no tasks has no lease to lose; it gets id 0. */
    void register(boolean processes) {
        long start = clock.nanoTime();
        long registered = 0;
        boolean elected = false;
        if (processes) {
            record Registered(long id, boolean leader) {}
            Registered row = null;
            for (int attempt = 1; attempt <= REGISTER_ATTEMPTS; attempt++) {
                try {
                    row = engine.tx.heartbeat(conn -> engine.db.sql(REGISTER)
                        .set("name", engine.config.nodeName())
                        .set("topics", engine.lifecycle.workerTopics.keySet().stream().map(engine.topicIds::get).toList())
                        .set("lease_ms", engine.config.nodeLease().toMillis()).list(conn, rs -> {
                            engine.databaseClock.told(Db.time(rs, "server_time"), start);
                            server = Db.time(rs, "server_started");
                            return new Registered(rs.getLong("id"), rs.getBoolean("leader"));
                        })).getFirst();
                    break;
                } catch (RuntimeException e) {
                    if (attempt == REGISTER_ATTEMPTS || !isUniqueViolation(e)) {
                        throw e;
                    }
                }
            }
            Registered registeredRow = Objects.requireNonNull(row);
            registered = registeredRow.id();
            elected = registeredRow.leader();
        } else {
            readClock();
        }
        renewed(start); // first, or the new id would be fenced for the silence of the old one
        id = registered;
        leader = elected;
        fenced = false;
    }

    /** For a while there may be two, or none, so the others must do the same work in the end. */
    boolean isLeader() {
        return leader && !fenced && !engine.closed;
    }

    /** Whether this node runs no tasks, and neither did any other when it last looked. */
    boolean isWithoutWorkers() {
        return id == 0 && !workersLive;
    }

    private static boolean isUniqueViolation(Throwable error) {
        Throwable current = error;
        int depth = 0;
        while (current != null && depth++ < 16) {
            if (current instanceof SQLException sql && "23505".equals(sql.getSQLState())) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    /** Asks the database what time it is. A node that runs tasks is told with each heartbeat. */
    private void readClock() {
        long start = clock.nanoTime();
        engine.databaseClock.told(engine.tx.heartbeat(conn ->
            engine.db.sql(CLOCK).list(conn, rs -> {
                workersLive = rs.getBoolean("workers_live");
                return Db.time(rs, "server_time");
            })).getFirst(), start);
    }

    /** For a node that has no heartbeat. */
    void followClock() {
        try {
            if (!engine.closed) {
                readClock();
            }
        } catch (Throwable e) { // the timer would not ask again
            VardeEngine.log.debug("Could not read the database's clock: {}", e.toString());
        }
    }

    synchronized void renewed(long startNanos) {
        renewedNanos = startNanos;
        lastHeartbeatAt = engine.now();
        healthy = true;
    }

    /** Whether this node must not touch its tasks now: it lost its lease, or may have. */
    boolean isFenced() {
        long maxSilent = maxSilentNanos(engine.config.heartbeatInterval(), engine.config.nodeLease());
        if (!fenced && id > 0 && !engine.closed && clock.nanoTime() - renewedNanos > maxSilent) {
            fenceIfSilent(maxSilent);
        }
        return fenced;
    }

    private void fenceIfSilent(long maxSilent) {
        synchronized (this) {
            if (fenced || id <= 0 || engine.closed || clock.nanoTime() - renewedNanos <= maxSilent) {
                return;
            }
            fenced = true;
            leader = false;
            healthy = false;
        }
        VardeEngine.log.error("Varde node {} is FENCED and does nothing until it can renew its lease or get a new one: {}",
            id, "no heartbeat succeeded for almost its whole lease");
        engine.wakeAll();
    }

    static long maxSilentNanos(Duration heartbeatInterval, Duration nodeLease) {
        long interval = heartbeatInterval.toNanos();
        long lease = nodeLease.toNanos();
        return lease - Math.min(Math.max(interval, lease / 4), Math.max(0L, (lease - interval) / 2));
    }

    private void fence(String reason) {
        synchronized (this) { // the first to notice wakes the workers, and holds nothing they may wait for
            if (fenced) {
                return;
            }
            fenced = true;
            leader = false;
            healthy = false;
        }
        VardeEngine.log.error("Varde node {} is FENCED and does nothing until it can renew its lease or get a new one: {}",
            id, reason);
        engine.wakeAll();
    }

    private record OverrideChange(String topic, @Nullable ConcurrencyOverride override) {}

    private record Renewal(Instant serverStarted, boolean leader) {}

    void heartbeat() {
        long start = clock.nanoTime();
        List<OverrideChange> overrideChanges = new ArrayList<>();
        lock.lock();
        try {
            if (engine.closed || id <= 0) {
                return;
            }
            boolean wasFenced = isFenced();
            List<TopicWorker<?>> workers = List.copyOf(engine.workers.values());
            Set<Integer> found = new HashSet<>();
            Renewal renewal = engine.tx.<@Nullable Renewal>heartbeat(conn -> {
                List<Long> running = List.copyOf(engine.activeTasks.keySet());
                List<Db.Call> calls = new ArrayList<>(List.of(
                    engine.db.sql(HEARTBEAT).set("node", id).set("lease_ms", engine.config.nodeLease().toMillis())
                        .set("progress", progress(id)),
                    followed(workers)));
                if (!running.isEmpty()) {
                    calls.add(engine.db.sql(CANCEL_REQUESTS).set("node", id).set("ids", running));
                }
                try (Db.Results results = engine.db.run(conn, calls)) {
                    List<Renewal> renewed = results.list(rs -> {
                        engine.databaseClock.told(Db.time(rs, "server_time"), start);
                        return new Renewal(Db.time(rs, "server_started"), rs.getBoolean("leader"));
                    });
                    results.list(rs -> {
                        int topic = follow(rs, overrideChanges);
                        TopicWorker<?> worker = engine.workers.get(topic);
                        Integer version = rs.getObject("settings_version", Integer.class);
                        // This node stored its version when it started, so a lower one means that a failover lost that
                        if (worker == null || (version != null && version >= worker.options.settingsVersion())) {
                            found.add(topic);
                        }
                        return topic;
                    });
                    for (long taskId : running.isEmpty() ? List.<Long>of() : results.list(rs -> rs.getLong(1))) {
                        ActiveTaskHandle<?> task = engine.activeTasks.get(taskId);
                        if (task != null) {
                            task.requestCancel();
                        }
                    }
                    return renewed.isEmpty() ? null : renewed.getFirst();
                }
            });
            observe(renewal != null, start);
            if (renewal == null) {
                fence("its lease expired or another node stopped it");
                if (!engine.isStopping()) {
                    rejoin();
                }
                return;
            }
            boolean unfence;
            boolean elected;
            synchronized (this) {
                renewed(start);
                elected = renewal.leader() && !leader;
                leader = renewal.leader();
                unfence = wasFenced || fenced;
                fenced = false;
            }
            if (elected) {
                engine.housekeeper.dueIn(Duration.ZERO); // the sweep that the last leader no longer does
            }
            if (unfence) { // too early: no other node had taken anything
                suspectLost = true; // what finished meanwhile was not committed
                VardeEngine.log.info("Varde node {} renewed its lease in time and goes on", id);
                engine.wakeAll();
            }
            if (!renewal.serverStarted().equals(server)) {
                server = renewal.serverStarted();
                suspectLost = true; // it may lack the last commits, and hold what this node had finished
                engine.activeTasks.values().forEach(task -> task.lost = true); // also what had just committed, or had called complete()
                VardeEngine.log.info("Postgres has restarted, or another server has taken over");
            }
            requeueLost();
            declareLost(workers.stream().filter(worker -> !found.contains(worker.topicId)).toList(), overrideChanges);
        } catch (Throwable e) { // the timer would not run a heartbeat that throws again
            healthy = false;
            observe(false, start);
            VardeEngine.log.warn("Varde heartbeat failed for node {}: {}", id, e.toString());
        } finally {
            lock.unlock();
        }
        notifyOverrideChanges(overrideChanges);
    }

    /** Reads what the workers follow, before they start. */
    void followTopics() {
        List<OverrideChange> changes = new ArrayList<>();
        readFollowed(changes);
        notifyOverrideChanges(changes);
    }

    private void readFollowed(List<OverrideChange> changes) {
        engine.tx.heartbeat(conn -> followed(List.copyOf(engine.workers.values())).list(conn, rs -> follow(rs, changes)));
    }

    /** What the database says about the topics that run here, which other nodes and operators may change. */
    private Db.Call followed(List<TopicWorker<?>> workers) {
        return engine.db.sql(FOLLOWED)
            .set("topics", workers.stream().map(worker -> worker.topicId).toList())
            .set("node", id);
    }

    private int follow(ResultSet rs, List<OverrideChange> changes) throws SQLException {
        int topic = rs.getInt("id");
        TopicWorker<?> worker = engine.workers.get(topic);
        if (worker != null) {
            worker.ordering = rs.getInt("ordering");
            worker.laneBlocking = rs.getBoolean("lane_blocking");
            Integer perNode = rs.getObject("per_node", Integer.class);
            Integer globalMax = rs.getObject("global_max", Integer.class);
            Integer batchSize = rs.getObject("batch_size", Integer.class);
            ConcurrencyOverride override = null;
            if (perNode != null || globalMax != null || batchSize != null) {
                Instant updatedAt = Db.instant(rs, "updated_at");
                override = ConcurrencyOverride.builder(worker.topic, updatedAt != null ? updatedAt : engine.now())
                    .perNode(perNode)
                    .globalMax(globalMax)
                    .batchSize(batchSize)
                    .updatedBy(rs.getString("updated_by"))
                    .build();
            }
            Integer liveNodesObj = rs.getObject("live_nodes", Integer.class);
            Integer nodeRankObj = rs.getObject("node_rank", Integer.class);
            int liveNodes = liveNodesObj != null ? Math.max(1, liveNodesObj) : 1;
            int nodeRank = nodeRankObj != null ? Math.max(0, nodeRankObj) : 0;
            if (worker.applyOverride(override, liveNodes, nodeRank)) {
                changes.add(new OverrideChange(worker.topic, override));
            }
        }
        return topic;
    }

    private void notifyOverrideChanges(List<OverrideChange> changes) {
        for (OverrideChange change : changes) {
            engine.lifecycle.notifyOverrideChanged(change.topic(), change.override());
        }
    }

    /**
     * Declares the topics again that run here but are gone, or have older settings than this node stored, as after a failover that
     * lost the commit. Someone who pushed to a lost one may have done so already, so it has another id now.
     */
    private void declareLost(List<TopicWorker<?>> homeless, List<OverrideChange> changes) {
        if (homeless.isEmpty()) {
            return;
        }
        Map<TopicWorker<?>, Integer> declared = new HashMap<>();
        EngineTx.<@Nullable Void>run(engine.heartbeatDataSource::getConnection, false, new EngineTx.Attempt(), conn -> {
            engine.db.sql(LOCK_TIMEOUT).list(conn, rs -> rs.getString(1)); // who pushed to one may not have committed it yet
            // In the same order on every node, as this locks them
            for (TopicWorker<?> worker : homeless.stream().sorted(Comparator.comparing(worker -> worker.topic)).toList()) {
                declared.put(worker, engine.topicStore.ensure(conn, worker.topic, worker.options, false));
            }
            engine.db.sql(TOPICS).set("node", id).set("topics", engine.workers.values().stream()
                .map(worker -> declared.containsKey(worker) ? declared.get(worker) : worker.topicId).toList()).update(conn);
            return null;
        });
        declared.forEach((worker, topic) -> {
            if (topic == worker.topicId) {
                VardeEngine.log.warn("The topic \"{}\" had older settings again, as after a failover that lost the ones of this node, "
                    + "which are now stored again", worker.topic);
                return;
            }
            VardeEngine.log.warn("The topic \"{}\" was gone, as after a failover that lost it, and is declared again", worker.topic);
            engine.workers.remove(worker.topicId, worker);
            engine.topicIds.put(worker.topic, topic);
            engine.workers.put(topic, worker);
            worker.moveTo(topic);
        });
        readFollowed(changes); // the workers have just been told of the older settings
    }

    /**
     * Goes on as a new node. What still runs here belongs to the old one: it is interrupted, and housekeeping puts it back
     * like the tasks of any node that died.
     */
    private void rejoin() {
        long before = id;
        register(true); // from here on, claims under the new id may get lost
        int interrupted = 0;
        for (ActiveTaskHandle<?> task : List.copyOf(engine.activeTasks.values())) {
            if (task.node != id && engine.activeTasks.remove(task.id(), task)) {
                task.interrupt();
                interrupted++;
            }
        }
        VardeEngine.log.warn("Varde node {} lost its lease and goes on as node {}; the {} task(s) that it was running run again",
            before, id, interrupted);
        engine.wakeAll();
        engine.observe(() -> engine.config.observer().onRejoin(before, id));
    }

    /**
     * What the tasks this node runs last said about their progress, as JSON by task id, or null if none said anything. The
     * claim count in each entry tells a reader whether it is about the attempt that holds the task now.
     */
    @Nullable String progress(long node) {
        StringBuilder json = null;
        int entries = 0;
        for (ActiveTaskHandle<?> task : engine.activeTasks.values()) {
            TaskProgress progress = task.progress();
            if (progress == null || task.node != node || task.replaced) {
                continue;
            }
            json = json == null ? new StringBuilder("{") : json.append(',');
            json.append('"').append(task.id()).append("\":{\"c\":").append(task.row.claimToken())
                .append(",\"p\":").append(progress.percent()).append(",\"t\":").append(progress.reportedAt().toEpochMilli());
            if (progress.detail() != null) {
                HeadersJson.appendString(json.append(",\"d\":"), progress.detail());
            }
            json.append('}');
            if (++entries == MAX_PROGRESS_ENTRIES) {
                break;
            }
        }
        return json == null ? null : json.append('}').toString();
    }

    private void observe(boolean alive, long startNanos) {
        engine.observe(() -> engine.config.observer().onHeartbeat(alive, Duration.ofNanos(clock.nanoTime() - startNanos)));
    }

    /**
     * Puts back tasks that the database says run here but do not, once two looks in a row found the same claim. Postgres may
     * go on with a claim whose connection broke, for as long as it waits for a lock, and nothing tells when that commits. So
     * the node looks again after 1, 3, 7, 15... heartbeats: a look may read the whole queue, and the claim still waits no longer
     * to be found than it took to commit.
     */
    private void requeueLost() {
        if (suspectLost) {
            suspectLost = false; // before the look, since a claim that gets lost during it may not be seen
            sinceSuspected = 0;
        } else if (sinceSuspected >= 0) {
            sinceSuspected++;
        }
        boolean due = Long.bitCount(sinceSuspected + 1) == 1;
        if (!due && lost.isEmpty()) {
            return;
        }
        try {
            putBackLost();
        } catch (Throwable t) {
            suspectLost = true;
            throw t;
        }
    }

    private void putBackLost() {
        Map<Long, Held> held = new HashMap<>();
        List<Held> twice = new ArrayList<>();
        engine.tx.heartbeat(conn -> engine.db.sql(HELD).set("node", id).set("ids", List.copyOf(engine.activeTasks.keySet()))
            .list(conn, rs -> new Held(rs.getLong("task_id"), id, rs.getInt("claims"), Db.time(rs, "created_at")))).forEach(task -> {
                if (task.equals(lost.get(task.taskId())) && !engine.activeTasks.containsKey(task.taskId())) {
                    twice.add(task);
                } else {
                    held.put(task.taskId(), task);
                }
            });
        lost = held;
        if (!twice.isEmpty()) {
            TaskStore.Takeover takeover = engine.tx.heartbeat(conn -> {
                try (Db.Results results = engine.db.run(conn, List.of(engine.tasks.settleLost(twice)))) {
                    return TaskStore.Takeover.read(results);
                }
            });
            VardeEngine.log.warn("Node {} put back {} task(s) that it had lost track of{}", id, takeover.settled().size(),
                takeover.locked().isEmpty() ? "" : ", and will put back " + takeover.locked().size() + " more once nobody locks them");
            engine.housekeeper.tryAgain(takeover.locked());
            engine.afterSettled(takeover.settled());
        }
    }

    /** Clears the node id from a previous run before starting afresh. */
    void reset() {
        id = -1;
        leader = false;
    }

    /** Ends the lease and puts back what still runs here. */
    void stop() {
        lock.lock();
        try {
            leader = false;
            if (id > 0) {
                engine.afterSettled(engine.tx.heartbeat(conn -> {
                    engine.db.sql(STOP).set("node", id).update(conn);
                    return engine.tasks.settleNodeless(conn, id).settled(); // another node's sweep takes those that are locked
                }));
            }
        } finally {
            healthy = false;
            lock.unlock();
        }
    }
}
