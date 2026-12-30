package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Decides which nodes look for new tasks. A claim that finds nothing costs the database about as much as one that does, so for
 * a few tasks it is one node: this one if it has just pushed them, or else one that the database picks. A node that can't take
 * what it alone was told of passes it on (see {@link TopicWorker#wakeAlone}).
 */
final class WakeUps implements WakeUpBus.Node {

    /** How many tasks one node is told of. A claim fetches up to 10 by default. */
    static final int TASKS_PER_NODE = 8;
    /** How long the others wait before they look too, plus up to as much again so that they don't all do so at once. */
    static final long STANDBY_NANOS = TimeUnit.SECONDS.toNanos(1);

    private static final Sql TELL_SOME = Sql.load("node/tell_some");

    private final VardeEngine engine;

    WakeUps(VardeEngine engine) {
        this.engine = engine;
    }

    /** So many tasks of the topic are ready. {@code pushed} if this node pushed them, and is to run them if it has room. */
    void announce(int topicId, int tasks, boolean pushed) {
        WakeUpBus bus = engine.lifecycle.bus;
        if (bus == null) {
            return; // the node has not started, and has no worker to wake
        }
        if (engine.isStopping() || (engine.config.processingEnabled() && !bus.isListening())) {
            bus.announce(topicId, false); // this node would not hear if it was picked, or soon can't pass it on
            return;
        }
        TopicWorker<?> worker = pushed ? engine.workers.get(topicId) : null;
        if (worker != null) {
            worker.wakeAlone();
        }
        int left = worker != null ? tasks - TASKS_PER_NODE : tasks;
        if (left > 0) {
            bus.tellSome(new WakeUpBus.Some(topicId, worker != null), Math.ceilDiv(left, TASKS_PER_NODE));
        }
    }

    /** This node can't take what only it was told of. One other is enough if this one took some. */
    void passOn(int topicId, boolean tookSome) {
        WakeUpBus bus = engine.lifecycle.bus;
        if (bus == null) {
            return;
        }
        if (tookSome) {
            bus.tellSome(new WakeUpBus.Some(topicId, true), 1);
        } else {
            bus.tellAll(topicId, false);
        }
    }

    @Override
    public void tellSome(Connection conn, List<WakeUpBus.Some> topics, List<Integer> nodes) throws SQLException {
        engine.db.sql(TELL_SOME).set("channel", engine.config.schema().notifyChannel()).set("sender", id())
            .column("topics", topics, WakeUpBus.Some::topicId).column("others", topics, WakeUpBus.Some::others).set("nodes", nodes)
            .list(conn, rs -> 0);
    }

    @Override
    public long id() {
        return engine.lease.id;
    }

    @Override
    public void wakeAlone(int topicId) {
        TopicWorker<?> worker = engine.workers.get(topicId);
        if (worker != null) {
            worker.wakeAlone();
        } else {
            passOn(topicId, false);
        }
    }

    @Override
    public void toldAnother(int topicId) {
        TopicWorker<?> worker = engine.workers.get(topicId);
        if (worker != null) {
            worker.pollBy(System.nanoTime() + STANDBY_NANOS + ThreadLocalRandom.current().nextLong(STANDBY_NANOS));
        }
    }

    @Override
    public void due(Instant runAt) {
        engine.housekeeper.heardOfDueAt(runAt);
    }
}
