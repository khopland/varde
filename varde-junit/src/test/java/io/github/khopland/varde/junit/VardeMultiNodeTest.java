package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Multi-node (3-node cluster) verification of SINGULAR non-overlap and cross-node wake-ups.
 */
class VardeMultiNodeTest {

    static final TopicRef<String> CLUSTER_SINGULAR_TOPIC = TopicRef.of("cluster-singular", String.class);
    interface ClusterSingularTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return CLUSTER_SINGULAR_TOPIC; }
    }

    static final TopicRef<String> CLUSTER_DRAIN_TOPIC = TopicRef.of("cluster-drain", String.class);
    interface ClusterDrainTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return CLUSTER_DRAIN_TOPIC; }
    }

    @Test
    void drainWakesTheWorkersOfEveryEngineNotOnlyTheFirst() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             HikariDataSource producerPool = db.newPool(4);
             HikariDataSource workerPool = db.newPool(4)) {
            AtomicInteger processed = new AtomicInteger();
            // The first engine only produces; the second runs the handler, never polls on its own and hears no NOTIFY.
            Varde producer = Varde.builder(producerPool)
                .nodeName("drain-producer")
                .migrateSchema(false)
                .listenNotifications(false)
                .producerTopic(CLUSTER_DRAIN_TOPIC)
                .build();
            Varde worker = Varde.builder(workerPool)
                .nodeName("drain-worker")
                .migrateSchema(false)
                .listenNotifications(false)
                .handler(new ClusterDrainTopic() {
                    @Override
                    public void configure(TopicOptions.Builder o) {
                        o.pollInterval(Duration.ofHours(1));
                    }

                    @Override
                    public Decision handle(Task<String> task) {
                        processed.incrementAndGet();
                        return Decision.success();
                    }
                })
                .build();
            producer.start();
            worker.start();
            try {
                VardeTester tester = VardeTester.of(producer, worker);
                producer.push(TaskDraft.of(CLUSTER_DRAIN_TOPIC, "k", "payload"));

                tester.drain("cluster-drain", Duration.ofSeconds(20));

                assertThat(processed.get()).isEqualTo(1);
            } finally {
                worker.close();
                producer.close();
            }
        }
    }

    @Test
    void threeNodesProcessSingularTopicWithoutPerKeyOverlap() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             HikariDataSource pool1 = db.newPool(8);
             HikariDataSource pool2 = db.newPool(8);
             HikariDataSource pool3 = db.newPool(8)) {

            Set<String> activeKeys = ConcurrentHashMap.newKeySet();
            AtomicInteger overlaps = new AtomicInteger();
            AtomicInteger processed = new AtomicInteger();
            Set<String> nodesThatProcessed = ConcurrentHashMap.newKeySet();

            List<Varde> nodes = new ArrayList<>();
            HikariDataSource[] pools = {pool1, pool2, pool3};
            for (int i = 0; i < 3; i++) {
                String nodeName = "cluster-node-" + (i + 1);
                Varde node = Varde.builder(pools[i])
                    .nodeName(nodeName)
                    .migrateSchema(false)
                    .heartbeatInterval(Duration.ofMillis(200))
                    .nodeLease(Duration.ofSeconds(3))
                    .handler(new ClusterSingularTopic() {
                        @Override
                        public void configure(TopicOptions.Builder o) {
                            o.ordering(Ordering.SINGULAR)
                                .concurrency(4)
                                .batchSize(10)
                                .pollInterval(Duration.ofMillis(30));
                        }

                        @Override
                        public Decision handle(Task<String> task) throws Exception {
                            if (!activeKeys.add(task.identifier())) {
                                overlaps.incrementAndGet();
                            }
                            try {
                                nodesThatProcessed.add(nodeName);
                                Thread.sleep(2);
                                processed.incrementAndGet();
                            } finally {
                                activeKeys.remove(task.identifier());
                            }
                            return Decision.success();
                        }
                    })
                    .build();
                node.start();
                nodes.add(node);
            }

            try {
                // Push 240 tasks across 40 distinct identifiers via node 1
                List<TaskDraft<String>> batch = new ArrayList<>(240);
                for (int i = 0; i < 240; i++) {
                    batch.add(TaskDraft.of(CLUSTER_SINGULAR_TOPIC, "customer-" + (i % 40), "payload-" + i));
                }
                nodes.getFirst().pushAll(batch);

                long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                while (System.nanoTime() < deadline && processed.get() < 240) {
                    Thread.sleep(25);
                }

                assertThat(processed.get()).isEqualTo(240);
                assertThat(overlaps.get()).isZero();
                // More than one node took part
                assertThat(nodesThatProcessed.size()).isGreaterThanOrEqualTo(2);
            } finally {
                for (Varde n : nodes) {
                    n.close();
                }
            }
        }
    }
}
