package io.github.khopland.varde.quarkus.deployment;

import static io.github.khopland.varde.quarkus.deployment.TestApp.await;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicHandlers;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.quarkus.VardeTask;

import io.quarkus.test.QuarkusExtensionTest;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.context.RequestScoped;
import jakarta.enterprise.event.Event;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.event.TransactionPhase;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import jakarta.persistence.Entity;
import jakarta.persistence.EntityManager;
import jakarta.persistence.Id;
import jakarta.transaction.TransactionManager;
import jakarta.transaction.Transactional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** Handlers of every kind, and tasks that commit with the application's own data. */
class TasksTest {
    @RegisterExtension
    static final QuarkusExtensionTest APP = TestApp.with()
        .overrideConfigKey("quarkus.hibernate-orm.schema-management.strategy", "drop-and-create")
        .overrideRuntimeConfigKey("mail.topic", "mail");

    static final List<String> SEEN = new CopyOnWriteArrayList<>();
    static final TopicRef<Placed> PLACED = TopicRef.of("placed", Placed.class);

    record Placed(String id, List<String> lines) {}

    record Mail(String to) {}

    record Announced(String id) {}

    @VardeName("audited")
    interface Audited extends TopicSpec<Mail> {}

    @Entity(name = "Shipment")
    public static class Shipment {
        @Id
        public String id;

        public Shipment() {}

        Shipment(String id) {
            this.id = id;
        }
    }

    @RequestScoped
    static class PerRequest {
        private int count;

        int next() {
            return ++count;
        }
    }

    /** With a normal scope, so CDI gives Varde a client proxy. */
    @ApplicationScoped
    static class PlainHandler implements TopicHandler<Mail> {
        @Inject
        PerRequest request;

        @Override
        public Decision handle(Task<Mail> task) {
            SEEN.add("plain:" + task.payload().to() + ":" + request.next());
            return Decision.success();
        }
    }

    @ApplicationScoped
    static class BatchHandler implements BatchTopicHandler<Mail> {
        @Inject
        PerRequest request;

        @Override
        public Map<Long, Decision> handle(List<Task<Mail>> tasks) {
            tasks.forEach(task -> SEEN.add("batch:" + task.payload().to() + ":" + request.next()));
            return Map.of();
        }
    }

    @VardeName("produced-1")
    interface First extends TopicSpec<Mail> {}

    @VardeName("produced-2")
    interface Second extends TopicSpec<Mail> {}

    static class Producers {
        @Produces
        @Singleton // a record can't have a client proxy
        TopicHandlers handlers() {
            return TopicHandlers.of(handler(First.class, "first"), handler(Second.class, "second"));
        }

        private static TopicHandler<Mail> handler(Class<? extends TopicSpec<Mail>> topic, String name) {
            return TopicHandler.forTopic(topic, task -> {
                SEEN.add(name + ":" + task.payload().to());
                return Decision.success();
            });
        }
    }

    /** Its handler method is inherited by a bean. */
    abstract static class Base {
        @VardeTask(name = "inherited")
        void inherited(Mail mail) {
            SEEN.add("inherited:" + mail.to() + ":" + suffix());
        }

        abstract String suffix();
    }

    static class Inheriting extends Base {
        @Override
        String suffix() {
            return "child";
        }
    }

    /** Has no scope of its own, and nothing injects it. */
    static class NoScope {
        @VardeTask(name = "${mail.topic}")
        Decision mail(Mail mail) {
            SEEN.add("mail:" + mail.to());
            return mail.to().equals("nobody") ? Decision.filtered("no address") : Decision.success();
        }

        @VardeTask(Audited.class)
        void audited(Task<Mail> task, Mail mail) {
            SEEN.add("audited:" + task.identifier() + ":" + mail.to());
        }

        @VardeTask(name = "nothing", maxAttempts = 3, executionTimeout = "40s", concurrency = 4)
        void nothing() {
            SEEN.add("nothing");
        }
    }

    @ApplicationScoped
    static class Orders {
        @Inject
        Varde varde;
        @Inject
        EntityManager entities;
        @Inject
        PerRequest request;
        @Inject
        Event<Announced> events;

        @VardeTask(name = "placed", concurrency = 2)
        @Transactional
        void ship(Placed order, Task<Placed> task) {
            entities.persist(new Shipment(order.id()));
            SEEN.add("placed:" + order.id() + ":" + order.lines() + ":" + request.next());
            if (order.id().startsWith("bad") && SEEN.stream().filter(seen -> seen.startsWith("placed:" + order.id())).count() == 1) {
                throw new IllegalStateException("fails once");
            }
        }

        @Transactional
        void place(String id, boolean fail) {
            entities.persist(new Shipment("order-" + id));
            varde.push(PLACED, id, new Placed(id, List.of("a", "b")));
            if (fail) {
                throw new IllegalArgumentException("rolled back");
            }
        }

        @Transactional
        void placeAndAnnounce(String id) {
            place(id, false);
            events.fire(new Announced(id));
        }

        void committed(@Observes(during = TransactionPhase.AFTER_SUCCESS) Announced event) {
            varde.push(PlainHandler.class, event.id(), new Mail("after-" + event.id()));
        }

        @Transactional
        void pauseAndPush() {
            entities.persist(new Shipment("admin"));
            entities.flush();
            varde.admin().topic("placed").pause("test", "me");
            varde.admin().topic("placed").resume();
            varde.push(PLACED, "after-admin", new Placed("after-admin", List.of()));
        }

        @Transactional
        long shipments(String id) {
            return entities.createQuery("select count(s) from Shipment s where s.id = :id", Long.class)
                .setParameter("id", id).getSingleResult();
        }
    }

    @Inject
    Orders orders;
    @Inject
    Varde varde;
    @Inject
    TransactionManager transactions;

    @Test
    void aTaskCommitsWithTheEntityAndItsMethodRunsInATransaction() {
        orders.place("1", false);
        await("shipped", () -> orders.shipments("1") == 1);
        assertThat(orders.shipments("order-1")).isEqualTo(1);
        assertThat(SEEN).contains("placed:1:[a, b]:1");
    }

    @Test
    void aTaskRollsBackWithTheEntity() {
        assertThatThrownBy(() -> orders.place("2", true)).hasMessage("rolled back");
        assertThat(orders.shipments("order-2")).isZero();
        assertThat(varde.admin().searchByIdentifier("2", 10)).isEmpty();
    }

    @Test
    void aFailedRunRollsBackAndIsTriedAgain() {
        orders.place("bad1", false);
        await("shipped", () -> orders.shipments("bad1") == 1);
        assertThat(SEEN.stream().filter(seen -> seen.startsWith("placed:bad1"))).hasSize(2);
    }

    @Test
    void aPushAfterCommitCommitsByItself() {
        orders.placeAndAnnounce("5");
        await("announced", () -> SEEN.contains("plain:after-5:1"));
    }

    @Test
    void theAdminApiCanBeUsedInATransaction() {
        orders.pauseAndPush();
        await("shipped", () -> orders.shipments("after-admin") == 1);
        assertThat(orders.shipments("admin")).isEqualTo(1);
    }

    @Test
    void aPushIsRefusedWhenTheTransactionCanOnlyRollBack() throws Exception {
        transactions.begin();
        transactions.setRollbackOnly();
        try {
            assertThatThrownBy(() -> varde.push(PLACED, "marked", new Placed("marked", List.of()))).isInstanceOf(VardeException.class);
        } finally {
            transactions.rollback();
        }
    }

    @Test
    void handlersOfEveryKindRunEachInARequestContextOfItsOwn() {
        varde.push(PlainHandler.class, "p1", new Mail("p1"));
        varde.push(PlainHandler.class, "p2", new Mail("p2"));
        varde.push(BatchHandler.class, "b1", new Mail("b1"));
        varde.push(First.class, "x", new Mail("x"));
        varde.push(Second.class, "y", new Mail("y"));
        await(SEEN, () -> SEEN.containsAll(List.of("plain:p1:1", "plain:p2:1", "batch:b1:1", "first:x", "second:y")));
    }

    @Test
    void methodsOfEveryShapeRun() {
        varde.push(TopicRef.of("inherited", Mail.class), "i", new Mail("i"));
        varde.push(TopicRef.of("mail", Mail.class), "m", new Mail("m"));
        varde.push(Audited.class, "a-1", new Mail("a"));
        varde.push(TaskDraft.of(TopicRef.of("nothing", Void.class), "n", null));
        await(SEEN, () -> SEEN.containsAll(List.of("inherited:i:child", "mail:m", "audited:a-1:a", "nothing")));
    }

    @Test
    void aMethodsOptionsApply() {
        TopicOptions options = Objects.requireNonNull(((VardeEngine) varde).registeredTopicOptions("nothing"));
        assertThat(options.retryPolicy().maxAttempts()).isEqualTo(3);
        assertThat(options.executionTimeout()).isEqualTo(Duration.ofSeconds(40));
        assertThat(options.concurrency()).isEqualTo(4);
    }
}
