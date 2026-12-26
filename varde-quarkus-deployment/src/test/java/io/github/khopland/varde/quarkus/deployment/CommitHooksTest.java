package io.github.khopland.varde.quarkus.deployment;

import static io.github.khopland.varde.quarkus.deployment.TestApp.await;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.quarkus.VardeCommitHooks;
import io.github.khopland.varde.quarkus.VardeTask;

import io.quarkus.test.QuarkusExtensionTest;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.persistence.Entity;
import jakarta.persistence.EntityManager;
import jakarta.persistence.Id;
import jakarta.transaction.Transactional;
import org.hibernate.SessionFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** Entities that are written as a task's outcome is. */
class CommitHooksTest {
    @RegisterExtension
    static final QuarkusExtensionTest APP = TestApp.with()
        .overrideConfigKey("quarkus.hibernate-orm.schema-management.strategy", "drop-and-create")
        .overrideRuntimeConfigKey("quarkus.varde.topics.hook.retry.max-attempts", "1");

    static final List<String> SEEN = new CopyOnWriteArrayList<>();

    @Entity(name = "Receipt")
    public static class Receipt {
        @Id
        public String id;
        public int revision;
    }

    @ApplicationScoped
    static class Jobs {
        @Inject
        SessionFactory sessions;
        @Inject
        EntityManager entities;

        @VardeTask(name = "hook")
        void hook(Task<String> task, String id) {
            task.onCommit(VardeCommitHooks.entityManager(sessions, manager -> {
                Receipt receipt = new Receipt();
                receipt.id = id;
                manager.persist(receipt);
                manager.flush();
                Receipt same = manager.find(Receipt.class, id);
                same.revision = 2;
                if (id.startsWith("bad")) {
                    manager.flush();
                    throw new IllegalStateException("fails after the write");
                }
            }));
            SEEN.add(id);
        }

        @Transactional
        List<Integer> revisions(String id) {
            return entities.createQuery("select r.revision from Receipt r where r.id = :id", Integer.class)
                .setParameter("id", id).getResultList();
        }
    }

    @Inject
    Varde varde;
    @Inject
    Jobs jobs;

    @Test
    void entitiesCommitWithTheTask() {
        varde.push(TopicRef.of("hook", String.class), "1", "good");
        await("the entity", () -> jobs.revisions("good").equals(List.of(2)));
    }

    @Test
    void entitiesRollBackWithTheTask() {
        varde.push(TopicRef.of("hook", String.class), "2", "bad");
        await("the dead letter", () -> varde.admin().topic("hook").stats().deadLetter() == 1);
        assertThat(jobs.revisions("bad")).isEmpty();
    }
}
