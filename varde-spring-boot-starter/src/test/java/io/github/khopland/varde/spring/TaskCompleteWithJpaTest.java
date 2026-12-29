package io.github.khopland.varde.spring;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.junit.VardeAssertions;
import io.github.khopland.varde.junit.VardeExtension;
import jakarta.persistence.Entity;
import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.orm.jpa.JpaTransactionManager;
import org.springframework.orm.jpa.LocalContainerEntityManagerFactoryBean;
import org.springframework.orm.jpa.SharedEntityManagerCreator;
import org.springframework.orm.jpa.persistenceunit.PersistenceManagedTypes;
import org.springframework.orm.jpa.vendor.HibernateJpaVendorAdapter;
import org.springframework.transaction.support.TransactionTemplate;

/** {@link Task#complete} commits together with what Hibernate writes, which it only does as the transaction ends. */
class TaskCompleteWithJpaTest {

    private static final TopicRef<String> PAY = TopicRef.of("complete.jpa", String.class);
    private static final TopicRef<String> SHIP = TopicRef.of("complete.jpa.ship", String.class);

    @Entity(name = "PaidOrder")
    @Table(name = "paid_order")
    static class PaidOrder {
        @Id
        String id;
        String status;
        String receipt;
    }

    private final List<String> shipped = new CopyOnWriteArrayList<>();
    private final List<Integer> attempts = new CopyOnWriteArrayList<>();
    private LocalContainerEntityManagerFactoryBean factory;
    private EntityManager entities;
    private TransactionTemplate tx;
    private JdbcTemplate jdbc;

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(varde -> varde
        .transactionBinding(() -> new SpringTransactionBinding(ext().dataSource()).current())
        .topic(PAY, options -> options.retryPolicy(RetryPolicy.exponential(Duration.ofMillis(1), Duration.ofMillis(1))), this::pay)
        .topic(SHIP, task -> {
            shipped.add(task.identifier());
            return Decision.success();
        }));

    private VardeExtension ext() {
        return ext;
    }

    @BeforeEach
    void startHibernate() {
        jdbc = new JdbcTemplate(ext.dataSource());
        jdbc.execute("CREATE TABLE paid_order (id text PRIMARY KEY, status text NOT NULL, receipt text UNIQUE)");
        factory = new LocalContainerEntityManagerFactoryBean();
        factory.setDataSource(ext.dataSource());
        factory.setManagedTypes(PersistenceManagedTypes.of(PaidOrder.class.getName()));
        factory.setJpaVendorAdapter(new HibernateJpaVendorAdapter());
        factory.setJpaPropertyMap(Map.of("hibernate.hbm2ddl.auto", "none"));
        factory.afterPropertiesSet();
        EntityManagerFactory created = factory.getObject();
        entities = SharedEntityManagerCreator.createSharedEntityManager(created);
        tx = new TransactionTemplate(new JpaTransactionManager(created));
    }

    @AfterEach
    void stopHibernate() {
        factory.destroy();
    }

    private Decision pay(Task<String> task) {
        attempts.add(task.claimToken());
        tx.executeWithoutResult(_ -> {
            PaidOrder order = entities.find(PaidOrder.class, task.identifier());
            order.status = order.status + "+paid";
            // The first receipt is taken, which Postgres only says when Hibernate writes the order, after task.complete()
            order.receipt = task.failures() == 0 && task.payload().equals("fails once") ? "taken" : task.identifier();
            task.push(SHIP, task.identifier(), "x");
            task.complete();
        });
        return Decision.success();
    }

    private void run(String payload) {
        jdbc.update("INSERT INTO paid_order VALUES ('other', 'new', 'taken'), ('order-1', 'new', NULL)");
        ext.varde().push(PAY, "order-1", payload);
        ext.tester().drain(PAY);
        ext.tester().drain(SHIP);
        VardeAssertions.assertThat(ext).task(PAY, "order-1").succeeded();
        assertThat(jdbc.queryForObject("SELECT status || ' ' || receipt FROM paid_order WHERE id = 'order-1'", String.class))
            .isEqualTo("new+paid order-1");
        assertThat(shipped).containsExactly("order-1");
    }

    @Test
    void theEntityAndTheTaskCommitTogether() {
        run("x");
        assertThat(attempts).containsExactly(1);
    }

    @Test
    void whenHibernateCannotWriteTheTaskIsNotDone() {
        run("fails once");
        assertThat(attempts).containsExactly(1, 2);
    }
}
