package com.example.shop;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.spring.test.VardeTest;
import io.github.khopland.varde.workflow.RunHandle;
import io.github.khopland.varde.workflow.RunStatus;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowTester;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(properties = "varde.ui.enabled=false")
@VardeTest
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class ShopTest {

    @Autowired
    OrderController orders;

    @Autowired
    VardeWorkflows workflows;

    @Autowired
    WorkflowTester runs;

    @Autowired
    VardeFeeds feeds;

    @Autowired
    VardeTester varde;

    @Autowired
    Payments payments;

    @Autowired
    JdbcTemplate jdbc;

    @Test
    void anOrderIsPaidPackedAndShipped() {
        int before = pieces("kettle");
        int charged = payments.charged();
        String id = orders.place(new OrderController.Request("kettle", "ada@example.com", 4_900)).id();

        assertThat(finish(id)).isEqualTo(RunStatus.COMPLETED);
        varde.assertPushed(CustomerMail.class, 1);
        assertThat(status(id)).isEqualTo("SHIPPED");
        assertThat(pieces("kettle")).isEqualTo(before - 1);
        assertThat(payments.charged()).isEqualTo(charged + 1);
        await().untilAsserted(() -> assertThat(shippedOrders()).contains(id));
    }

    @Test
    void aDeclinedCardGivesThePieceBack() {
        int before = pieces("kettle");
        String id = orders.place(new OrderController.Request("kettle", "ada@example.com", 200_000)).id();

        assertThat(finish(id)).isEqualTo(RunStatus.FAILED);
        assertThat(status(id)).isEqualTo("REFUSED");
        assertThat(pieces("kettle")).isEqualTo(before);
        varde.assertNothingPushed(CustomerMail.class);
        assertThat(shippedOrders()).doesNotContain(id);
    }

    @Test
    void theLastPieceIsSoldOnce() {
        String first = orders.place(new OrderController.Request("last-lamp", "ada@example.com", 900)).id();
        String second = orders.place(new OrderController.Request("last-lamp", "bob@example.com", 900)).id();

        assertThat(List.of(finish(first), finish(second))).containsExactlyInAnyOrder(RunStatus.COMPLETED, RunStatus.FAILED);
        assertThat(List.of(status(first), status(second))).containsExactlyInAnyOrder("SHIPPED", "REFUSED");
        assertThat(pieces("last-lamp")).isZero();
    }

    /** Lets the order and the warehouse work in turns. The clock moves so that a retry is due at once. */
    private RunStatus finish(String order) {
        RunHandle<String> run = workflows.run(OrderFlow.class, order).orElseThrow();
        while (!runs.drive(run).isTerminal()) {
            varde.drain(Warehouse.class);
            varde.advanceClock(Duration.ofSeconds(10));
        }
        return run.status();
    }

    private String shippedOrders() {
        URI address = URI.create("http://localhost/feeds/shipped-orders");
        return new String(feeds.serve(address.getPath(), address, null).orElseThrow().body(), StandardCharsets.UTF_8);
    }

    private String status(String order) {
        return jdbc.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, order);
    }

    private int pieces(String product) {
        return jdbc.queryForObject("SELECT pieces FROM stock WHERE product = ?", Integer.class, product);
    }
}
