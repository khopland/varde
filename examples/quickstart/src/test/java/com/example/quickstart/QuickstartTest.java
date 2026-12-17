package com.example.quickstart;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.spring.test.VardeTest;
import io.github.khopland.varde.ui.VardeUiServer;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code @VardeTest} gives this test an embedded Postgres database, a movable clock and a
 * {@link VardeTester}, and resets Varde after each method, so all methods share one Spring context.
 */
@SpringBootTest(properties = {
    "varde.ui.enabled=true",
    "varde.ui.port=0",
    "varde.ui.bearer-token=quickstart-secret"
})
@VardeTest
class QuickstartTest {

    @Autowired
    OrderService orderService;

    @Autowired
    OrderNotificationHandler notificationHandler;

    @Autowired
    OrderDigestHandler digestHandler;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    VardeTester varde;

    @Autowired
    VardeUiServer uiServer;

    @BeforeEach
    void initSchema() {
        jdbc.execute("""
            CREATE TABLE IF NOT EXISTS demo_orders (
                id             text PRIMARY KEY,
                customer_email text NOT NULL,
                amount_cents   int NOT NULL,
                status         text NOT NULL
            )
            """);
    }

    @Test
    void rolledBackTransactionPushesNoTask() {
        assertThatThrownBy(() -> orderService.placeOrder("ord-rollback", "nobody@example.com", 500, true))
            .isInstanceOf(IllegalStateException.class);

        assertThat(jdbc.queryForObject("SELECT count(*) FROM demo_orders WHERE id = 'ord-rollback'", Integer.class))
            .isZero();
        varde.assertNothingPushed(OrderFulfillmentHandler.class);
    }

    @Test
    void committedOrderIsFulfilledAndChainsDownstreamTopicsAtomically() {
        orderService.placeOrder("ord-42", "ada@example.com", 4200, false);
        varde.assertPushed(OrderFulfillmentHandler.class, 1);

        varde.drain(OrderFulfillmentHandler.class);
        varde.drain(OrderNotificationHandler.class);

        assertThat(jdbc.queryForObject("SELECT status FROM demo_orders WHERE id = 'ord-42'", String.class))
            .isEqualTo("FULFILLED");
        assertThat(notificationHandler.notificationsSent()).contains("ord-42");
        assertThat(varde.lineage(OrderFulfillmentHandler.class, "ord-42")).hasSize(2);
    }

    @Test
    void recurringDigestFiresWhenTheClockMoves() {
        varde.advanceClock(Duration.ofMinutes(5).plusSeconds(1));
        varde.drain(OrderDigestHandler.class);

        assertThat(digestHandler.digestsSent()).contains("send-digest");
    }

    @Test
    void adminUiReportsUpAndListsTopicsWithBearerToken() throws Exception {
        HttpClient client = HttpClient.newHttpClient();
        HttpResponse<String> health = client.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + uiServer.port() + "/api/health"))
                .header("Authorization", "Bearer quickstart-secret")
                .GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertThat(health.statusCode()).isEqualTo(200);
        assertThat(health.body()).contains("\"status\":\"UP\"");

        HttpResponse<String> topics = client.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + uiServer.port() + "/api/topics"))
                .header("Authorization", "Bearer quickstart-secret")
                .GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertThat(topics.statusCode()).isEqualTo(200);
        assertThat(topics.body())
            .contains("\"name\":\"order-fulfillment\"")
            .contains("\"name\":\"order-notification\"")
            .contains("\"name\":\"order-digest\"");
    }
}
