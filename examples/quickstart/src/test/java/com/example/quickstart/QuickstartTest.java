package com.example.quickstart;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Year;

import io.github.khopland.varde.KeyTopic;
import io.github.khopland.varde.KeyTopicFamily;
import io.github.khopland.varde.Topic;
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
    OrderHandlers orderHandlers;

    @Autowired
    QuickstartConfig config;

    @Autowired
    Topic<Topics.OrderPlaced> orderFulfillment;

    @Autowired
    KeyTopic orderNotification;

    @Autowired
    KeyTopicFamily<Year> yearlyArchive;

    @Autowired
    Topic<String> orderDigest;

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
        varde.assertNothingPushed(orderFulfillment);
    }

    @Test
    void committedOrderIsFulfilledAndChainsDownstreamTopicsAtomically() {
        orderService.placeOrder("ord-42", "ada@example.com", 4200, false);
        varde.assertPushed(orderFulfillment, 1);

        varde.drain(orderFulfillment);
        varde.drain(orderNotification);
        varde.drainAll(yearlyArchive);

        assertThat(jdbc.queryForObject("SELECT status FROM demo_orders WHERE id = 'ord-42'", String.class))
            .isEqualTo("FULFILLED");
        assertThat(orderHandlers.notificationsSent()).contains("ord-42");
        assertThat(orderHandlers.archivedOrders()).contains(Year.now() + ":ord-42");
        assertThat(varde.lineage(orderFulfillment, "ord-42")).hasSize(3);
    }

    @Test
    void recurringDigestFiresWhenTheClockMoves() {
        varde.advanceClock(Duration.ofMinutes(5).plusSeconds(1));
        varde.drain(orderDigest);

        assertThat(config.digestsSent()).contains("send-digest");
    }

    @Test
    void adminUiReportsUpAndExposesTopicFamiliesWithBearerToken() throws Exception {
        HttpClient client = HttpClient.newHttpClient();
        HttpResponse<String> health = client.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + uiServer.port() + "/api/health"))
                .header("Authorization", "Bearer quickstart-secret")
                .GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertThat(health.statusCode()).isEqualTo(200);
        assertThat(health.body()).contains("\"status\":\"UP\"");

        HttpResponse<String> families = client.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + uiServer.port() + "/api/families"))
                .header("Authorization", "Bearer quickstart-secret")
                .GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertThat(families.statusCode()).isEqualTo(200);
        assertThat(families.body())
            .contains("\"name\":\"order-archive\"")
            .contains("\"" + Year.now() + "\"");
    }
}
