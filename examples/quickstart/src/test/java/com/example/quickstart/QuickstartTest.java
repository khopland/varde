package com.example.quickstart;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.spring.test.VardeTest;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code @VardeTest} gives this test an embedded Postgres database, a movable clock and a
 * {@link VardeTester}, and resets Varde after each method, so all methods share one Spring context.
 */
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
@VardeTest
class QuickstartTest {

    @Autowired
    OrderService orders;

    @Autowired
    VardeTester varde;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    TransactionTemplate transactions;

    @LocalServerPort
    int port;

    @Test
    void anOrderIsFulfilledAndItsReceiptSent() {
        orders.placeOrder(new OrderPlaced("ord-42", "ada@example.com", 4_900));
        varde.assertPushed(Topics.ORDERS, 1);

        varde.drain(Topics.ORDERS);
        varde.drain(Topics.RECEIPTS);

        assertThat(status("ord-42")).isEqualTo("FULFILLED");
        varde.assertSucceeded(Topics.RECEIPTS, "ord-42");
        assertThat(varde.lineage(Topics.ORDERS, "ord-42")).hasSize(2);
    }

    @Test
    void anOrderThatIsRolledBackLeavesNoTask() {
        transactions.executeWithoutResult(transaction -> {
            orders.placeOrder(new OrderPlaced("ord-rollback", "bob@example.com", 500));
            transaction.setRollbackOnly();
        });

        assertThat(jdbc.queryForList("SELECT id FROM orders WHERE id = 'ord-rollback'")).isEmpty();
        varde.assertNothingPushed(Topics.ORDERS);
    }

    @Test
    void aFailedAttemptIsTriedAgain() {
        varde.failNext(Topics.ORDERS, 1);
        orders.placeOrder(new OrderPlaced("ord-retry", "cleo@example.com", 700));

        varde.drain(Topics.ORDERS); // skips the pause before the next attempt

        assertThat(status("ord-retry")).isEqualTo("FULFILLED");
    }

    @Test
    void theReportRunsWhenTheClockGetsThere() {
        varde.advanceClock(Duration.ofDays(1));
        varde.drain(Topics.DAILY_REPORT);

        varde.assertSucceeded(Topics.DAILY_REPORT, "all");
    }

    @Test
    void theApplicationServesOrdersAndTheDashboard() throws Exception {
        HttpRequest place = HttpRequest.newBuilder(uri("/orders"))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(
                "{\"orderId\": \"ord-http\", \"email\": \"dan@example.com\", \"amountCents\": 900}"))
            .build();
        assertThat(send(place).statusCode()).isEqualTo(202);
        assertThat(send(place).statusCode()).as("The same order again").isEqualTo(409);
        assertThat(send(HttpRequest.newBuilder(uri("/orders/unknown")).build()).statusCode()).isEqualTo(404);
        varde.drain(Topics.ORDERS);

        assertThat(send(HttpRequest.newBuilder(uri("/orders/ord-http")).build()).body()).contains("FULFILLED");
        assertThat(send(HttpRequest.newBuilder(uri("/varde/api/topics")).build()).body()).contains("\"name\":\"orders\"");
    }

    private String status(String order) {
        return jdbc.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, order);
    }

    private URI uri(String path) {
        return URI.create("http://localhost:" + port + path);
    }

    private static HttpResponse<String> send(HttpRequest request) throws IOException, InterruptedException {
        try (HttpClient client = HttpClient.newHttpClient()) {
            return client.send(request, HttpResponse.BodyHandlers.ofString());
        }
    }
}
