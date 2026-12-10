package com.example.quickstart;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import javax.sql.DataSource;

import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.ui.VardeUiServer;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(
    classes = {QuickstartApplication.class, QuickstartTest.EmbeddedDbConfig.class},
    properties = {
        "varde.heartbeat-interval=250ms",
        "varde.node-lease=2s",
        "varde.manage-partitions=false",
        "varde.ui.enabled=true",
        "varde.ui.port=0",
        "varde.ui.bearer-token=quickstart-secret"
    }
)
@DirtiesContext
class QuickstartTest {

    @Autowired
    OrderService orderService;

    @Autowired
    QuickstartConfig config;

    @Autowired
    JdbcTemplate jdbc;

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
    void transactionalPushRollbackOnCommitFulfillmentRecurringDigestAndUiWorkEndToEnd() throws Exception {
        // 1) Rolled-back @Transactional method pushes ZERO Varde tasks
        assertThatThrownBy(() -> orderService.placeOrder("ord-rollback", "nobody@example.com", 500, true))
            .isInstanceOf(IllegalStateException.class);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM demo_orders WHERE id = 'ord-rollback'", Integer.class))
            .isZero();

        // 2) Committed @Transactional push fulfills order atomically via task.onCommit(...)
        orderService.placeOrder("ord-42", "ada@example.com", 4200, false);

        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        String status = "PENDING";
        while (System.nanoTime() < deadline && !"FULFILLED".equals(status)) {
            status = jdbc.queryForObject("SELECT status FROM demo_orders WHERE id = 'ord-42'", String.class);
            if (!"FULFILLED".equals(status)) {
                Thread.sleep(25);
            }
        }
        assertThat(status).isEqualTo("FULFILLED");

        // 3) Recurring schedule auto-fires and executes
        deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && config.digestsSent().isEmpty()) {
            Thread.sleep(25);
        }
        assertThat(config.digestsSent()).contains("send-digest");

        // 4) Admin UI reports UP with bearer-token auth
        HttpResponse<String> health = HttpClient.newHttpClient().send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + uiServer.port() + "/api/health"))
                .header("Authorization", "Bearer quickstart-secret")
                .GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertThat(health.statusCode()).isEqualTo(200);
        assertThat(health.body()).contains("\"status\":\"UP\"");
    }

    @TestConfiguration
    static class EmbeddedDbConfig {
        @Bean(destroyMethod = "close")
        EmbeddedVardePostgres.TestDatabase testDatabase() {
            return EmbeddedVardePostgres.createDatabase();
        }

        @Bean
        DataSource dataSource(EmbeddedVardePostgres.TestDatabase testDatabase) {
            return testDatabase.dataSource();
        }
    }
}
