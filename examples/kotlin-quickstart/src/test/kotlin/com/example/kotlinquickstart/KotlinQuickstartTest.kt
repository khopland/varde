package com.example.kotlinquickstart

import io.github.khopland.varde.junit.VardeTester
import io.github.khopland.varde.kotlin.minutes
import io.github.khopland.varde.spring.test.VardeTest
import io.github.khopland.varde.ui.VardeUiServer
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.jdbc.core.JdbcTemplate
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse

/**
 * `@VardeTest` gives this test an embedded Postgres database, a movable clock and a [VardeTester],
 * and resets Varde after each method, so all methods share one Spring context.
 */
@SpringBootTest(
    properties = [
        "varde.ui.enabled=true",
        "varde.ui.port=0",
        "varde.ui.bearer-token=quickstart-secret",
    ],
)
@VardeTest
class KotlinQuickstartTest {

    @Autowired lateinit var orderService: OrderService

    @Autowired lateinit var config: VardeConfig

    @Autowired lateinit var jdbc: JdbcTemplate

    @Autowired lateinit var varde: VardeTester

    @Autowired lateinit var uiServer: VardeUiServer

    @BeforeEach
    fun initSchema() {
        jdbc.execute(
            """
            CREATE TABLE IF NOT EXISTS demo_orders (
                id             text PRIMARY KEY,
                customer_email text NOT NULL,
                amount_cents   int NOT NULL,
                status         text NOT NULL
            )
            """.trimIndent(),
        )
    }

    @Test
    fun `a rolled back transaction pushes no task`() {
        assertThatThrownBy {
            orderService.placeOrder("ord-rollback", "nobody@example.com", 500, simulateRollback = true)
        }.isInstanceOf(IllegalStateException::class.java)

        assertThat(
            jdbc.queryForObject("SELECT count(*) FROM demo_orders WHERE id = 'ord-rollback'", Int::class.javaObjectType),
        ).isZero()
        varde.assertNothingPushed(Topics.ORDER_FULFILLMENT)
    }

    @Test
    fun `a committed order is fulfilled atomically with task completion`() {
        orderService.placeOrder("ord-42", "ada@example.com", 4200)
        varde.assertPushed(Topics.ORDER_FULFILLMENT, 1)

        varde.drain(Topics.ORDER_FULFILLMENT)

        assertThat(
            jdbc.queryForObject("SELECT status FROM demo_orders WHERE id = 'ord-42'", String::class.java),
        ).isEqualTo("FULFILLED")
    }

    @Test
    fun `the recurring digest fires when the clock moves`() {
        varde.advanceClock(5.minutes.plusSeconds(1))
        varde.drain(Topics.ORDER_DIGEST)

        assertThat(config.digestsSent()).contains("send-digest")
    }

    @Test
    fun `the admin ui reports up with the bearer token`() {
        val health = HttpClient.newHttpClient().send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:${uiServer.port()}/api/health"))
                .header("Authorization", "Bearer quickstart-secret")
                .GET()
                .build(),
            HttpResponse.BodyHandlers.ofString(),
        )

        assertThat(health.statusCode()).isEqualTo(200)
        assertThat(health.body()).contains("\"status\":\"UP\"")
    }
}
