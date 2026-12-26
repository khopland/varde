package com.example.orders;

import static io.restassured.RestAssured.given;
import static io.restassured.RestAssured.when;
import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.is;

import java.time.Duration;

import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.quarkus.junit.VardeTest;
import io.github.khopland.varde.workflow.RunHandle;
import io.github.khopland.varde.workflow.RunOutcome;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowTester;

import io.quarkus.test.junit.QuarkusTest;
import io.restassured.http.ContentType;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

/** {@code @VardeTest} gives the application an embedded Postgres and a {@link VardeTester}, and resets Varde after each method. */
@QuarkusTest
@VardeTest(processing = VardeTest.Processing.MANUAL)
class OrdersTest {

    @Inject
    ReceiptHandler receipts;

    @Inject
    DailyReport daily;

    @Inject
    VardeTester varde;

    @Inject
    WorkflowTester flows;

    @Inject
    VardeWorkflows workflows;

    private static void place(String id, int cents, int status) {
        given().contentType(ContentType.JSON).body(new Order(id, "ada@example.com", cents))
            .when().post("/orders").then().statusCode(status);
    }

    @Test
    void anOrderIsFulfilledAndThenItsReceiptIsSent() {
        place("o-1", 4200, 204);
        when().get("/orders/o-1").then().body(is("PENDING"));

        varde.drain(OrderFulfillment.Topic.class);
        when().get("/orders/o-1").then().body(is("FULFILLED"));
        assertThat(receipts.sent()).doesNotContain("o-1");

        varde.drain(ReceiptHandler.class);
        assertThat(receipts.sent()).contains("o-1");
        assertThat(varde.lineage(OrderFulfillment.Topic.class, "o-1")).hasSize(2);
    }

    @Test
    void anOrderThatIsRolledBackLeavesNoTask() {
        place("o-2", 0, 500);
        when().get("/orders/o-2").then().statusCode(404);
        varde.assertNothingPushed(OrderFulfillment.Topic.class);
    }

    @Test
    void aReturnIsRefundedWhenTheParcelComes() {
        RunHandle<Returns.Refund> run = workflows.start(Returns.Return.class, "o-3", new Order("o-3", "ada@example.com", 4200));
        run.signal(new Returns.Received(false));
        assertThat(flows.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>(new Returns.Refund(2100)));
    }

    @Test
    void aReturnWithoutAParcelEndsAfterAMonth() {
        RunHandle<Returns.Refund> run = workflows.start(Returns.Return.class, "o-4", new Order("o-4", "ada@example.com", 4200));
        assertThat(flows.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>(new Returns.Refund(0)));
    }

    @Test
    void theReportIsMadeWhenItsTimeComes() {
        varde.advanceClock(Duration.ofDays(1));
        varde.drain("scheduled.daily-report");
        assertThat(daily.reports()).isNotEmpty();
    }

    @Test
    void theDashboardAndTheHealthCheckAnswer() {
        when().get("/varde/api/topics").then().statusCode(200)
            .body("name", hasItems("order-fulfillment", "receipt", "scheduled.daily-report"));
        when().get("/q/health/ready").then().statusCode(200).body("checks.name", hasItems("Varde"));
    }
}
