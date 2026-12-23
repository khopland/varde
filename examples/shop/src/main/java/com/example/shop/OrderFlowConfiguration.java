package com.example.shop;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;

import com.example.shop.OrderFlow.Order;
import com.example.shop.OrderFlow.Packed;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.workflow.Workflow;
import io.github.khopland.varde.workflow.WorkflowDecision;
import io.github.khopland.varde.workflow.WorkflowHandler;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;

@Configuration
class OrderFlowConfiguration {

    /** Trying again does not help. */
    static final class Refused extends RuntimeException {
        private static final long serialVersionUID = 1L;

        Refused(String why) {
            super(why);
        }
    }

    /**
     * Stop the application at any point and start it again: each order goes on where it was. When a step fails for good, what
     * the steps before it have done is undone, the last one first.
     */
    @Bean
    WorkflowHandler<Order, String> orderFlow(Payments payments, JdbcTemplate jdbc) {
        return Workflow.forSpec(OrderFlow.class)
            // SQL in the transaction that records the step, so the piece is taken exactly once
            .transactVoid("reserve", (conn, run, _) -> {
                if (update(conn, "UPDATE stock SET pieces = pieces - 1 WHERE product = ? AND pieces > 0", run.input().product()) == 0) {
                    throw new Refused("Sold out");
                }
                status(conn, run.input(), "RESERVED");
            })
                .retry(RetryPolicy.standard().deadLetterWhen(e -> e instanceof Refused))
                .onError((run, _, error) -> {
                    jdbc.update("UPDATE orders SET status = 'REFUSED' WHERE id = ?", run.input().id());
                    return WorkflowDecision.fail(error.message());
                })
                // An undo step may run again too, so it gives the piece back only if the order has not been refused yet
                .compensate("release", (run, _) -> jdbc.update("""
                    WITH refused AS (UPDATE orders SET status = 'REFUSED' WHERE id = ? AND status <> 'REFUSED' RETURNING product)
                    UPDATE stock SET pieces = pieces + 1 FROM refused WHERE stock.product = refused.product""", run.input().id()))

            // A call to someone else may happen again after a crash. The key is the same each time, so they charge only once
            .step("charge", Payments.Receipt.class, (run, _) -> payments.charge(run.idempotencyKey(), run.input().cents()))
                .retry(RetryPolicy.exponential(Duration.ofMillis(200), Duration.ofSeconds(5)).attempts(20)
                    .deadLetterWhen(e -> e instanceof Refused))
                .timeout(Duration.ofSeconds(5))
                .compensate("refund", (run, ctx) -> payments.refund(ctx.require(run, Payments.Receipt.class)))
            .transactVoid("paid", (conn, run, _) -> status(conn, run.input(), "PAID"))

            // Holds no thread and no connection while it waits
            .push("ask-warehouse", (run, _) -> Warehouse.pack(run.id(), run.input()))
            .await("packed", Packed.class)
                .timeout(Duration.ofDays(2))
                .onTimeout((_, _) -> WorkflowDecision.fail("The warehouse never packed it"))

            .transactVoid("ship", (conn, run, _) -> status(conn, run.input(), "SHIPPED"))
            .sameKey("tell-customer", CustomerMail.class, (run, ctx) ->
                new CustomerMail.Mail(run.input().email(), "Your parcel " + ctx.require(run, Packed.class).parcel() + " is on its way"))
            .returns((run, ctx) -> ctx.require(run, Packed.class).parcel());
    }

    private static void status(Connection conn, Order order, String status) throws SQLException {
        update(conn, "UPDATE orders SET status = ? WHERE id = ?", status, order.id());
    }

    private static int update(Connection conn, String sql, String... values) throws SQLException {
        try (PreparedStatement statement = conn.prepareStatement(sql)) {
            for (int i = 0; i < values.length; i++) {
                statement.setString(i + 1, values[i]);
            }
            return statement.executeUpdate();
        }
    }
}
