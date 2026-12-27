package com.example.shop;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;

import com.example.shop.OrderFlow.Order;
import com.example.shop.OrderFlow.Packed;
import com.example.shop.ShippedOrders.Shipped;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.workflow.StepFailedException;
import io.github.khopland.varde.workflow.StepOptions;
import io.github.khopland.varde.workflow.Workflow;
import io.github.khopland.varde.workflow.WorkflowHandler;

import org.springframework.aot.hint.annotation.RegisterReflectionForBinding;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;

@Configuration
@RegisterReflectionForBinding({Packed.class, Payments.Receipt.class}) // what only the steps know, for a native image
class OrderFlowConfiguration {

    /** Trying again does not help. */
    static final class Refused extends RuntimeException {
        private static final long serialVersionUID = 1L;

        Refused(String why) {
            super(why);
        }
    }

    private static final StepOptions RESERVING = StepOptions.defaults()
        .retry(RetryPolicy.standard().deadLetterWhen(e -> e instanceof Refused));

    private static final StepOptions CHARGING = StepOptions.defaults()
        .retry(RetryPolicy.exponential(Duration.ofMillis(200), Duration.ofSeconds(5)).attempts(20)
            .deadLetterWhen(e -> e instanceof Refused))
        .timeout(Duration.ofSeconds(5));

    /**
     * Stop the application at any point and start it again: each order goes on where it was. When a step fails for good, what
     * the steps before it have done is undone, the last one first.
     */
    @Bean
    WorkflowHandler<Order, String> orderFlow(Payments payments, JdbcTemplate jdbc, ShippedOrders shippedOrders) {
        return Workflow.forSpec(OrderFlow.class).method((order, flow) -> {
            // SQL in the transaction that records the step, so the piece is taken exactly once
            try {
                flow.transactVoid("reserve", RESERVING, conn -> {
                    if (update(conn, "UPDATE stock SET pieces = pieces - 1 WHERE product = ? AND pieces > 0", order.product()) == 0) {
                        throw new Refused("Sold out");
                    }
                    status(conn, order, "RESERVED");
                });
            } catch (StepFailedException e) {
                flow.step("refuse", () -> jdbc.update("UPDATE orders SET status = 'REFUSED' WHERE id = ?", order.id()));
                throw e;
            }
            // An undo step may run again too, so it gives the piece back only if the order has not been refused yet
            flow.compensate("release", () -> jdbc.update("""
                WITH refused AS (UPDATE orders SET status = 'REFUSED' WHERE id = ? AND status <> 'REFUSED' RETURNING product)
                UPDATE stock SET pieces = pieces + 1 FROM refused WHERE stock.product = refused.product""", order.id()));

            // A call to someone else may happen again after a crash. The key is the same each time, so they charge only once
            Payments.Receipt receipt = flow.step("charge", CHARGING, () -> payments.charge(flow.idempotencyKey(), order.cents()));
            flow.compensate("refund", () -> payments.refund(receipt));
            flow.transactVoid("paid", conn -> status(conn, order, "PAID"));

            // Holds no thread and no connection while it waits. If the warehouse never packs the order, it is undone
            flow.push("ask-warehouse", Warehouse.pack(flow.runId(), order));
            Packed packed = flow.await("packed", Packed.class, Duration.ofDays(2));

            // Published if and only if this step commits
            flow.transactVoid("ship", conn -> {
                status(conn, order, "SHIPPED");
                shippedOrders.on(conn).append(order.id(), new Shipped(order.product(), order.cents(), packed.parcel()));
            });
            flow.push("tell-customer", TaskDraft.of(CustomerMail.class, order.id(),
                new CustomerMail.Mail(order.email(), "Your parcel " + packed.parcel() + " is on its way")));
            return packed.parcel();
        });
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
