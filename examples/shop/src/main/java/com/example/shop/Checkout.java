package com.example.shop;

import java.time.Duration;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;

import org.springframework.stereotype.Component;

/** Charges the customer. Then the warehouse gets the order, or the shop gets the piece back. */
@Component
public class Checkout implements TopicHandler<Order> {

    public static final TopicRef<Order> TOPIC = TopicRef.of("checkout", Order.class);

    private final Payments payments;

    public Checkout(Payments payments) {
        this.payments = payments;
    }

    @Override
    public TopicRef<Order> topic() {
        return TOPIC;
    }

    /** An order that still could not be charged after 20 attempts becomes a dead letter, which the dashboard can run again. */
    @Override
    public void configure(TopicOptions.Builder options) {
        options.concurrency(16).executionTimeout(Duration.ofSeconds(5))
            .retryPolicy(RetryPolicy.exponential(Duration.ofMillis(200), Duration.ofSeconds(5)).attempts(20));
    }

    @Override
    public Decision handle(Task<Order> task) throws InterruptedException {
        Order order = task.payload();
        try {
            // A call to someone else may happen again after a crash. The key is the same each time, so they charge only once
            payments.charge(order.id(), order.cents());
        } catch (Payments.Declined e) {
            // Trying again does not help. This commits when the task completes, so the piece goes back exactly once
            task.onCommit(conn -> {
                Sql.update(conn, "UPDATE orders SET status = 'REFUSED' WHERE id = ?", order.id());
                Sql.update(conn, "UPDATE stock SET pieces = pieces + 1 WHERE product = ?", order.product());
            });
            return Decision.success();
        }
        // So do these two: a paid order always gets to the warehouse, and no order gets there twice
        task.onCommit(conn -> Sql.update(conn, "UPDATE orders SET status = 'PAID' WHERE id = ?", order.id()));
        task.push(Warehouse.pack(order));
        return Decision.success();
    }
}
