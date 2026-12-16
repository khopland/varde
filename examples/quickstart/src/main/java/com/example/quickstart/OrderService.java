package com.example.quickstart;

import io.github.khopland.varde.Topic;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Producer service demonstrating transactional push via a typed {@link Topic} handle: the domain
 * write and Varde task enqueue share the exact same Spring {@code @Transactional} Postgres connection.
 */
@Service
public class OrderService {

    private final JdbcTemplate jdbc;
    private final Topic<Topics.OrderPlaced> orderFulfillment;

    public OrderService(JdbcTemplate jdbc, Topic<Topics.OrderPlaced> orderFulfillment) {
        this.jdbc = jdbc;
        this.orderFulfillment = orderFulfillment;
    }

    @Transactional
    public void placeOrder(String orderId, String customerEmail, int amountCents, boolean simulateRollback) {
        jdbc.update(
            "INSERT INTO demo_orders (id, customer_email, amount_cents, status) VALUES (?, ?, ?, 'PENDING')",
            orderId, customerEmail, amountCents
        );
        // Shares the active Spring @Transactional connection — rolls back atomically if the tx fails!
        orderFulfillment.push(orderId, new Topics.OrderPlaced(orderId, customerEmail, amountCents));
        if (simulateRollback) {
            throw new IllegalStateException("Simulated business failure after push");
        }
    }
}
