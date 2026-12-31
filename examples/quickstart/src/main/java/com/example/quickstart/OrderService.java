package com.example.quickstart;

import io.github.khopland.varde.Varde;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OrderService {

    private final JdbcTemplate jdbc;
    private final Varde varde;

    public OrderService(JdbcTemplate jdbc, Varde varde) {
        this.jdbc = jdbc;
        this.varde = varde;
    }

    /** The order and its task are committed together, or neither is. */
    @Transactional
    public void placeOrder(OrderPlaced order) {
        jdbc.update("INSERT INTO orders (id, email, amount_cents, status) VALUES (?, ?, ?, 'PENDING')",
            order.orderId(), order.email(), order.amountCents());
        varde.push(Topics.ORDERS, order.orderId(), order);
    }
}
