package com.example.shop;

import java.sql.Connection;
import java.sql.SQLException;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicRef;

import org.springframework.stereotype.Component;

/** Gets the orders that could not be charged however often it was tried. Varde pushes them here, see {@link Checkout#configure}. */
@Component
public class Refusal implements TopicHandler<Order> {

    public static final TopicRef<Order> TOPIC = TopicRef.of("refusal", Order.class);

    /** Gives the piece back, unless the order is paid or refused already. */
    static void refuse(Connection conn, Order order) throws SQLException {
        Sql.update(conn, """
            WITH refused AS (UPDATE orders SET status = 'REFUSED' WHERE id = ? AND status = 'RESERVED' RETURNING product)
            UPDATE stock s SET pieces = s.pieces + 1 FROM refused r WHERE s.product = r.product""", order.id());
    }

    @Override
    public TopicRef<Order> topic() {
        return TOPIC;
    }

    @Override
    public Decision handle(Task<Order> task) {
        task.onCommit(conn -> refuse(conn, task.payload()));
        return Decision.success();
    }
}
