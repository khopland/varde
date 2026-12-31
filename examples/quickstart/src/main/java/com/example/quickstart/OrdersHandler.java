package com.example.quickstart;

import java.sql.PreparedStatement;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;

import org.springframework.stereotype.Component;

/** Fulfills orders. The starter finds every {@link TopicHandler} that is a bean. */
@Component
public class OrdersHandler implements TopicHandler<OrderPlaced> {

    @Override
    public TopicRef<OrderPlaced> topic() {
        return Topics.ORDERS;
    }

    /** One task at a time for each order, and up to 4 orders at once on this node. */
    @Override
    public void configure(TopicOptions.Builder options) {
        options.ordering(Ordering.SINGULAR).concurrency(4);
    }

    @Override
    public Decision handle(Task<OrderPlaced> task) {
        // Call other systems here: no database connection is held

        // The order's new status, the end of this task and the next task are committed together
        task.onCommit(conn -> {
            try (PreparedStatement ps = conn.prepareStatement("UPDATE orders SET status = 'FULFILLED' WHERE id = ?")) {
                ps.setString(1, task.payload().orderId());
                ps.executeUpdate();
            }
        });
        return Decision.next(Topics.RECEIPTS, task.identifier());
    }
}
