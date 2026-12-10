package com.example.quickstart;

import java.sql.PreparedStatement;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;

import org.springframework.stereotype.Component;

/**
 * Worker handler running on Java 25 virtual threads (holding no DB connection during business logic),
 * committing domain state changes atomically with task completion via {@code task.onCommit(...)}.
 */
@Component
public class OrderHandlers {

    public Decision handleOrderFulfillment(Task<Topics.OrderPlaced> task) {
        Topics.OrderPlaced order = task.payload();
        // Perform external/non-DB work here, then commit the status transition atomically with task completion:
        task.onCommit(conn -> {
            try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE demo_orders SET status = 'FULFILLED' WHERE id = ?")) {
                ps.setString(1, order.orderId());
                ps.executeUpdate();
            }
        });
        return Decision.success();
    }
}
