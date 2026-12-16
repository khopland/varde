package com.example.quickstart;

import java.sql.PreparedStatement;
import java.time.Year;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicFamily;

import org.springframework.stereotype.Component;

/**
 * Worker handlers running on Java 25 virtual threads (holding no DB connection during business
 * logic), committing domain state changes atomically with task completion via {@code task.onCommit}
 * and chaining downstream tasks via {@code ScopedValue}-backed {@code TopicScope} handles.
 */
@Component
public class OrderHandlers {

    private final Topic<Void> orderNotification;
    private final TopicFamily<Year, Void> yearlyArchive;
    private final List<String> notificationsSent = new CopyOnWriteArrayList<>();
    private final List<String> archivedOrders = new CopyOnWriteArrayList<>();

    public OrderHandlers(Topic<Void> orderNotification, TopicFamily<Year, Void> yearlyArchive) {
        this.orderNotification = orderNotification;
        this.yearlyArchive = yearlyArchive;
    }

    public List<String> notificationsSent() {
        return notificationsSent;
    }

    public List<String> archivedOrders() {
        return archivedOrders;
    }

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
        // Automatically staged onto the current task via TopicScope — commits atomically with full lineage!
        orderNotification.sameKey();
        yearlyArchive.at(Year.now()).push(order.orderId());
        return Decision.success();
    }

    public Decision handleOrderNotification(Task<Void> task) {
        notificationsSent.add(task.identifier());
        return Decision.success();
    }

    public Decision handleYearlyArchive(Year year, Task<Void> task) {
        archivedOrders.add(year + ":" + task.identifier());
        return Decision.success();
    }
}
