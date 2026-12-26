package com.example.orders;

import java.sql.PreparedStatement;

import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.quarkus.VardeTask;

import jakarta.enterprise.context.ApplicationScoped;

/** Fulfils each order, and then has a receipt sent. */
@ApplicationScoped
public class OrderFulfillment {

    /** Names the topic, and says what its tasks carry. */
    @VardeName("order-fulfillment")
    public interface Topic extends TopicSpec<Order> {}

    private final Varde varde;

    OrderFulfillment(Varde varde) {
        this.varde = varde;
    }

    @VardeTask(value = Topic.class, ordering = Ordering.SINGULAR, maxAttempts = 5)
    void fulfil(Order order, Task<Order> task) {
        // Call other systems here: no database connection is held
        task.onCommit(connection -> {
            try (PreparedStatement update = connection.prepareStatement("UPDATE orders SET status = 'FULFILLED' WHERE id = ?")) {
                update.setString(1, order.id());
                update.executeUpdate();
            }
        });
        // Is pushed when the task commits, together with the update
        varde.push(ReceiptHandler.class, order.id());
    }
}
