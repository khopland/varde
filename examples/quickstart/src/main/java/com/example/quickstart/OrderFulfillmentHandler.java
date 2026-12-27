package com.example.quickstart;

import java.sql.PreparedStatement;
import java.time.Duration;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;

import org.springframework.stereotype.Component;

/**
 * Auto-discovered {@link TopicHandler} for topic {@code "order-fulfillment"} (derived from class
 * name). Runs on Java 25 virtual threads, commits domain SQL atomically with task completion via
 * {@code task.onCommit}, and chains to {@link OrderNotificationHandler} via {@code TopicScope}.
 */
@Component
public class OrderFulfillmentHandler implements TopicHandler<Topics.OrderPlaced> {

    public static final TopicRef<Topics.OrderPlaced> TOPIC = TopicRef.of("order-fulfillment", Topics.OrderPlaced.class);

    private final Varde varde;

    public OrderFulfillmentHandler(Varde varde) {
        this.varde = varde;
    }

    @Override
    public TopicRef<Topics.OrderPlaced> topic() {
        return TOPIC;
    }

    @Override
    public void configure(TopicOptions.Builder options) {
        options.ordering(Ordering.SINGULAR)
            .concurrency(4)
            .batchSize(10)
            .pollInterval(Duration.ofMillis(25));
    }

    @Override
    public Decision handle(Task<Topics.OrderPlaced> task) {
        Topics.OrderPlaced order = task.payload();
        task.onCommit(conn -> {
            try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE demo_orders SET status = 'FULFILLED' WHERE id = ?")) {
                ps.setString(1, order.orderId());
                ps.executeUpdate();
            }
        });
        // Automatically staged onto the current task via TopicScope — commits atomically with full lineage!
        varde.push(OrderNotificationHandler.TOPIC, order.orderId());
        return Decision.success();
    }
}
