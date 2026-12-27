package com.example.shop;

import java.util.concurrent.ThreadLocalRandom;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;

import org.springframework.stereotype.Component;

/** Packs one piece of each product at a time, first come, first served, and tells the customer. */
@Component
public class Warehouse implements TopicHandler<Order> {

    public static final TopicRef<Order> TOPIC = TopicRef.of("warehouse", Order.class);

    static TaskDraft<Order> pack(Order order) {
        return TaskDraft.of(TOPIC, order.product(), order);
    }

    @Override
    public TopicRef<Order> topic() {
        return TOPIC;
    }

    @Override
    public void configure(TopicOptions.Builder options) {
        options.ordering(Ordering.SINGULAR).concurrency(4);
    }

    @Override
    public Decision handle(Task<Order> task) throws InterruptedException {
        Order order = task.payload();
        String parcel = "parcel-" + task.id();
        Thread.sleep(ThreadLocalRandom.current().nextInt(10, 50));
        // Shipped if and only if this task completes
        task.onCommit(conn -> Sql.update(conn, "UPDATE orders SET status = 'SHIPPED' WHERE id = ?", order.id()));
        task.push(TaskDraft.of(CustomerMail.TOPIC, order.id(),
            new CustomerMail.Mail(order.email(), "Your parcel " + parcel + " is on its way")));
        return Decision.success();
    }
}
