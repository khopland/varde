package com.example.shop;

import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

import com.example.shop.OrderFlow.Order;
import com.example.shop.OrderFlow.Packed;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.workflow.VardeWorkflows;

import org.springframework.stereotype.Component;

/** Packs one piece of each product at a time, and tells the order when it is done. */
@Component
public class Warehouse implements TopicHandler<Warehouse.Request> {

    public record Request(UUID run) {}

    private final VardeWorkflows workflows;

    public Warehouse(VardeWorkflows workflows) {
        this.workflows = workflows;
    }

    static TaskDraft<Request> pack(UUID run, Order order) {
        return TaskDraft.of(Warehouse.class, order.product(), new Request(run));
    }

    @Override
    public void configure(TopicOptions.Builder options) {
        options.ordering(Ordering.SINGULAR).concurrency(4);
    }

    @Override
    public Decision handle(Task<Request> task) throws InterruptedException {
        Thread.sleep(ThreadLocalRandom.current().nextInt(10, 50));
        // Sent when this task completes, in the same transaction, so the order hears about it exactly once
        task.onCommit(conn -> workflows.on(conn).signal(task.payload().run(), new Packed("parcel-" + task.id())));
        return Decision.success();
    }
}
