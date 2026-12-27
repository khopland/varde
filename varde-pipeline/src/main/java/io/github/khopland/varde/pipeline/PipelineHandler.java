package io.github.khopland.varde.pipeline;

import java.util.List;
import java.util.Map;

import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;

/**
 * Handler SPI for a topic whose work is built as a sequence of named steps, some per task and some
 * shared by the whole claimed batch.
 *
 * <p>Implement this interface directly on a class (for example a Spring {@code @Component}), or build
 * one inline for a {@link TopicRef} with {@link Pipeline#forTopic(TopicRef)}:
 *
 * {@snippet :
 * @Component
 * public class OrdersHandler implements PipelineHandler<Order> {
 *     @Override
 *     public void configure(TopicOptions.Builder options) {
 *         options.batchSize(100);
 *     }
 *
 *     @Override
 *     public Pipeline<Order> pipeline(Pipeline.Builder<Order> steps) {
 *         return steps
 *             .withEach("validate", (task, _) -> task.payload().cents() > 0
 *                 ? Decision.success() : Decision.filtered("empty order"))
 *             .prefetch("customers", (tasks, ctx) -> ctx.register(Customers.class, customers.findAll(tasks)))
 *             .sendAtEnd(AuditSender.class, (task, _) -> new AuditEvent(task.idempotencyKey()))
 *             .withEach("persist", (task, ctx) -> {
 *                 Customer c = ctx.require(Customers.class).get(task.payload().customerId());
 *                 task.onCommit(conn -> save(conn, task.payload(), c));
 *                 return Decision.success();
 *             })
 *             .build();
 *     }
 * }
 * }
 *
 * <p>{@link #pipeline(Pipeline.Builder)} is called once, when the handler is registered, so it
 * describes the steps and must not do the work itself. See {@link Pipeline} for how the steps run.
 *
 * <p>A pipeline topic is a batch topic: {@code concurrency} is the number of batches in flight, and
 * per-task steps run one task at a time within a batch. A retry starts again from the first step; use
 * {@link Task#once} for a call that must not be made again.
 *
 * @param <T> payload type
 */
public interface PipelineHandler<T> extends BatchTopicHandler<T> {

    /** Describes the steps of this pipeline. */
    Pipeline<T> pipeline(Pipeline.Builder<T> steps);

    @Override
    default Map<Long, Decision> handle(List<Task<T>> batch) {
        return Pipeline.of(this).handle(batch);
    }

    @Override
    default BatchHandler<T> asBatchHandler() {
        return Pipeline.of(this);
    }

    /**
     * Optional hook to customize this topic's {@link TopicOptions} starting from engine defaults.
     * External overrides (such as Spring Boot {@code varde.topics.<name>.*}) apply afterwards.
     */
    @Override
    default void configure(TopicOptions.Builder options) {}
}
