package io.github.khopland.varde;

/**
 * Handler SPI for a topic whose work is built as a sequence of named steps, some per task and some
 * shared by the whole claimed batch.
 *
 * <p>Implement this interface directly on a class (for example a Spring {@code @Component}), or build
 * one inline for a {@link TopicSpec} interface with {@link Pipeline#forTopic(Class)}:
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
 * {@code WorkflowHandler} from {@code varde-workflow} when finished steps must not run again.
 *
 * @param <T> payload type
 */
@FunctionalInterface
public interface PipelineHandler<T> extends TopicSpec<T> {

    /** Describes the steps of this pipeline. */
    Pipeline<T> pipeline(Pipeline.Builder<T> steps);

    /**
     * Optional hook to customize this topic's {@link TopicOptions} starting from engine defaults.
     * External overrides (such as Spring Boot {@code varde.topics.<name>.*}) apply afterwards.
     */
    default void configure(TopicOptions.Builder options) {}
}
