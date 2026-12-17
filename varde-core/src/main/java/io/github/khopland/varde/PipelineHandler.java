package io.github.khopland.varde;

/**
 * Handler SPI for a topic whose work is easiest to read as a few named steps, some of them shared by
 * the whole claimed batch.
 *
 * {@snippet :
 * public class OrdersHandler implements PipelineHandler<Order> {
 *     record WithCustomer(Order order, Customer customer) {}
 *
 *     @Override
 *     public Pipeline<Order> pipeline(Stage<Order, Order> start) {
 *         return start
 *             .check((task, order) -> order.cents() > 0
 *                 ? Decision.success() : Decision.filtered("empty order"))
 *             .fetchAll(Order::customerId, customers::findAll,
 *                 WithCustomer::new, Decision.filtered("no customer"))
 *             .finish((task, x) -> {
 *                 task.onCommit(conn -> save(conn, x));
 *                 return Decision.success();
 *             });
 *     }
 * }
 * }
 *
 * <p>{@link #pipeline(Stage)} is called once, when the handler is registered, so it describes the steps
 * and must not do the work itself. See {@link Stage} for the steps and {@link Pipeline} for how they run.
 *
 * <p>A pipeline topic is a batch topic: {@code concurrency} is the number of batches in flight, and
 * per-task steps run one task at a time within a batch. A retry starts again from the first step; use
 * {@code WorkflowHandler} from {@code varde-flow} when finished steps must not run again.
 *
 * @param <T> payload type
 */
@FunctionalInterface
public interface PipelineHandler<T> extends TopicSpec<T> {

    /** Describes the steps, from {@code start} (whose value is the task's payload) to {@link Stage#finish}. */
    Pipeline<T> pipeline(Stage<T, T> start);

    /**
     * Optional hook to customize this topic's {@link TopicOptions} starting from engine defaults.
     */
    default void configure(TopicOptions.Builder options) {}
}
