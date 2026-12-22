package io.github.khopland.varde;

import java.util.Collection;
import java.util.Iterator;
import java.util.List;

/**
 * Groups multiple topic handlers ({@link TopicHandler}, {@link KeyTopicHandler},
 * {@link BatchTopicHandler}, {@link PipelineHandler}, or extension-handled {@link TopicSpec}s) so
 * one factory method or Spring {@code @Bean} can register a cohesive set of related topics together.
 *
 * {@snippet :
 * @Bean
 * TopicHandlers orderTopics(OrderService orders) {
 *     return TopicHandlers.of(
 *         Pipeline.forTopic(ValidateOrder.class).withEach(orders::validate).sameKey(PersistOrder.class).build(),
 *         TopicHandler.forTopic(PersistOrder.class).configure(opts -> opts.batchSize(50)).handle(orders::persist)
 *     );
 * }
 * }
 */
public record TopicHandlers(List<TopicSpec<?>> asList) implements Iterable<TopicSpec<?>> {

    public TopicHandlers {
        asList = List.copyOf(asList);
    }

    /** Creates a group from the given handlers in declaration order. */
    public static TopicHandlers of(TopicSpec<?>... handlers) {
        return new TopicHandlers(List.of(handlers));
    }

    /** Creates a group from the given collection of handlers in iteration order. */
    public static TopicHandlers of(Collection<? extends TopicSpec<?>> handlers) {
        return new TopicHandlers(List.copyOf(handlers));
    }

    public int size() {
        return asList.size();
    }

    public boolean isEmpty() {
        return asList.isEmpty();
    }

    @Override
    public Iterator<TopicSpec<?>> iterator() {
        return asList.iterator();
    }
}
