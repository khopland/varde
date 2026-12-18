package io.github.khopland.varde;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;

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
public final class TopicHandlers implements Iterable<TopicSpec<?>> {

    private final List<TopicSpec<?>> handlers;

    private TopicHandlers(List<TopicSpec<?>> handlers) {
        this.handlers = Collections.unmodifiableList(handlers);
    }

    /** Creates a group from the given handlers in declaration order. */
    public static TopicHandlers of(TopicSpec<?>... handlers) {
        Objects.requireNonNull(handlers, "handlers");
        List<TopicSpec<?>> copy = new ArrayList<>(handlers.length);
        for (TopicSpec<?> h : handlers) {
            copy.add(Objects.requireNonNull(h, "handler"));
        }
        return new TopicHandlers(copy);
    }

    /** Creates a group from the given collection of handlers in iteration order. */
    public static TopicHandlers of(Collection<? extends TopicSpec<?>> handlers) {
        Objects.requireNonNull(handlers, "handlers");
        List<TopicSpec<?>> copy = new ArrayList<>(handlers.size());
        for (TopicSpec<?> h : handlers) {
            copy.add(Objects.requireNonNull(h, "handler"));
        }
        return new TopicHandlers(copy);
    }

    /** Unmodifiable view of the handlers in this group. */
    public List<TopicSpec<?>> asList() {
        return handlers;
    }

    public int size() {
        return handlers.size();
    }

    public boolean isEmpty() {
        return handlers.isEmpty();
    }

    @Override
    public Iterator<TopicSpec<?>> iterator() {
        return handlers.iterator();
    }
}
