package io.github.khopland.varde.feed.test;

import java.util.List;

import io.github.khopland.varde.feed.source.AckSource;
import io.github.khopland.varde.feed.source.Delivery;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Technology Compatibility Kit for {@link AckSource} implementations (RabbitMQ, SQS, etc.).
 */
@Experimental
public abstract class AckSourceTck<E, R> {

    protected abstract AckSource<E, R> newSource() throws Exception;

    protected abstract List<String> send(AckSource<E, R> source, int count) throws Exception;

    protected abstract String id(E entry);

    @Test
    void receivesAcksAndRemovesMessages() throws Exception {
        try (AckSource<E, R> source = newSource()) {
            source.open();
            String lane = source.partitions().getFirst();
            List<String> sent = send(source, 3);

            List<Delivery<E, R>> got = source.receive(lane, 10);
            assertThat(got.stream().map(d -> id(d.entry())).toList()).containsExactlyInAnyOrderElementsOf(sent);
            source.ack(lane, got.stream().map(Delivery::receipt).toList());

            assertThat(source.receive(lane, 10)).isEmpty();
        }
    }

    @Test
    void nackReturnsMessagesForRedelivery() throws Exception {
        try (AckSource<E, R> source = newSource()) {
            source.open();
            String lane = source.partitions().getFirst();
            List<String> sent = send(source, 2);

            List<Delivery<E, R>> first = source.receive(lane, 10);
            assertThat(first).hasSize(2);
            source.nack(lane, first.stream().map(Delivery::receipt).toList());

            List<Delivery<E, R>> second = source.receive(lane, 10);
            assertThat(second.stream().map(d -> id(d.entry())).toList()).containsExactlyInAnyOrderElementsOf(sent);
            source.ack(lane, second.stream().map(Delivery::receipt).toList());
        }
    }
}
