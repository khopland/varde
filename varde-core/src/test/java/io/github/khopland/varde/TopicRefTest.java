package io.github.khopland.varde;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class TopicRefTest {

    record OrderPlaced(String id) {}

    @Test
    void validatesTopicNames() {
        assertThat(TopicRef.of("orders", OrderPlaced.class).name()).isEqualTo("orders");
        assertThat(TopicRef.of("orders.v2", OrderPlaced.class).name()).isEqualTo("orders.v2");
        assertThat(TopicRef.keyOnly("notify_user-1").name()).isEqualTo("notify_user-1");

        assertThatIllegalArgumentException().isThrownBy(() -> TopicRef.of("", OrderPlaced.class));
        assertThatIllegalArgumentException().isThrownBy(() -> TopicRef.of("   ", OrderPlaced.class));
        assertThatIllegalArgumentException().isThrownBy(() -> TopicRef.of("bad name", OrderPlaced.class));
        assertThatIllegalArgumentException().isThrownBy(() -> TopicRef.of("-leading-dash", OrderPlaced.class));
    }

    @Test
    void equalityAndPayloadTypes() {
        TopicRef<OrderPlaced> a = TopicRef.of("orders", OrderPlaced.class);
        TopicRef<OrderPlaced> b = TopicRef.of("orders", TypeRef.of(OrderPlaced.class));
        assertThat(a).isEqualTo(b).hasSameHashCodeAs(b);

        TopicRef<List<OrderPlaced>> listRef = TopicRef.of("batch", new TypeRef<List<OrderPlaced>>() {});
        assertThat(listRef.payloadType().type()).isEqualTo(TypeRef.listOf(OrderPlaced.class).type());

        TopicRef<Map<String, OrderPlaced>> mapRef = TopicRef.of("map", new TypeRef<Map<String, OrderPlaced>>() {});
        assertThat(mapRef.payloadType().type()).isEqualTo(new TypeRef<Map<String, OrderPlaced>>() {}.type());

        TopicRef<Void> keyOnly = TopicRef.keyOnly("ping");
        assertThat(keyOnly.payloadType()).isEqualTo(TypeRef.of(Void.class));
    }

    @Test
    void theTypeOfAListEqualsTheOneInSource() {
        assertThat(TypeRef.listOf(OrderPlaced.class).type())
            .isEqualTo(new TypeRef<List<OrderPlaced>>() {}.type())
            .hasSameHashCodeAs(new TypeRef<List<OrderPlaced>>() {}.type());
    }
}
