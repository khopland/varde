package io.github.khopland.varde.extension;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.KeyTopicHandler;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.VardeSetupException;

import java.lang.reflect.Type;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SpecResolverTest {

    record OrderPlaced(String id) {}

    static final class OrderFulfillment implements TopicHandler<OrderPlaced> {
        @Override
        public Decision handle(Task<OrderPlaced> task) {
            return Decision.success();
        }
    }

    static final class OrderNotificationHandler implements KeyTopicHandler {
        @Override
        public Decision handle(String identifier) {
            return Decision.success();
        }
    }

    @VardeName("orders.v2")
    static final class RenamedOrdersTopic implements TopicHandler<OrderPlaced> {
        @Override
        public Decision handle(Task<OrderPlaced> task) {
            return Decision.success();
        }
    }

    static final class GenericPayloadTopic implements TopicHandler<List<OrderPlaced>> {
        @Override
        public Decision handle(Task<List<OrderPlaced>> task) {
            return Decision.success();
        }
    }

    abstract static class AbstractBaseHandler<X> implements TopicHandler<Map<String, X>> {}

    static final class ConcreteInheritedHandler extends AbstractBaseHandler<OrderPlaced> {
        @Override
        public Decision handle(Task<Map<String, OrderPlaced>> task) {
            return Decision.success();
        }
    }

    // Microservice split: shared spec interface + separate worker implementation
    interface SharedInvoiceTopic extends TopicSpec<OrderPlaced> {}

    static final class InvoiceWorker implements SharedInvoiceTopic, TopicHandler<OrderPlaced> {
        @Override
        public Decision handle(Task<OrderPlaced> task) {
            return Decision.success();
        }
    }

    @VardeName("shared.billing")
    interface NamedSharedBilling extends TopicSpec<String> {}

    static final class BillingWorker implements NamedSharedBilling, TopicHandler<String> {
        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    static final class HTTPRequestTopicHandler implements TopicHandler<String> {
        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    interface AmbiguousA extends TopicSpec<String> {}
    interface AmbiguousB extends TopicSpec<String> {}

    static final class AmbiguousWorker implements AmbiguousA, AmbiguousB, TopicHandler<String> {
        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    @Test
    void derivesKebabCaseNamesAndStripsConventionalSuffixes() {
        assertThat(SpecResolver.topicName(OrderFulfillment.class)).isEqualTo("order-fulfillment");
        assertThat(SpecResolver.topicName(OrderNotificationHandler.class)).isEqualTo("order-notification");
        assertThat(SpecResolver.topicName(HTTPRequestTopicHandler.class)).isEqualTo("http-request");
        assertThat(SpecResolver.deriveKebabName("Topic")).isEqualTo("topic");
        assertThat(SpecResolver.deriveKebabName("OrderV2Topic")).isEqualTo("order-v2");
    }

    @Test
    void honorsExplicitVardeNameAnnotation() {
        assertThat(SpecResolver.topicName(RenamedOrdersTopic.class)).isEqualTo("orders.v2");
        assertThat(SpecResolver.resolveTopic(RenamedOrdersTopic.class).payloadType())
            .isEqualTo(TypeRef.of(OrderPlaced.class));
    }

    @Test
    void resolvesGenericAndInheritedPayloadTypes() {
        SpecResolver.TopicDescriptor<List<OrderPlaced>> listDesc = SpecResolver.resolveTopic(GenericPayloadTopic.class);
        assertThat(listDesc.payloadType()).isEqualTo(new TypeRef<List<OrderPlaced>>() {});

        SpecResolver.TopicDescriptor<Map<String, OrderPlaced>> mapDesc = SpecResolver.resolveTopic(ConcreteInheritedHandler.class);
        assertThat(mapDesc.payloadType()).isEqualTo(new TypeRef<Map<String, OrderPlaced>>() {});

        SpecResolver.TopicDescriptor<Void> keyDesc = SpecResolver.resolveTopic(OrderNotificationHandler.class);
        assertThat(keyDesc.payloadType()).isEqualTo(TypeRef.of(Void.class));
    }

    @Test
    void prioritizesSharedSpecInterfaceOverWorkerClass() {
        assertThat(SpecResolver.topicName(SharedInvoiceTopic.class)).isEqualTo("shared-invoice");
        assertThat(SpecResolver.topicName(InvoiceWorker.class)).isEqualTo("shared-invoice");
        assertThat(SpecResolver.topicName(NamedSharedBilling.class)).isEqualTo("shared.billing");
        assertThat(SpecResolver.topicName(BillingWorker.class)).isEqualTo("shared.billing");
    }

    /** An application's own reusable base interface. */
    interface AuditedHandler<T> extends TopicHandler<T> {}

    static final class RefundHandler implements AuditedHandler<OrderPlaced> {
        @Override
        public Decision handle(Task<OrderPlaced> task) {
            return Decision.success();
        }
    }

    @Test
    void genericBaseInterfacesNeverNameATopic() {
        assertThat(SpecResolver.topicName(RefundHandler.class)).isEqualTo("refund");
        assertThat(SpecResolver.resolveTopic(RefundHandler.class).payloadType()).isEqualTo(TypeRef.of(OrderPlaced.class));
        assertThatThrownBy(() -> SpecResolver.resolveTopicRaw(AuditedHandler.class))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("SPI base interface");
    }

    @Test
    void rejectsAmbiguousMultipleSpecInterfacesAndSpiBaseInterfaces() {
        assertThatThrownBy(() -> SpecResolver.resolveTopicRaw(AmbiguousWorker.class))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("multiple unrelated");

        assertThatThrownBy(() -> SpecResolver.resolveTopicRaw(TopicHandler.class))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("SPI base interface");
    }

    @Test
    void rejectsAnonymousClassesWithoutVardeName() {
        TopicHandler<String> anon = new TopicHandler<>() {
            @Override
            public Decision handle(Task<String> task) {
                return Decision.success();
            }
        };
        assertThatThrownBy(() -> SpecResolver.resolveTopicRaw(anon.getClass()))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("@VardeName");
    }

    @Test
    void resolvesTypeArgumentForCustomInterfaces() {
        Type t = SpecResolver.resolveTypeArgument(ConcreteInheritedHandler.class, TopicSpec.class, 0);
        assertThat(TypeRef.ofType(t)).isEqualTo(new TypeRef<Map<String, OrderPlaced>>() {});
    }

    @Test
    void theTypeOfAListEqualsTheOneInSource() {
        assertThat(TypeRef.listOf(OrderPlaced.class).type()).isEqualTo(new TypeRef<List<OrderPlaced>>() {}.type())
            .hasSameHashCodeAs(new TypeRef<List<OrderPlaced>>() {}.type());
    }
}
