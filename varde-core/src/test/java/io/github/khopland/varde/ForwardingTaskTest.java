package io.github.khopland.varde;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

/** {@link ForwardingTask} decorators must not hide anything of the task they wrap. */
class ForwardingTaskTest {

    @Test
    void contextsOfTheWrappedTaskAreReachable() {
        StringBuilder context = new StringBuilder("ctx");
        Task<?> inner = (Task<?>) Proxy.newProxyInstance(
            Task.class.getClassLoader(), new Class<?>[] { Task.class }, (_, method, args) -> {
                if (method.getName().equals("findContext")) {
                    return args[0] == StringBuilder.class ? Optional.of(context) : Optional.empty();
                }
                throw new UnsupportedOperationException(method.getName());
            });
        Task<String> decorated = new ForwardingTask<>() {
            @Override
            protected Task<?> delegate() {
                return inner;
            }

            @Override
            public String payload() {
                return "decoded";
            }
        };

        assertThat(decorated.findContext(StringBuilder.class)).containsSame(context);
        assertThat(decorated.context(StringBuilder.class)).isSameAs(context);
        assertThat(decorated.findContext(Integer.class)).isEmpty();
    }

    @Test
    void requirePayloadUsesDecoratedPayloadAndReportsIdAndTopicWhenNull() {
        Task<?> inner = (Task<?>) Proxy.newProxyInstance(
            Task.class.getClassLoader(), new Class<?>[] { Task.class }, (_, method, _) -> switch (method.getName()) {
                case "id" -> 42L;
                case "topic" -> "orders";
                case "payload" -> "raw";
                default -> throw new UnsupportedOperationException(method.getName());
            });

        Task<String> withPayload = new ForwardingTask<>() {
            @Override
            protected Task<?> delegate() {
                return inner;
            }

            @Override
            public String payload() {
                return "decoded";
            }
        };
        assertThat(withPayload.requirePayload()).isEqualTo("decoded");

        Task<String> withoutPayload = new ForwardingTask<>() {
            @Override
            protected Task<?> delegate() {
                return inner;
            }

            @Override
            public @Nullable String payload() {
                return null;
            }
        };
        assertThatThrownBy(withoutPayload::requirePayload)
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("Task 42 on topic 'orders' has no payload");
    }

    /** Conveniences that only call other methods of {@link Task} may be inherited; the rest must be forwarded. */
    @Test
    void everyMethodOfTaskWithStateBehindItIsForwarded() throws Exception {
        List<String> conveniences = List.of("push", "replace", "coalesce", "sameKey", "context", "header", "requireHeader", "requirePayload");
        for (Method method : Task.class.getMethods()) {
            if (Modifier.isStatic(method.getModifiers())
                || (method.isDefault() && conveniences.contains(method.getName()))
                || (method.getName().equals("once") && !Arrays.asList(method.getParameterTypes()).contains(TypeRef.class))) {
                continue;
            }
            assertThat(Arrays.stream(ForwardingTask.class.getMethods())
                .filter(m -> m.getName().equals(method.getName())
                    && Arrays.equals(m.getParameterTypes(), method.getParameterTypes()))
                .anyMatch(m -> m.getDeclaringClass() == ForwardingTask.class || method.getName().equals("payload")))
                .as("ForwardingTask must forward %s", method).isTrue();
        }
    }
}
