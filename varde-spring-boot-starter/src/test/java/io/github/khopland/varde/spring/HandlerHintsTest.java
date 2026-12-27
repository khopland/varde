package io.github.khopland.varde.spring;



import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.TopicRef;
import java.util.List;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;

import org.junit.jupiter.api.Test;
import org.springframework.aot.generate.DefaultGenerationContext;
import org.springframework.aot.generate.InMemoryGeneratedFiles;
import org.springframework.aot.generate.NameGenerator;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.predicate.RuntimeHintsPredicates;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.aot.ApplicationContextAotGenerator;
import org.springframework.core.ResolvableType;
import org.springframework.javapoet.ClassName;

import static org.assertj.core.api.Assertions.assertThat;

class HandlerHintsTest {

    record Order(String id, List<Line> lines) {}

    record Line(String product) {}

    record Mail(String to) {}

    static final TopicRef<Order> ORDER_TOPIC = TopicRef.of("orders", Order.class);

    static class OrderHandler implements TopicHandler<Order> {
        @Override
        public TopicRef<Order> topic() {
            return ORDER_TOPIC;
        }

        @Override
        public Decision handle(Task<Order> task) {
            return Decision.success();
        }
    }

    static final TopicRef<List<Mail>> MAIL_TOPIC = TopicRef.of("mail", new TypeRef<List<Mail>>() {});
    static final TopicRef<Void> PING_TOPIC = TopicRef.keyOnly("ping");

    @Configuration
    static class Config {
        @Bean
        OrderHandler orders() {
            return new OrderHandler();
        }

        @Bean
        TopicHandler<List<Mail>> mails() {
            return TopicHandler.of(MAIL_TOPIC, _ -> Decision.success());
        }

        @Bean
        TopicHandler<Void> nothingToRead() {
            return TopicHandler.of(PING_TOPIC, _ -> Decision.success());
        }
    }

    @Test
    void registersThePayloadsOfHandlersThatAreBeans() {
        RuntimeHints hints = hintsOf(Config.class);

        for (Class<?> payload : List.of(Order.class, Line.class, Mail.class)) {
            assertThat(RuntimeHintsPredicates.reflection().onConstructorInvocation(payload.getDeclaredConstructors()[0]))
                .accepts(hints);
            assertThat(RuntimeHintsPredicates.reflection().onMethodInvocation(payload.getRecordComponents()[0].getAccessor()))
                .accepts(hints);
        }
    }

    private static RuntimeHints hintsOf(Class<?> config) {
        try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext()) {
            ctx.register(config);
            DefaultGenerationContext generated = new DefaultGenerationContext(
                new NameGenerator(ClassName.get(HandlerHintsTest.class)), new InMemoryGeneratedFiles());
            new ApplicationContextAotGenerator().processAheadOfTime(ctx, generated);
            return generated.getRuntimeHints();
        }
    }

    @Test
    void findsNoPayloadsInOtherTypes() {
        assertThat(HandlerHints.payloadsOf(ResolvableType.forClass(String.class))).isEmpty();
    }
}
