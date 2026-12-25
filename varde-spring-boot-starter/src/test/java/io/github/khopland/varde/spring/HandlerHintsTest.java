package io.github.khopland.varde.spring;

import java.util.List;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.KeyTopicHandler;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.PublishedFeed;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.workflow.Flow;
import io.github.khopland.varde.workflow.Workflow;
import io.github.khopland.varde.workflow.WorkflowHandler;
import io.github.khopland.varde.workflow.WorkflowSpec;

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

    record Trip(String from) {}

    record Ticket(String number) {}

    record Event(String what) {}

    static class OrderHandler implements TopicHandler<Order> {
        @Override
        public Decision handle(Task<Order> task) {
            return Decision.success();
        }
    }

    interface MailTopic extends TopicSpec<List<Mail>> {}

    interface TripFlow extends WorkflowSpec<Trip, Ticket> {}

    interface Events extends PublishedFeed<Event> {}

    /** Has the methods that a feed looks for, of which its beans override nothing themselves. */
    abstract static class ReaderBase implements FeedHandler<Event> {
        @Override
        public void onEntry(Event event, FeedContext ctx) {}
    }

    record Booking(List<Seat> seats) {}

    record Seat(String row) {}

    record Pass(String code) {}

    static class Bookings {
        @VardeWorkflow("bookings")
        Pass book(Booking booking, Flow flow) {
            return new Pass("1");
        }
    }

    static class EventReader extends ReaderBase {
        @Override
        public FeedSource source() {
            throw new UnsupportedOperationException();
        }
    }

    @Configuration
    static class Config {
        @Bean
        OrderHandler orders() {
            return new OrderHandler();
        }

        @Bean
        TopicHandler<List<Mail>> mails() {
            return TopicHandler.forTopic(MailTopic.class, _ -> Decision.success());
        }

        @Bean
        KeyTopicHandler nothingToRead() {
            return _ -> Decision.success();
        }

        @Bean
        WorkflowHandler<Trip, Ticket> trips() {
            return Workflow.forSpec(TripFlow.class).returns((_, _) -> new Ticket("1"));
        }

        @Bean
        Bookings bookings() {
            return new Bookings();
        }

        @Bean
        EventReader events() {
            return new EventReader();
        }
    }

    @Test
    void registersThePayloadsOfHandlersAndWorkflowsThatAreBeans() {
        RuntimeHints hints = hintsOf(Config.class);

        for (Class<?> payload : List.of(Order.class, Line.class, Mail.class, Trip.class, Ticket.class, Event.class,
                Booking.class, Seat.class, Pass.class)) {
            assertThat(RuntimeHintsPredicates.reflection().onConstructorInvocation(payload.getDeclaredConstructors()[0]))
                .accepts(hints);
            assertThat(RuntimeHintsPredicates.reflection().onMethodInvocation(payload.getRecordComponents()[0].getAccessor()))
                .accepts(hints);
        }
    }

    @Test
    void letsAFeedSeeWhichMethodsItsHandlerHas() {
        RuntimeHints hints = hintsOf(Config.class);

        assertThat(List.of(EventReader.class, ReaderBase.class, FeedHandler.class))
            .allSatisfy(type -> assertThat(RuntimeHintsPredicates.reflection().onType(type)).accepts(hints));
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
    void findsWhatFeedsReadAndPublish() {
        assertThat(HandlerHints.payloadsOf(ResolvableType.forClass(Events.class))).containsExactly(Event.class);
        assertThat(HandlerHints.payloadsOf(ResolvableType.forClass(EventReader.class))).containsExactly(Event.class);
        assertThat(HandlerHints.payloadsOf(ResolvableType.forClass(String.class))).isEmpty();
    }
}
