package io.github.khopland.varde.spring;

import io.github.khopland.varde.feed.PublishedFeed;
import io.github.khopland.varde.feed.VardeFeeds;

import org.junit.jupiter.api.Test;
import org.springframework.aot.generate.DefaultGenerationContext;
import org.springframework.aot.generate.InMemoryGeneratedFiles;
import org.springframework.aot.generate.NameGenerator;
import org.springframework.aot.hint.predicate.RuntimeHintsPredicates;
import org.springframework.boot.autoconfigure.AutoConfigurationPackages;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.context.aot.ApplicationContextAotGenerator;
import org.springframework.javapoet.ClassName;

import static org.assertj.core.api.Assertions.assertThat;

class PublishedFeedRegistrarTest {

    interface Scanned extends PublishedFeed<String> {}

    interface Declared extends PublishedFeed<String> {}

    private static final Declared DECLARED = (_key, _event) -> {};

    @Test
    void makesABeanOfEachInterfaceUnlessTheApplicationDeclaresOne() {
        try (AnnotationConfigApplicationContext ctx = context()) {
            ctx.refresh();
            assertThat(ctx.getBean(Scanned.class)).hasToString("PublishedFeed[scanned]").isSameAs(ctx.getBean(Scanned.class));
            assertThat(ctx.getBean(Declared.class)).isSameAs(DECLARED);
        }
    }

    /** Spring looks for beans of a type before it has set up metrics. What is created that early has none. */
    @Test
    void isFoundByTypeWithoutCreatingAnything() {
        try (AnnotationConfigApplicationContext ctx = context()) {
            ctx.addBeanFactoryPostProcessor(beans -> {
                assertThat(beans.getBeanNamesForType(Scanned.class)).hasSize(1);
                assertThat(beans.containsSingleton("feeds")).isFalse();
            });
            ctx.refresh();
        }
    }

    @Test
    void worksAheadOfTime() {
        try (AnnotationConfigApplicationContext ctx = context()) {
            DefaultGenerationContext generated = new DefaultGenerationContext(
                new NameGenerator(ClassName.get(PublishedFeedRegistrarTest.class)), new InMemoryGeneratedFiles());
            new ApplicationContextAotGenerator().processAheadOfTime(ctx, generated);
            generated.writeGeneratedContent();
            assertThat(RuntimeHintsPredicates.proxies().forInterfaces(Scanned.class)).accepts(generated.getRuntimeHints());
        }
    }

    private static AnnotationConfigApplicationContext context() {
        AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext();
        AutoConfigurationPackages.register(ctx, PublishedFeedRegistrarTest.class.getPackageName());
        ctx.register(Config.class);
        return ctx;
    }

    @Configuration
    @Import(PublishedFeedRegistrar.class)
    static class Config {
        @Bean
        VardeFeeds feeds() {
            return VardeFeeds.builder().build();
        }

        @Bean
        Declared declared() {
            return DECLARED;
        }
    }
}
