package io.github.khopland.varde.spring;

import io.github.khopland.varde.feed.PublishedFeed;
import io.github.khopland.varde.feed.VardeFeeds;

import org.jspecify.annotations.Nullable;
import org.springframework.aot.generate.GenerationContext;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.FactoryBean;
import org.springframework.beans.factory.annotation.AnnotatedBeanDefinition;
import org.springframework.beans.factory.aot.BeanRegistrationAotContribution;
import org.springframework.beans.factory.aot.BeanRegistrationAotProcessor;
import org.springframework.beans.factory.aot.BeanRegistrationCode;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.beans.factory.config.RuntimeBeanReference;
import org.springframework.beans.factory.support.BeanDefinitionRegistry;
import org.springframework.beans.factory.support.RegisteredBean;
import org.springframework.beans.factory.support.RootBeanDefinition;
import org.springframework.boot.autoconfigure.AutoConfigurationPackages;
import org.springframework.context.annotation.ClassPathScanningCandidateComponentProvider;
import org.springframework.context.annotation.ImportBeanDefinitionRegistrar;
import org.springframework.core.ResolvableType;
import org.springframework.core.env.Environment;
import org.springframework.core.io.ResourceLoader;
import org.springframework.core.type.AnnotationMetadata;
import org.springframework.core.type.filter.AssignableTypeFilter;
import org.springframework.util.ClassUtils;

/**
 * Makes a bean of each {@link PublishedFeed} interface in the application's packages, so that code
 * that appends events can have it injected. A bean of the same type that the application declares wins.
 */
final class PublishedFeedRegistrar implements ImportBeanDefinitionRegistrar {

    private final BeanFactory beanFactory;
    private final Environment environment;
    private final ResourceLoader resourceLoader;

    PublishedFeedRegistrar(BeanFactory beanFactory, Environment environment, ResourceLoader resourceLoader) {
        this.beanFactory = beanFactory;
        this.environment = environment;
        this.resourceLoader = resourceLoader;
    }

    @Override
    public void registerBeanDefinitions(AnnotationMetadata importing, BeanDefinitionRegistry registry) {
        if (!AutoConfigurationPackages.has(beanFactory)) {
            return;
        }
        ClassPathScanningCandidateComponentProvider scanner =
            new ClassPathScanningCandidateComponentProvider(false, environment) {
                @Override
                protected boolean isCandidateComponent(AnnotatedBeanDefinition definition) {
                    return definition.getMetadata().isInterface() && definition.getMetadata().isIndependent();
                }
            };
        scanner.setResourceLoader(resourceLoader);
        scanner.addIncludeFilter(new AssignableTypeFilter(PublishedFeed.class));
        for (String basePackage : AutoConfigurationPackages.get(beanFactory)) {
            for (BeanDefinition found : scanner.findCandidateComponents(basePackage)) {
                String name = found.getBeanClassName();
                if (name != null && !name.equals(PublishedFeed.class.getName()) && !registry.containsBeanDefinition(name)) {
                    registry.registerBeanDefinition(name,
                        definition(ClassUtils.resolveClassName(name, resourceLoader.getClassLoader())));
                }
            }
        }
    }

    private static RootBeanDefinition definition(Class<?> feed) {
        RootBeanDefinition definition = new RootBeanDefinition(PublisherFactory.class);
        definition.setTargetType(ResolvableType.forClassWithGenerics(PublisherFactory.class, feed));
        // Without this, Spring creates the bean, and VardeFeeds with its metrics, as soon as it looks for beans of any type
        definition.setAttribute(FactoryBean.OBJECT_TYPE_ATTRIBUTE, feed);
        definition.getConstructorArgumentValues().addIndexedArgumentValue(0, feed);
        definition.getConstructorArgumentValues().addIndexedArgumentValue(1, new RuntimeBeanReference(VardeFeeds.class));
        definition.setLazyInit(true); // a feed that nothing here appends to needs no FeedPublication
        definition.setFallback(true);
        return definition;
    }

    static final class PublisherFactory<F extends PublishedFeed<?>> implements FactoryBean<F> {

        private final Class<F> feed;
        private final VardeFeeds feeds;

        PublisherFactory(Class<F> feed, VardeFeeds feeds) {
            this.feed = feed;
            this.feeds = feeds;
        }

        @Override
        public F getObject() {
            return feeds.publisher(feed);
        }

        @Override
        public Class<F> getObjectType() {
            return feed;
        }
    }

    /** Lets a native image make the proxies that implement the interfaces, and write their events. */
    static final class AotProcessor implements BeanRegistrationAotProcessor {

        @Override
        public @Nullable BeanRegistrationAotContribution processAheadOfTime(RegisteredBean bean) {
            if (bean.getBeanClass() != PublisherFactory.class) {
                return null;
            }
            Class<?> feed = bean.getBeanType().resolveGeneric(0);
            return feed == null ? null : (GenerationContext context, BeanRegistrationCode _) -> {
                context.getRuntimeHints().proxies().registerJdkProxy(feed);
                HandlerHints.register(context.getRuntimeHints(), HandlerHints.payloadsOf(ResolvableType.forClass(feed)));
            };
        }
    }
}
