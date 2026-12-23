package io.github.khopland.varde.spring;

import javax.sql.DataSource;

import io.github.khopland.varde.Varde;

import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.beans.factory.NoSuchBeanDefinitionException;
import org.springframework.boot.diagnostics.AbstractFailureAnalyzer;
import org.springframework.boot.diagnostics.FailureAnalysis;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.core.env.Environment;

/** Says why there is no {@link Varde} to inject. Comes before the analyzer that only says that there is none. */
@Order(Ordered.HIGHEST_PRECEDENCE)
final class VardeMissingFailureAnalyzer extends AbstractFailureAnalyzer<NoSuchBeanDefinitionException> {

    private final BeanFactory beans;
    private final Environment environment;

    VardeMissingFailureAnalyzer(BeanFactory beans, Environment environment) {
        this.beans = beans;
        this.environment = environment;
    }

    @Override
    protected @Nullable FailureAnalysis analyze(Throwable rootFailure, NoSuchBeanDefinitionException cause) {
        if (cause.getBeanType() != Varde.class) {
            return null;
        }
        if (!environment.getProperty("varde.enabled", Boolean.class, true)) {
            return new FailureAnalysis("The application needs Varde, but varde.enabled is false.",
                "Remove that property, or inject an ObjectProvider<Varde> where the application can do without.", cause);
        }
        if (beans instanceof ListableBeanFactory all && all.getBeanNamesForType(DataSource.class, true, false).length == 0) {
            return new FailureAnalysis("The application needs Varde, but Varde needs a DataSource and there is none.",
                "Add spring-boot-starter-jdbc or spring-boot-starter-data-jpa, and set spring.datasource.url, "
                    + "spring.datasource.username and spring.datasource.password. Or define a DataSource bean.", cause);
        }
        return null;
    }
}
