package io.github.khopland.varde.quarkus.junit;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.util.Objects;

import io.github.khopland.varde.junit.CrashPoints;

import io.agroal.api.AgroalDataSource;
import io.quarkus.arc.Arc;
import io.quarkus.arc.InjectableBean;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;
import jakarta.enterprise.inject.Default;
import jakarta.enterprise.inject.Produces;
import jakarta.enterprise.inject.spi.BeanManager;
import jakarta.inject.Singleton;
import org.eclipse.microprofile.config.ConfigProvider;
import org.jetbrains.annotations.ApiStatus.Internal;
import org.jspecify.annotations.Nullable;

/**
 * Lets crash tests and chaos see the statements on the default data source, also those of Hibernate. Turn it off with
 * {@code varde.test.observe-data-source=false}.
 */
@Internal
@Singleton
public final class ObservedDataSource {
    @Produces
    @Alternative
    @Priority(1)
    @ApplicationScoped
    static AgroalDataSource observed(BeanManager beans) {
        // An Instance would leave out the one that this takes the place of
        InjectableBean<?> replaced = beans.getBeans(AgroalDataSource.class, Default.Literal.INSTANCE).stream()
            .<InjectableBean<?>>mapMulti((bean, found) -> {
                if (bean instanceof InjectableBean<?> injectable && injectable.getKind() == InjectableBean.Kind.SYNTHETIC) {
                    found.accept(injectable);
                }
            }).findFirst().orElseThrow();
        AgroalDataSource real = (AgroalDataSource) Arc.container().instance(replaced).get();
        if (!ConfigProvider.getConfig().getOptionalValue("varde.test.observe-data-source", Boolean.class).orElse(true)) {
            return real;
        }
        return (AgroalDataSource) Proxy.newProxyInstance(ObservedDataSource.class.getClassLoader(),
            new Class<?>[] {AgroalDataSource.class}, (_, method, arguments) -> observe(call(real, method, arguments)));
    }

    private static @Nullable Object observe(@Nullable Object result) {
        return result instanceof Connection connection ? CrashPoints.observe(connection) : result;
    }

    private static @Nullable Object call(Object real, Method method, @Nullable Object @Nullable [] arguments)
            throws Throwable {
        try {
            return method.invoke(real, arguments);
        } catch (InvocationTargetException e) {
            throw Objects.requireNonNullElse(e.getCause(), e);
        }
    }
}
