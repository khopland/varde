package io.github.khopland.varde.spring.test;

import io.github.khopland.varde.junit.CrashPoints;
import java.sql.Connection;
import javax.sql.DataSource;
import org.aopalliance.intercept.MethodInterceptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.aop.framework.AopConfigException;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.aop.support.DefaultPointcutAdvisor;
import org.springframework.aop.support.NameMatchMethodPointcut;
import org.springframework.beans.factory.config.BeanPostProcessor;

/**
 * Lets crash tests and chaos see the statements of the application's {@link DataSource} beans. A bean keeps its class, so that
 * it can still be injected as a {@code HikariDataSource}.
 */
final class VardeTestDataSources implements BeanPostProcessor {

    private static final Logger log = LoggerFactory.getLogger(VardeTestDataSources.class);
    private static final MethodInterceptor OBSERVE = call -> {
        Object result = call.proceed();
        return result instanceof Connection connection ? CrashPoints.observe(connection) : result;
    };
    private static final DefaultPointcutAdvisor ADVISOR =
        new DefaultPointcutAdvisor(new NameMatchMethodPointcut().addMethodName("getConnection"), OBSERVE);

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) {
        if (!(bean instanceof DataSource) || bean.getClass().getName().startsWith("io.github.khopland.varde.junit.")) {
            return bean; // the kit's own pool does this by itself
        }
        try {
            ProxyFactory proxy = new ProxyFactory(bean);
            proxy.setProxyTargetClass(true);
            proxy.addAdvisor(ADVISOR);
            return proxy.getProxy(bean.getClass().getClassLoader());
        } catch (AopConfigException e) {
            log.warn("Crash tests and chaos can't see the statements of the DataSource '{}'; wrap it with "
                + "CrashPoints.observe(...) if you need that: {}", beanName, e.toString());
            return bean;
        }
    }
}
