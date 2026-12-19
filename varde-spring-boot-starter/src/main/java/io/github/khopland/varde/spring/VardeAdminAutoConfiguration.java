package io.github.khopland.varde.spring;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.workflow.VardeWorkflows;

import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.bind.annotation.RestController;

/**
 * Auto-configures the Spring MVC {@link VardeAdminController} (when {@code varde.admin.enabled=true} and Spring MVC
 * is on the classpath), with {@link VardeFeedAdminController} and {@link VardeWorkflowAdminController} when
 * {@code varde-feed} or {@code varde-workflow} is active, and the Spring Boot Actuator {@link VardeActuatorEndpoint} (when Spring Boot Actuator is on
 * the classpath and {@code management.endpoint.varde.enabled} is not {@code false}).
 */
@AutoConfiguration(after = {VardeAutoConfiguration.class, VardeWorkflowAutoConfiguration.class, VardeFeedAutoConfiguration.class})
@ConditionalOnBean(Varde.class)
@EnableConfigurationProperties({VardeProperties.class, VardeAdminProperties.class})
public class VardeAdminAutoConfiguration {

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(RestController.class)
    @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
    @ConditionalOnProperty(prefix = "varde.admin", name = "enabled", havingValue = "true")
    static class MvcAdminConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public VardeAdminController vardeAdminController(Varde varde, VardeAdminProperties properties) {
            return new VardeAdminController(varde, properties.getQueryTimeout());
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass({RestController.class, VardeFeeds.class})
    @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
    @ConditionalOnBean(VardeFeeds.class)
    @ConditionalOnProperty(prefix = "varde.admin", name = "enabled", havingValue = "true")
    static class MvcFeedAdminConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public VardeFeedAdminController vardeFeedAdminController(VardeFeeds feeds, VardeAdminProperties properties) {
            return new VardeFeedAdminController(feeds, properties.getQueryTimeout());
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass({RestController.class, VardeWorkflows.class})
    @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
    @ConditionalOnBean(VardeWorkflows.class)
    @ConditionalOnProperty(prefix = "varde.admin", name = "enabled", havingValue = "true")
    static class MvcWorkflowAdminConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public VardeWorkflowAdminController vardeWorkflowAdminController(VardeWorkflows flows, VardeAdminProperties properties) {
            return new VardeWorkflowAdminController(flows, properties.getQueryTimeout());
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(Endpoint.class)
    @ConditionalOnProperty(prefix = "management.endpoint.varde", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class ActuatorEndpointConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public VardeActuatorEndpoint vardeActuatorEndpoint(Varde varde) {
            return new VardeActuatorEndpoint(varde);
        }
    }
}
