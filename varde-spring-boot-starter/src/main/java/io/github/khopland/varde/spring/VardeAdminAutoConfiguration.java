package io.github.khopland.varde.spring;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.ratelimit.RateLimitAdmin;
import io.github.khopland.varde.recurring.VardeScheduler;
import io.github.khopland.varde.ui.VardeUi;
import io.github.khopland.varde.ui.VardeUiServer;

import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.info.InfoContributor;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionOutcome;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.autoconfigure.condition.SpringBootCondition;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.core.io.ResourceLoader;
import org.springframework.core.type.AnnotatedTypeMetadata;
import org.springframework.web.bind.annotation.RestController;

/**
 * Auto-configures the Spring MVC {@link VardeAdminController} (when {@code varde.admin.enabled=true} and Spring MVC
 * is on the classpath), the Spring Boot Actuator {@link VardeActuatorEndpoint}
 * (when Spring Boot Actuator is on the classpath and {@code management.endpoint.varde.enabled} is not {@code false}),
 * and {@link VardeInfoContributor} under {@code /actuator/info}.
 */
@AutoConfiguration(after = {
    VardeAutoConfiguration.class,
    VardeRecurringAutoConfiguration.class,
    VardeUiAutoConfiguration.class
})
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
    @ConditionalOnClass(RateLimitAdmin.class)
    static class RateLimitAdminConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public RateLimitAdmin rateLimitAdmin(Varde varde) {
            return RateLimitAdmin.of(varde);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass({RestController.class, RateLimitAdmin.class})
    @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
    @ConditionalOnProperty(prefix = "varde.admin", name = "enabled", havingValue = "true")
    static class MvcRateLimitAdminConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public VardeRateLimitController vardeRateLimitController(RateLimitAdmin rateLimitAdmin) {
            return new VardeRateLimitController(rateLimitAdmin);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass({RestController.class, VardeScheduler.class})
    @ConditionalOnBean(VardeScheduler.class)
    @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
    @ConditionalOnProperty(prefix = "varde.admin", name = "enabled", havingValue = "true")
    static class MvcScheduleAdminConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public VardeScheduleController vardeScheduleController(VardeScheduler scheduler) {
            return new VardeScheduleController(scheduler);
        }
    }

    /**
     * Matches when the {@code varde} Actuator endpoint is enabled under both legacy
     * {@code management.endpoint.varde.enabled} and Spring Boot 4's {@code management.endpoint.varde.access} /
     * {@code management.endpoints.access.default} settings.
     */
    static final class ActuatorEndpointAvailableCondition extends SpringBootCondition {
        @Override
        public ConditionOutcome getMatchOutcome(ConditionContext context, AnnotatedTypeMetadata metadata) {
            Environment env = context.getEnvironment();
            String enabled = env.getProperty("management.endpoint.varde.enabled");
            if (enabled != null && !Boolean.parseBoolean(enabled.strip())) {
                return ConditionOutcome.noMatch("management.endpoint.varde.enabled=false");
            }
            String access = env.getProperty("management.endpoint.varde.access");
            if (access != null) {
                return "none".equalsIgnoreCase(access.strip())
                    ? ConditionOutcome.noMatch("management.endpoint.varde.access=none")
                    : ConditionOutcome.match("management.endpoint.varde.access=" + access.strip());
            }
            String defaultAccess = env.getProperty("management.endpoints.access.default");
            if (defaultAccess != null && "none".equalsIgnoreCase(defaultAccess.strip())) {
                return ConditionOutcome.noMatch("management.endpoints.access.default=none");
            }
            return ConditionOutcome.match("varde Actuator endpoint is enabled");
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass({Endpoint.class, RateLimitAdmin.class})
    @Conditional(ActuatorEndpointAvailableCondition.class)
    static class ActuatorRateLimitSectionConfiguration {

        @Bean
        VardeActuatorEndpoint.ActuatorSection vardeActuatorRateLimitSection(ObjectProvider<RateLimitAdmin> rateLimits) {
            return new VardeActuatorEndpoint.ActuatorSection() {
                @Override
                public String key() {
                    return "rateLimits";
                }

                @Override
                public @Nullable Object read() {
                    RateLimitAdmin admin = rateLimits.getIfAvailable();
                    return admin != null ? admin.list() : null;
                }
            };
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(Endpoint.class)
    @Conditional(ActuatorEndpointAvailableCondition.class)
    static class ActuatorEndpointConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public VardeActuatorEndpoint vardeActuatorEndpoint(
            Varde varde,
            VardeAdminProperties properties,
            ObjectProvider<VardeActuatorEndpoint.ActuatorSection> sections
        ) {
            return new VardeActuatorEndpoint(varde, properties.getQueryTimeout(), sections.orderedStream().toList());
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass({Endpoint.class, VardeUi.class})
    @Conditional(ActuatorEndpointAvailableCondition.class)
    static class ActuatorUiSectionConfiguration {

        @Bean
        VardeActuatorEndpoint.ActuatorSection vardeActuatorUiSection(
            ObjectProvider<VardeUi> embeddedUi,
            ObjectProvider<VardeUiServer> standaloneUi,
            ObjectProvider<VardeUiProperties> uiProperties,
            ResourceLoader resourceLoader
        ) {
            return new VardeActuatorEndpoint.ActuatorSection() {
                @Override
                public String key() {
                    return "ui";
                }

                @Override
                public @Nullable Object read() {
                    VardeUi embedded = embeddedUi.getIfAvailable();
                    VardeUiServer standalone = standaloneUi.getIfAvailable();
                    if (embedded == null && standalone == null) {
                        return null;
                    }
                    Map<String, Object> info = new LinkedHashMap<>();
                    info.put("enabled", true);
                    if (embedded != null) {
                        info.put("type", "embedded");
                        info.put("path", embedded.basePath().isEmpty() ? "/" : embedded.basePath());
                    } else if (standalone != null) {
                        info.put("type", "standalone");
                        info.put("port", standalone.port());
                    }
                    VardeUiProperties props = uiProperties.getIfAvailable();
                    if (props != null) {
                        info.put("mode", VardeUiAutoConfiguration.resolveMode(props, resourceLoader.getClassLoader())
                            .name().toLowerCase(Locale.ROOT));
                    }
                    return info;
                }
            };
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass({Endpoint.class, VardeScheduler.class})
    @ConditionalOnBean(VardeScheduler.class)
    @Conditional(ActuatorEndpointAvailableCondition.class)
    static class ActuatorScheduleSectionConfiguration {

        @Bean
        VardeActuatorEndpoint.ActuatorSection vardeActuatorScheduleSection(VardeScheduler scheduler) {
            return new VardeActuatorEndpoint.ActuatorSection() {
                @Override
                public String key() {
                    return "schedules";
                }

                @Override
                public Object read() {
                    List<Map<String, Object>> items = scheduler.list().stream()
                        .map(s -> {
                            Map<String, Object> row = new LinkedHashMap<>();
                            row.put("name", s.name());
                            row.put("topic", s.topicName());
                            row.put("paused", s.paused());
                            if (s.nextFireAt() != null) {
                                row.put("nextFireAt", s.nextFireAt());
                            }
                            return row;
                        })
                        .toList();
                    return items;
                }
            };
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(InfoContributor.class)
    @ConditionalOnProperty(prefix = "management.info.varde", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class InfoContributorConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public VardeInfoContributor vardeInfoContributor(Varde varde, VardeProperties properties) {
            return new VardeInfoContributor(varde, properties);
        }
    }
}
