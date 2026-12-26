package io.github.khopland.varde.spring;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.recurring.VardeScheduler;
import io.github.khopland.varde.ui.VardeUi;
import io.github.khopland.varde.ui.VardeUiServer;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowAdmin;

import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.info.InfoContributor;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ResourceLoader;
import org.springframework.web.bind.annotation.RestController;

/**
 * Auto-configures the Spring MVC {@link VardeAdminController} (when {@code varde.admin.enabled=true} and Spring MVC
 * is on the classpath), with {@link VardeFeedAdminController} and {@link VardeWorkflowAdminController} when
 * {@code varde-feed} or {@code varde-workflow} is active, the Spring Boot Actuator {@link VardeActuatorEndpoint}
 * (when Spring Boot Actuator is on the classpath and {@code management.endpoint.varde.enabled} is not {@code false}),
 * and {@link VardeInfoContributor} under {@code /actuator/info}.
 */
@AutoConfiguration(after = {
    VardeAutoConfiguration.class,
    VardeWorkflowAutoConfiguration.class,
    VardeFeedAutoConfiguration.class,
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
    @ConditionalOnProperty(prefix = "management.endpoint.varde", name = "enabled", havingValue = "true", matchIfMissing = true)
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
    @ConditionalOnClass({Endpoint.class, VardeFeeds.class})
    @ConditionalOnBean(VardeFeeds.class)
    @ConditionalOnProperty(prefix = "management.endpoint.varde", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class ActuatorFeedSectionConfiguration {

        @Bean
        VardeActuatorEndpoint.ActuatorSection vardeActuatorFeedSection(VardeFeeds feeds, VardeAdminProperties properties) {
            return new VardeActuatorEndpoint.ActuatorSection() {
                @Override
                public String key() {
                    return "feeds";
                }

                @Override
                public Object read() {
                    var feedAdmin = properties.getQueryTimeout().isZero()
                        ? feeds.admin()
                        : feeds.admin().withQueryTimeout(properties.getQueryTimeout());
                    return feedAdmin.statuses();
                }
            };
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass({Endpoint.class, VardeWorkflows.class})
    @ConditionalOnBean(VardeWorkflows.class)
    @ConditionalOnProperty(prefix = "management.endpoint.varde", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class ActuatorWorkflowSectionConfiguration {

        @Bean
        VardeActuatorEndpoint.ActuatorSection vardeActuatorWorkflowSection(VardeWorkflows flows, VardeAdminProperties properties) {
            return new VardeActuatorEndpoint.ActuatorSection() {
                @Override
                public String key() {
                    return "workflows";
                }

                @Override
                public Object read() {
                    WorkflowAdmin wfAdmin = properties.getQueryTimeout().isZero()
                        ? flows.admin()
                        : flows.admin().withQueryTimeout(properties.getQueryTimeout());
                    Map<String, Object> summary = new LinkedHashMap<>();
                    summary.put("registered", wfAdmin.registeredWorkflows());
                    try {
                        summary.put("statusCounts", wfAdmin.statusCounts());
                    } catch (IllegalStateException ignored) {
                        summary.put("statusCounts", Map.of());
                    }
                    return summary;
                }
            };
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass({Endpoint.class, VardeScheduler.class})
    @ConditionalOnBean(VardeScheduler.class)
    @ConditionalOnProperty(prefix = "management.endpoint.varde", name = "enabled", havingValue = "true", matchIfMissing = true)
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
