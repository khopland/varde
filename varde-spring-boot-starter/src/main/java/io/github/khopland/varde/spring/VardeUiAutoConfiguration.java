package io.github.khopland.varde.spring;

import java.security.Principal;
import java.util.List;
import javax.sql.DataSource;

import io.github.khopland.varde.ReproRedactor;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.ui.UiUser;
import io.github.khopland.varde.ui.VardeUi;
import io.github.khopland.varde.ui.VardeUiServer;
import io.github.khopland.varde.workflow.VardeWorkflows;

import jakarta.servlet.http.HttpServletRequest;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.AnyNestedCondition;
import org.springframework.boot.autoconfigure.condition.ConditionOutcome;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnNotWebApplication;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.autoconfigure.condition.SpringBootCondition;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationListener;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.core.io.ResourceLoader;
import org.springframework.core.type.AnnotatedTypeMetadata;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

/**
 * Auto-configures the Varde dashboard when {@code varde-ui} is on the classpath and either {@code varde.ui.enabled=true}
 * or Spring Boot DevTools is present (and {@code varde.ui.enabled} is not {@code false}).
 *
 * <p>In a Spring MVC web application, the dashboard mounts inside the application's own servlet container at
 * {@code varde.ui.path} (default {@code /varde}) so the application's authentication and authorization stack covers it.
 * In non-web applications (or when {@code varde.ui.standalone=true}), it starts the standalone {@link VardeUiServer}.
 */
@AutoConfiguration(after = {VardeAutoConfiguration.class, VardeFeedAutoConfiguration.class, VardeWorkflowAutoConfiguration.class})
@ConditionalOnClass(VardeUi.class)
@ConditionalOnBean({Varde.class, DataSource.class})
@Conditional(VardeUiAutoConfiguration.UiEnabledCondition.class)
@EnableConfigurationProperties({VardeProperties.class, VardeUiProperties.class})
public class VardeUiAutoConfiguration {

    static final String DEVTOOLS_CLASS = "org.springframework.boot.devtools.restart.Restarter";
    static final String SPRING_SECURITY_CLASS = "org.springframework.security.web.SecurityFilterChain";

    private static final Logger log = LoggerFactory.getLogger(VardeUiAutoConfiguration.class);

    static VardeUiProperties.Mode resolveMode(VardeUiProperties ui, @Nullable ClassLoader classLoader) {
        if (ui.getMode() != VardeUiProperties.Mode.AUTO) {
            return ui.getMode();
        }
        return ClassUtils.isPresent(DEVTOOLS_CLASS, classLoader)
            ? VardeUiProperties.Mode.DEV
            : VardeUiProperties.Mode.PROTECTED;
    }

    static String normalizeHost(@Nullable String host) {
        if (!StringUtils.hasText(host)) {
            return "localhost";
        }
        String trimmed = host.strip();
        if ("0.0.0.0".equals(trimmed) || "::".equals(trimmed) || "[::]".equals(trimmed)) {
            return "localhost";
        }
        return trimmed.contains(":") && !trimmed.startsWith("[") ? "[" + trimmed + "]" : trimmed;
    }

    static String formatEmbeddedUrl(
        boolean sslEnabled,
        @Nullable String address,
        int port,
        @Nullable String contextPath,
        String basePath
    ) {
        String scheme = sslEnabled ? "https" : "http";
        String host = normalizeHost(address);
        String ctx = normalizePath(contextPath);
        String mount = normalizePath(basePath);
        String fullPath = ctx + mount;
        return scheme + "://" + host + ":" + port + (fullPath.isEmpty() ? "/" : fullPath);
    }

    private static String normalizePath(@Nullable String path) {
        if (!StringUtils.hasText(path)) {
            return "";
        }
        String trimmed = path.strip();
        if ("/".equals(trimmed)) {
            return "";
        }
        if (!trimmed.startsWith("/")) {
            trimmed = "/" + trimmed;
        }
        return trimmed.endsWith("/") ? trimmed.substring(0, trimmed.length() - 1) : trimmed;
    }

    /** Matches when {@code varde.ui.enabled=true}, or unset while Spring Boot DevTools is on the classpath. */
    static final class UiEnabledCondition extends SpringBootCondition {

        @Override
        public ConditionOutcome getMatchOutcome(ConditionContext context, AnnotatedTypeMetadata metadata) {
            String property = context.getEnvironment().getProperty("varde.ui.enabled");
            if (property != null) {
                boolean enabled = Boolean.parseBoolean(property.strip());
                return enabled
                    ? ConditionOutcome.match("varde.ui.enabled=true")
                    : ConditionOutcome.noMatch("varde.ui.enabled=false");
            }
            if (ClassUtils.isPresent(DEVTOOLS_CLASS, context.getClassLoader())) {
                return ConditionOutcome.match("Spring Boot DevTools is on the classpath and varde.ui.enabled is unset");
            }
            return ConditionOutcome.noMatch("varde.ui.enabled is not set and Spring Boot DevTools is absent");
        }
    }

    /** Matches when the dashboard should run on the standalone {@link VardeUiServer} instead of Spring MVC. */
    static final class StandaloneUiCondition extends AnyNestedCondition {

        StandaloneUiCondition() {
            super(ConfigurationPhase.PARSE_CONFIGURATION);
        }

        @ConditionalOnProperty(prefix = "varde.ui", name = "standalone", havingValue = "true")
        static class ExplicitStandalone {}

        @ConditionalOnNotWebApplication
        static class NotWebApplication {}

        @ConditionalOnMissingClass("org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping")
        static class NoSpringMvc {}
    }

    /** Embedded Spring MVC dashboard mounted inside the application's own servlet container. */
    @Configuration(proxyBeanMethods = false)
    @Conditional(UiEnabledCondition.class)
    @ConditionalOnClass({RequestMappingHandlerMapping.class, HttpServletRequest.class})
    @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
    @ConditionalOnProperty(prefix = "varde.ui", name = "standalone", havingValue = "false", matchIfMissing = true)
    static class EmbeddedMvcConfiguration {

        @Bean(destroyMethod = "close")
        @ConditionalOnMissingBean
        public VardeUi vardeUi(
            Varde varde,
            BeanFactory beanFactory,
            @VardeDataSource ObjectProvider<DataSource> qualifiedDataSource,
            ObjectProvider<DataSource> defaultDataSource,
            VardeProperties properties,
            VardeUiProperties ui,
            ObjectProvider<ReproRedactor> reproRedactor,
            ObjectProvider<UiModuleCustomizer> customizers
        ) {
            DataSource dataSource = VardeDataSources.resolve(beanFactory, properties, qualifiedDataSource, defaultDataSource);
            VardeUi.Builder builder = VardeUi.builder(varde, dataSource)
                .basePath(ui.getPath())
                .requestTimeout(ui.getRequestTimeout())
                .maxConcurrentRequests(ui.getMaxConcurrentRequests())
                .allowUnredactedRepro(ui.isAllowUnredactedRepro());
            reproRedactor.ifAvailable(builder::reproRedactor);
            customizers.orderedStream().forEach(customizer -> customizer.customize(builder));
            return builder.build();
        }

        @Bean
        @ConditionalOnMissingBean
        public VardeUiController vardeUiController(
            VardeUi ui,
            ObjectProvider<VardeUiUserResolver> userResolverProvider,
            VardeUiProperties properties,
            ResourceLoader resourceLoader
        ) {
            VardeUiUserResolver resolver = resolveUserResolver(
                ui, userResolverProvider.getIfAvailable(), properties, resourceLoader.getClassLoader());
            return new VardeUiController(ui, resolver);
        }

        /** By name, since the Actuator may have another mapping of this type. */
        @Bean
        SmartInitializingSingleton vardeUiMapping(
            VardeUiController controller,
            @Qualifier("requestMappingHandlerMapping") ObjectProvider<RequestMappingHandlerMapping> mapping
        ) {
            return () -> mapping.ifAvailable(controller::registerWith);
        }

        @Bean
        ApplicationListener<ApplicationReadyEvent> vardeEmbeddedUiUrlLogger(
            VardeUi ui,
            ObjectProvider<VardeUiUserResolver> userResolverProvider,
            VardeUiProperties properties,
            ResourceLoader resourceLoader
        ) {
            return event -> {
                Environment env = event.getApplicationContext().getEnvironment();
                Integer port = env.getProperty("local.server.port", Integer.class);
                if (port == null) {
                    port = env.getProperty("server.port", Integer.class, 8080);
                }
                if (port <= 0) {
                    return;
                }
                boolean ssl = Boolean.parseBoolean(env.getProperty("server.ssl.enabled", "false"));
                String url = formatEmbeddedUrl(
                    ssl,
                    env.getProperty("server.address"),
                    port,
                    env.getProperty("server.servlet.context-path"),
                    ui.basePath()
                );
                String modeLabel = userResolverProvider.getIfAvailable() != null
                    ? "custom"
                    : resolveMode(properties, resourceLoader.getClassLoader()).name().toLowerCase(java.util.Locale.ROOT);
                log.info("Varde UI available at {} (mode={})", url, modeLabel);
            };
        }

        private static VardeUiUserResolver resolveUserResolver(
            VardeUi ui,
            @Nullable VardeUiUserResolver custom,
            VardeUiProperties properties,
            @Nullable ClassLoader classLoader
        ) {
            String mount = ui.basePath().isEmpty() ? "/" : ui.basePath();
            if (custom != null) {
                log.info("Varde UI mounted at {} with custom VardeUiUserResolver", mount);
                return custom;
            }
            VardeUiProperties.Mode mode = resolveMode(properties, classLoader);
            if (mode == VardeUiProperties.Mode.DEV) {
                log.info("Varde UI mounted at {} in dev mode (anonymous operator access enabled)", mount);
                return request -> {
                    Principal principal = request.getUserPrincipal();
                    String name = principal != null && StringUtils.hasText(principal.getName())
                        ? principal.getName()
                        : "dev";
                    return UiUser.operator(name);
                };
            }
            if (!ClassUtils.isPresent(SPRING_SECURITY_CLASS, classLoader)) {
                throw new IllegalStateException("Varde UI is enabled in protected mode without authentication. "
                    + "Register a VardeUiUserResolver bean, add Spring Security to protect '" + mount + "/**', "
                    + "or set varde.ui.mode=dev for local/test environments.");
            }
            List<String> operatorRoles = List.copyOf(properties.getOperatorRoles());
            log.info("Varde UI mounted at {} in protected mode (using authenticated request Principal)", mount);
            return request -> {
                Principal principal = request.getUserPrincipal();
                if (principal == null || !StringUtils.hasText(principal.getName())) {
                    return null;
                }
                boolean isOperator = !operatorRoles.isEmpty()
                    && operatorRoles.stream().anyMatch(request::isUserInRole);
                return isOperator ? UiUser.operator(principal.getName()) : UiUser.viewer(principal.getName());
            };
        }
    }

    /** Standalone JDK HTTP server for non-web applications or when {@code varde.ui.standalone=true}. */
    @Configuration(proxyBeanMethods = false)
    @Conditional({UiEnabledCondition.class, StandaloneUiCondition.class})
    static class StandaloneConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public VardeUiServer vardeUiServer(
            Varde varde,
            BeanFactory beanFactory,
            @VardeDataSource ObjectProvider<DataSource> qualifiedDataSource,
            ObjectProvider<DataSource> defaultDataSource,
            VardeProperties properties,
            VardeUiProperties ui,
            ObjectProvider<ReproRedactor> reproRedactor,
            ObjectProvider<UiModuleCustomizer> customizers,
            ObjectProvider<VardeUiConfigurer> configurers,
            ResourceLoader resourceLoader
        ) {
            DataSource dataSource = VardeDataSources.resolve(beanFactory, properties, qualifiedDataSource, defaultDataSource);
            VardeUiServer.Builder builder = VardeUiServer.builder(varde, dataSource)
                .host(ui.getHost())
                .port(ui.getPort())
                .allowedHosts(ui.getAllowedHosts())
                .requestTimeout(ui.getRequestTimeout())
                .maxConcurrentRequests(ui.getMaxConcurrentRequests())
                .allowUnredactedRepro(ui.isAllowUnredactedRepro());
            reproRedactor.ifAvailable(builder::reproRedactor);
            if (resolveMode(ui, resourceLoader.getClassLoader()) == VardeUiProperties.Mode.DEV) {
                builder.users(_ -> UiUser.operator("dev"));
            }
            customizers.orderedStream().forEach(customizer -> customizer.customize(builder));
            configurers.orderedStream().forEach(configurer -> configurer.configure(builder));
            return builder.build();
        }

        @Bean
        @ConditionalOnMissingBean(name = "vardeUiLifecycle")
        public SmartLifecycle vardeUiLifecycle(VardeUiServer server, VardeProperties properties) {
            return new ManagedLifecycle(properties.isAutoStart(), Integer.MAX_VALUE - 80, server::start, server::close);
        }

        @Bean
        ApplicationListener<ApplicationReadyEvent> vardeStandaloneUiUrlLogger(
            VardeUiServer server,
            VardeUiProperties ui,
            ResourceLoader resourceLoader
        ) {
            return _ -> {
                int port = server.port();
                if (port <= 0) {
                    return;
                }
                String host = normalizeHost(ui.getHost());
                String modeLabel = resolveMode(ui, resourceLoader.getClassLoader()).name().toLowerCase(java.util.Locale.ROOT);
                log.info("Varde UI (standalone) available at http://{}:{} (mode={})", host, port, modeLabel);
            };
        }
    }

    /** Adjusts the dashboard builder before it is built; used to keep optional modules optional. */
    interface UiModuleCustomizer {
        default void customize(VardeUi.Builder builder) {}

        default void customize(VardeUiServer.Builder builder) {}
    }

    /** Mounts the workflow admin actions when {@code varde-workflow} is present; without it the class is never loaded. */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(VardeWorkflows.class)
    static class FlowsUiConfiguration {

        @Bean
        UiModuleCustomizer vardeUiFlowsCustomizer(ObjectProvider<VardeWorkflows> flows) {
            return new UiModuleCustomizer() {
                @Override
                public void customize(VardeUi.Builder builder) {
                    flows.ifAvailable(builder::workflows);
                }

                @Override
                public void customize(VardeUiServer.Builder builder) {
                    flows.ifAvailable(builder::workflows);
                }
            };
        }
    }

    /** Mounts the live feed admin actions when {@code varde-feed} is present; without it the class is never loaded. */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(VardeFeeds.class)
    static class FeedsUiConfiguration {

        @Bean
        UiModuleCustomizer vardeUiFeedsCustomizer(ObjectProvider<VardeFeeds> feeds) {
            return new UiModuleCustomizer() {
                @Override
                public void customize(VardeUi.Builder builder) {
                    feeds.ifAvailable(builder::feeds);
                }

                @Override
                public void customize(VardeUiServer.Builder builder) {
                    feeds.ifAvailable(builder::feeds);
                }
            };
        }
    }
}
