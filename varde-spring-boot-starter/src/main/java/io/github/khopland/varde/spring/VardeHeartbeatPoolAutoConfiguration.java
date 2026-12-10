package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.Properties;
import javax.sql.DataSource;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Creates a small dedicated 2-connection Hikari pool for Varde heartbeats (H4), completely
 * isolated from application and worker {@link DataSource} saturation.
 */
@AutoConfiguration(before = VardeAutoConfiguration.class, afterName = {
    "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration"
})
@ConditionalOnClass(HikariDataSource.class)
@ConditionalOnBean(DataSource.class)
@ConditionalOnProperty(prefix = "varde", name = "dedicated-heartbeat-pool", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(VardeProperties.class)
public class VardeHeartbeatPoolAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(VardeHeartbeatPoolAutoConfiguration.class);

    @Bean
    @ConditionalOnMissingBean
    public VardeHeartbeatPool vardeHeartbeatPool(DataSource dataSource, VardeProperties properties) {
        if (!(dataSource instanceof HikariDataSource primary) || primary.getJdbcUrl() == null) {
            return new VardeHeartbeatPool(null, () -> {});
        }
        try {
            HikariConfig cfg = new HikariConfig();
            cfg.setJdbcUrl(primary.getJdbcUrl());
            if (primary.getUsername() != null) {
                cfg.setUsername(primary.getUsername());
            }
            if (primary.getPassword() != null) {
                cfg.setPassword(primary.getPassword());
            }
            if (primary.getDriverClassName() != null) {
                cfg.setDriverClassName(primary.getDriverClassName());
            }
            if (primary.getCatalog() != null) {
                cfg.setCatalog(primary.getCatalog());
            }
            if (primary.getSchema() != null) {
                cfg.setSchema(primary.getSchema());
            }
            Properties dsProps = primary.getDataSourceProperties();
            if (dsProps != null && !dsProps.isEmpty()) {
                Properties copy = new Properties();
                copy.putAll(dsProps);
                cfg.setDataSourceProperties(copy);
            }
            cfg.setMaximumPoolSize(2);
            cfg.setMinimumIdle(1);
            long connTimeoutMs = Math.clamp(properties.getNodeLease().toMillis() / 3, 1_000L, Duration.ofSeconds(10).toMillis());
            cfg.setConnectionTimeout(connTimeoutMs);
            cfg.setPoolName("varde-heartbeat");
            HikariDataSource hb = new HikariDataSource(cfg);
            return new VardeHeartbeatPool(hb, hb::close);
        } catch (RuntimeException e) {
            log.warn("Could not create dedicated heartbeat Hikari pool; falling back to primary DataSource: {}", e.getMessage());
            return new VardeHeartbeatPool(null, () -> {});
        }
    }
}
