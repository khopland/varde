package io.github.khopland.varde.spring;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Properties;
import javax.sql.DataSource;

import io.github.khopland.varde.Varde;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ObjectProvider;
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
@ConditionalOnProperty(prefix = "varde", name = {"enabled", "dedicated-heartbeat-pool"}, havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(VardeProperties.class)
public class VardeHeartbeatPoolAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(VardeHeartbeatPoolAutoConfiguration.class);

    @Bean
    @ConditionalOnMissingBean({VardeHeartbeatPool.class, Varde.class})
    public VardeHeartbeatPool vardeHeartbeatPool(
        BeanFactory beanFactory,
        @VardeDataSource ObjectProvider<DataSource> qualifiedDataSource,
        ObjectProvider<DataSource> defaultDataSource,
        VardeProperties properties
    ) {
        if (properties.producerOnly()) {
            return new VardeHeartbeatPool(null, () -> {});
        }
        DataSource dataSource = VardeDataSources.resolve(beanFactory, properties, qualifiedDataSource, defaultDataSource);
        HikariDataSource primary = unwrapHikari(dataSource);
        if (primary == null || primary.getJdbcUrl() == null) {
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
            if (primary.getCredentialsProvider() != null) {
                cfg.setCredentialsProvider(primary.getCredentialsProvider());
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
            if (primary.getConnectionInitSql() != null) {
                cfg.setConnectionInitSql(primary.getConnectionInitSql());
            }
            if (primary.getConnectionTestQuery() != null) {
                cfg.setConnectionTestQuery(primary.getConnectionTestQuery());
            }
            cfg.setTransactionIsolation(primary.getTransactionIsolation() != null
                ? primary.getTransactionIsolation()
                : "TRANSACTION_READ_COMMITTED");
            if (primary.getExceptionOverride() != null) {
                cfg.setExceptionOverride(primary.getExceptionOverride());
            } else if (primary.getExceptionOverrideClassName() != null) {
                cfg.setExceptionOverrideClassName(primary.getExceptionOverrideClassName());
            }
            if (primary.getMetricRegistry() != null) {
                cfg.setMetricRegistry(primary.getMetricRegistry());
            }
            cfg.setInitializationFailTimeout(primary.getInitializationFailTimeout());
            cfg.setMaxLifetime(primary.getMaxLifetime());
            cfg.setKeepaliveTime(primary.getKeepaliveTime());
            cfg.setIdleTimeout(primary.getIdleTimeout());
            Properties dsProps = primary.getDataSourceProperties();
            if (dsProps != null && !dsProps.isEmpty()) {
                Properties copy = new Properties();
                copy.putAll(dsProps);
                cfg.setDataSourceProperties(copy);
            }
            cfg.setMaximumPoolSize(2);
            cfg.setMinimumIdle(1);
            // A third of the lease, from 1 to 10 s. An endless lease doesn't fit in milliseconds
            Duration lease = properties.getNodeLease();
            cfg.setConnectionTimeout(lease.toSeconds() >= 30 ? 10_000 : Math.max(lease.toMillis() / 3, 1_000));
            cfg.setPoolName("varde-heartbeat");
            HikariDataSource hb = new HikariDataSource(cfg);
            return new VardeHeartbeatPool(hb, hb::close);
        } catch (RuntimeException e) {
            log.warn("Could not create dedicated heartbeat Hikari pool; falling back to primary DataSource: {}", e.getMessage());
            return new VardeHeartbeatPool(null, () -> {});
        }
    }

    private static @Nullable HikariDataSource unwrapHikari(DataSource ds) {
        if (ds instanceof HikariDataSource h) {
            return h;
        }
        try {
            if (ds.isWrapperFor(HikariDataSource.class)) {
                return ds.unwrap(HikariDataSource.class);
            }
        } catch (SQLException e) {
            log.debug("Failed to unwrap DataSource to HikariDataSource: {}", e.getMessage());
        }
        return null;
    }
}
