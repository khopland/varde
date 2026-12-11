package io.github.khopland.varde.spring.test;

import javax.sql.DataSource;

import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.spring.VardeAutoConfiguration;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.core.type.AnnotatedTypeMetadata;

/**
 * Provides an embedded Postgres {@link DataSource} for {@link VardeTest} when the test does not
 * configure one: no {@code DataSource} bean, no {@code JdbcConnectionDetails} (e.g. a Testcontainers
 * {@code @ServiceConnection}) and no {@code spring.datasource.url}. One database, cloned from a
 * pre-migrated template, lives as long as the cached Spring context.
 */
@AutoConfiguration(
    before = VardeAutoConfiguration.class,
    beforeName = "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration"
)
@ConditionalOnClass(EmbeddedVardePostgres.class)
@ConditionalOnProperty(name = VardeTestContextCustomizerFactory.EMBEDDED_POSTGRES_PROPERTY, havingValue = "true")
@ConditionalOnMissingBean(
    type = {"javax.sql.DataSource", "org.springframework.boot.jdbc.autoconfigure.JdbcConnectionDetails"}
)
@Conditional(VardeTestEmbeddedPostgresAutoConfiguration.NoDataSourceUrlCondition.class)
public class VardeTestEmbeddedPostgresAutoConfiguration {

    @Bean(destroyMethod = "close")
    EmbeddedVardePostgres.TestDatabase vardeTestDatabase() {
        return EmbeddedVardePostgres.createDatabase();
    }

    // The pool is owned (and closed) by the TestDatabase bean, which also drops the database
    @Bean(destroyMethod = "")
    DataSource dataSource(EmbeddedVardePostgres.TestDatabase vardeTestDatabase) {
        return vardeTestDatabase.dataSource();
    }

    static final class NoDataSourceUrlCondition implements Condition {
        @Override
        public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
            return !context.getEnvironment().containsProperty("spring.datasource.url");
        }
    }
}
