package io.github.khopland.varde.spring;

import javax.sql.DataSource;

import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ObjectProvider;

/**
 * Resolves the {@link DataSource} used by Varde when multiple {@code DataSource} beans exist:
 * explicit {@code varde.data-source} bean name, then {@link VardeDataSource}-qualified bean,
 * then the primary/unique {@code DataSource}.
 */
final class VardeDataSources {

    private VardeDataSources() {}

    static DataSource resolve(
        BeanFactory beanFactory,
        VardeProperties properties,
        ObjectProvider<DataSource> qualifiedDataSource,
        ObjectProvider<DataSource> defaultDataSource
    ) {
        String configuredName = properties.getDataSource();
        if (configuredName != null && !configuredName.isBlank()) {
            return beanFactory.getBean(configuredName.trim(), DataSource.class);
        }
        DataSource qualified = qualifiedDataSource.getIfUnique();
        if (qualified != null) {
            return qualified;
        }
        return defaultDataSource.getObject();
    }
}
