package io.github.khopland.varde.spring;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

import org.springframework.beans.factory.annotation.Qualifier;

/**
 * Qualifier annotation marking the {@link javax.sql.DataSource} bean that Varde should use when
 * an application configures multiple data sources.
 *
 * <p>Precedence: {@code varde.data-source} bean name property, then a {@code @VardeDataSource}-qualified
 * bean, then the default/primary {@link javax.sql.DataSource} bean.
 */
@Target({ElementType.FIELD, ElementType.METHOD, ElementType.PARAMETER, ElementType.TYPE, ElementType.ANNOTATION_TYPE})
@Retention(RetentionPolicy.RUNTIME)
@Documented
@Qualifier
public @interface VardeDataSource {
}
