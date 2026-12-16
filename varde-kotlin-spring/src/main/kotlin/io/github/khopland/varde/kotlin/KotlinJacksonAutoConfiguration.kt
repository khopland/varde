package io.github.khopland.varde.kotlin

import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.context.annotation.Bean
import tools.jackson.databind.json.JsonMapper
import tools.jackson.module.kotlin.KotlinModule

/**
 * Makes Kotlin data classes work out of the box in Spring:
 *
 * <ul>
 *   <li>registers [KotlinModule] as a bean, which Spring Boot's Jackson auto-configuration adds to its
 *       `JsonMapper` (and therefore to Varde's Jackson codec);</li>
 *   <li>provides a Kotlin-aware `JsonMapper` when the application has no Jackson auto-configuration at
 *       all, so Varde does not silently fall back to a mapper that cannot build data classes.</li>
 * </ul>
 */
@AutoConfiguration(afterName = ["org.springframework.boot.jackson.autoconfigure.JacksonAutoConfiguration"])
@ConditionalOnClass(name = ["tools.jackson.databind.json.JsonMapper", "tools.jackson.module.kotlin.KotlinModule"])
class KotlinJacksonAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(KotlinModule::class)
    fun vardeKotlinModule(): KotlinModule = KotlinModule.Builder().build()

    /** The fallback mapper for an application without Spring Boot's Jackson auto-configuration. */
    @Bean
    @ConditionalOnMissingBean(JsonMapper::class)
    fun vardeKotlinJsonMapper(modules: ObjectProvider<KotlinModule>): JsonMapper =
        JsonMapper.builder()
            .addModule(modules.getIfAvailable { KotlinModule.Builder().build() })
            .build()
}
