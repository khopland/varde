# Varde Kotlin Spring

Spring entry points for the [Varde Kotlin DSL](../varde-kotlin/README.md). Each function returns a
configurer bean that the starter's auto-configuration collects, exactly like a hand-written
`VardeConfigurer`, `FeedConfigurer`, `WorkflowConfigurer` or `RecurringConfigurer`:

```kotlin
@Configuration(proxyBeanMethods = false)
class VardeConfig {

    @Bean
    fun orderTopics() = vardeTasks {
        topic(Orders) { handle { task -> charge(task.requirePayload()) } }
    }

    @Bean
    fun releaseFeeds() = vardeFeeds {
        feed("releases", atom(url)) { to(RELEASES, Release::id) }
    }

    @Bean
    fun fulfilment() = vardeWorkflows {
        workflow(FULFIL) { flow, order -> flow.step("charge") { payments.charge(order.id) } }
    }

    @Bean
    fun schedules() = vardeRecurring {
        fixedRate("nightly-digest", DIGEST, "daily", 1.days)
    }
}
```

`vardeTasks(flows) { }` takes the `VardeFlows` bean when a topic uses `checkpointed { }`; the configurer
beans and the flows bean do not depend on each other, so there is no cycle.

The module also registers a `KotlinModule` bean so Spring Boot's `JsonMapper` — and therefore Varde's
Jackson codec — understands data classes without further setup. When there is no Jackson
auto-configuration at all, it contributes a Kotlin-aware `JsonMapper`.

## Build a Kotlin Spring app

```kotlin
dependencies {
    implementation("io.github.khopland.varde:varde-kotlin-spring")
    implementation("io.github.khopland.varde:varde-recurring")   // if you use vardeRecurring
}
```

Add the Kotlin all-open plugin with the `spring` preset so `@Component`/`@Service`/`@Transactional`
classes can be proxied — Kotlin declares them `final`:

```xml
<configuration>
  <compilerPlugins>
    <plugin>spring</plugin>
  </compilerPlugins>
</configuration>
<dependencies>
  <dependency>
    <groupId>org.jetbrains.kotlin</groupId>
    <artifactId>kotlin-maven-allopen</artifactId>
    <version>${kotlin.version}</version>
  </dependency>
</dependencies>
```

`examples/kotlin-quickstart` is a complete app with this setup: transactional push, a recurring digest
and the admin UI, all in Kotlin.

## Gotchas

- **`@Configuration` classes must set `proxyBeanMethods = false`**, and so must `@SpringBootApplication`.
- **`checkpointed { }` needs a `VardeFlows`.** Inject it: `vardeTasks(flows) { }`.
- **The standalone API lives in `varde-kotlin`.** This module only adds the Spring entry points and the
  `KotlinModule` bean, so a non-Spring application keeps `varde-kotlin` alone.
