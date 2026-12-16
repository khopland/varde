package com.example.kotlinquickstart

import io.github.khopland.varde.Ordering
import io.github.khopland.varde.kotlin.milliseconds
import io.github.khopland.varde.kotlin.minutes
import io.github.khopland.varde.kotlin.requirePayload
import io.github.khopland.varde.kotlin.topicOptions
import io.github.khopland.varde.kotlin.vardeRecurring
import io.github.khopland.varde.kotlin.vardeTasks
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import java.util.concurrent.CopyOnWriteArrayList

/**
 * `proxyBeanMethods = false` is required: Kotlin classes are final and cannot be CGLIB-proxied.
 *
 * The `vardeTasks` / `vardeRecurring` beans are picked up by the starter's auto-configuration, exactly
 * like a hand-written `VardeConfigurer`.
 */
@Configuration(proxyBeanMethods = false)
class VardeConfig {

    private val digests = CopyOnWriteArrayList<String>()

    /** What the recurring schedule emitted, for the test. */
    fun digestsSent(): List<String> = digests

    @Bean
    fun orderTopics(orderHandlers: OrderHandlers) = vardeTasks {
        topic(
            Topics.ORDER_FULFILLMENT,
            topicOptions {
                ordering = Ordering.SINGULAR
                concurrency = 4
                batchSize = 10
                pollInterval = 25.milliseconds
            },
        ) {
            handle { task -> orderHandlers.handleOrderFulfillment(task) }
        }

        topic(
            Topics.ORDER_DIGEST,
            topicOptions {
                concurrency = 1
                batchSize = 1
                pollInterval = 25.milliseconds
            },
        ) {
            handle { task -> digests += task.requirePayload() }
        }
    }

    @Bean
    fun digestSchedule() = vardeRecurring {
        fixedRate("order-digest", Topics.ORDER_DIGEST, "digest-singleton", 5.minutes, payload = "send-digest")
    }
}
