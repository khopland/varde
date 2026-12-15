package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Decision
import io.github.khopland.varde.Varde
import io.github.khopland.varde.feed.VardeFeeds
import io.github.khopland.varde.feed.test.MemoryFeed
import io.github.khopland.varde.flow.FlowTester
import io.github.khopland.varde.flow.RunOutcome
import io.github.khopland.varde.flow.VardeFlows
import io.github.khopland.varde.junit.VardeTester
import io.github.khopland.varde.spring.test.VardeTest
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.ApplicationContext
import org.springframework.context.annotation.Bean
import tools.jackson.module.kotlin.KotlinModule
import java.util.concurrent.CopyOnWriteArrayList

/**
 * End-to-end proof that the three Spring entry points are discovered as beans and that everything a
 * Kotlin application needs — codecs for data classes, task registrations, feeds and workflows — is
 * wired without extra configuration.
 */
@SpringBootTest(classes = [SpringDslE2eTest.App::class])
@VardeTest(processing = VardeTest.Processing.MANUAL)
class SpringDslE2eTest {

    @SpringBootApplication(proxyBeanMethods = false)
    class App {

        @Bean
        fun releases() = MemoryFeed.of<Release>()

        @Bean
        fun orderTopics() = vardeTasks {
            topic<Order>("kt-orders") {
                handle { task ->
                    ORDERS += task.requirePayload()
                    Decision.success()
                }
            }
            topic<Release>("kt-released") {
                handle { task ->
                    RELEASES += task.requirePayload()
                    Decision.success()
                }
            }
        }

        @Bean
        fun releaseFeed(releases: MemoryFeed<Release>) = vardeFeeds {
            feed("kt-releases", releases) { to(topicRef<Release>("kt-released"), Release::id) }
        }

        @Bean
        fun fulfilmentWorkflow() = vardeWorkflows {
            workflow<Order, Receipt>("kt-fulfil") { flow, order ->
                flow.step("charge") { Receipt(order.id, order.total) }
            }
        }
    }

    data class Order(val id: String, val total: Int, val coupon: String? = null)

    data class Receipt(val orderId: String, val total: Int)

    data class Release(val id: String, val title: String)

    @Autowired lateinit var context: ApplicationContext
    @Autowired lateinit var varde: Varde
    @Autowired lateinit var tester: VardeTester
    @Autowired lateinit var feeds: VardeFeeds
    @Autowired lateinit var flows: VardeFlows
    @Autowired lateinit var releases: MemoryFeed<Release>

    @Test
    fun `the Kotlin Jackson module is registered for Spring`() {
        assertThat(context.getBeansOfType(KotlinModule::class.java)).hasSize(1)
    }

    @Test
    fun `a vardeTasks bean is discovered and decodes data classes`() {
        varde.push(ORDERS_TOPIC, "order-1", Order("order-1", 2500))

        tester.drain(ORDERS_TOPIC)

        assertThat(ORDERS).containsExactly(Order("order-1", 2500))
    }

    @Test
    fun `a vardeFeeds bean is discovered and routes typed entries`() {
        releases.append(Release("r-1", "first release"))

        assertThat(feeds.isRunning()).isTrue()
        feeds.pollNow("kt-releases", "0")
        tester.claimOnly(feeds.feeds().single().topic()).use { tester.awaitIdle() }
        tester.drainOnly(RELEASED_TOPIC)

        assertThat(RELEASES).contains(Release("r-1", "first release"))
    }

    @Test
    fun `a vardeWorkflows bean is discovered and journals typed steps`() {
        val flowTester = FlowTester.of(flows, tester)

        val run = flowTester.start(FULFIL, "order-1", Order("order-1", 1200))
        val outcome = flowTester.runToEnd(run)

        assertThat(outcome).isInstanceOf(RunOutcome.Completed::class.java)
        assertThat((outcome as RunOutcome.Completed<Receipt>).output()).isEqualTo(Receipt("order-1", 1200))
    }

    companion object {
        val ORDERS_TOPIC = topicRef<Order>("kt-orders")
        val RELEASED_TOPIC = topicRef<Release>("kt-released")
        val FULFIL = workflowRef<Order, Receipt>("kt-fulfil")

        val ORDERS = CopyOnWriteArrayList<Order>()
        val RELEASES = CopyOnWriteArrayList<Release>()
    }
}
