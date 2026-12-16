package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Decision
import io.github.khopland.varde.feed.source.CursorCodec
import io.github.khopland.varde.feed.source.CursorSource
import io.github.khopland.varde.feed.source.Page
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.io.PrintWriter
import java.sql.Connection
import java.sql.SQLException
import java.util.logging.Logger
import javax.sql.DataSource

class StandaloneTest {

    data class Order(val id: String)

    private fun emptySource(): CursorSource<Order, Long> = object : CursorSource<Order, Long> {
        override fun cursors(): CursorCodec<Long> = CursorCodec.number()
        override fun beginning(partition: String): Long = 0L
        override fun read(partition: String, cursor: Long, max: Int): Page<Order, Long> = Page.empty(cursor)
    }

    /** The engine must not touch the database until start(), so every call fails loudly. */
    private fun unusedDataSource(): DataSource = object : DataSource {
        override fun getConnection(): Connection = throw SQLException("unused")
        override fun getConnection(username: String?, password: String?): Connection = throw SQLException("unused")
        override fun getLogWriter(): PrintWriter = PrintWriter(System.out)
        override fun setLogWriter(out: PrintWriter?) = Unit
        override fun setLoginTimeout(seconds: Int) = Unit
        override fun getLoginTimeout(): Int = 0
        override fun getParentLogger(): Logger = Logger.getGlobal()
        override fun <T : Any?> unwrap(iface: Class<T>?): T = throw SQLException("unused")
        override fun isWrapperFor(iface: Class<*>?): Boolean = false
    }

    @Test
    fun `builds one engine from all three tiers`() {
        val engine = varde(unusedDataSource()) {
            tasks {
                topic<Order>("orders") {
                    handle { Decision.success() }
                }
            }
            feeds {
                feed("releases", emptySource()) {
                    onPage { _, _ -> }
                }
            }
            workflows {
                workflow<Order, String>("order-flow") { _, order -> order.id }
            }
        }

        assertThat(engine.isRunning()).isFalse()
    }

    @Test
    fun `a block with recurring schedules must use the application form`() {
        val digest = topicRef<String>("digest")

        assertThatThrownBy {
            varde(unusedDataSource()) {
                tasks { topic<Order>("orders") { handle { } } }
                recurring { fixedRate("nightly", digest, "daily", 1.hours) }
            }
        }.isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("vardeApplication")
    }

    @Test
    fun `the application form exposes the scheduler only when schedules are declared`() {
        val app = vardeApplication(unusedDataSource()) {
            tasks { topic<Order>("orders") { handle { } } }
        }

        assertThat(app.scheduler).isNull()
        assertThat(app.isRunning()).isFalse()
    }
}
