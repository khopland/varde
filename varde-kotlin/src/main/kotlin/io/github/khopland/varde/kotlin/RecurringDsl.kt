package io.github.khopland.varde.kotlin

import io.github.khopland.varde.PayloadCodecs
import io.github.khopland.varde.TopicRef
import io.github.khopland.varde.Varde
import io.github.khopland.varde.jackson.JacksonPayloadCodecs
import io.github.khopland.varde.recurring.RecurringSchedule
import io.github.khopland.varde.recurring.VardeScheduler
import io.github.khopland.varde.spring.RecurringConfigurer
import tools.jackson.databind.json.JsonMapper
import java.time.Duration
import java.time.ZoneId
import java.time.ZoneOffset
import java.util.function.Supplier
import javax.sql.DataSource

/**
 * Recurring schedule declarations (fixed rate or cron), as `RecurringSchedule` beans are in Spring:
 *
 * ```
 * @Bean
 * fun schedules() = vardeRecurring {
 *     fixedRate("nightly-digest", DIGEST, "daily", 1.days)
 *     cron("weekly-report", REPORT, "weekly", "0 6 * * 1", ZoneId.of("Europe/Oslo"))
 * }
 * ```
 */
@VardeDsl
class RecurringDsl {
    internal val schedules = mutableListOf<RecurringSchedule<*>>()
    private val names = mutableSetOf<String>()

    /** Fires [topic] every [interval], starting from the scheduler's clock. */
    fun <T : Any> fixedRate(
        name: String,
        topic: TopicRef<T>,
        identifier: String,
        interval: Duration,
        payload: T? = null,
        headers: Map<String, String> = emptyMap(),
    ) {
        add(name, RecurringSchedule.fixedRate(name, topic, identifier, payload, interval).withHeaders(headers))
    }

    /** Fires [topic] on a five-field cron [expression]. */
    fun <T : Any> cron(
        name: String,
        topic: TopicRef<T>,
        identifier: String,
        expression: String,
        zone: ZoneId = ZoneOffset.UTC,
        payload: T? = null,
        headers: Map<String, String> = emptyMap(),
    ) {
        add(name, RecurringSchedule.cron(name, topic, identifier, payload, expression, zone).withHeaders(headers))
    }

    private fun add(name: String, schedule: RecurringSchedule<*>) {
        require(names.add(name)) { "Duplicate recurring schedule: '$name'" }
        schedules += schedule
    }
}

/** Spring-facing entry point: a [RecurringConfigurer] bean holding recurring schedule declarations. */
fun vardeRecurring(block: RecurringDsl.() -> Unit): RecurringConfigurer {
    val dsl = RecurringDsl().apply(block)
    return RecurringConfigurer { register -> dsl.schedules.forEach { register.accept(it) } }
}

/**
 * A scheduler for the standalone `varde(dataSource) { }` path, sharing the same JSON codecs:
 *
 * ```
 * val varde = varde(dataSource) { ... }
 * val scheduler = varde.scheduler(dataSource).apply {
 *     register(VardeRecurring.schedules(...)) // or build schedules with RecurringDsl
 * }
 * ```
 */
fun Varde.scheduler(
    dataSource: DataSource,
    jsonMapper: JsonMapper = defaultJsonMapper(),
    migrateSchema: Boolean = true,
    clockOffset: () -> Duration = { Duration.ZERO },
): VardeScheduler = VardeScheduler(
    dataSource,
    this,
    PayloadCodecs.chain(listOf(JacksonPayloadCodecs(jsonMapper), PayloadCodecs.builtIn())),
    Supplier { clockOffset() },
    migrateSchema,
)
