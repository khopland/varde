package io.github.khopland.varde.kotlin

import io.github.khopland.varde.PayloadCodecs
import io.github.khopland.varde.TopicRef
import io.github.khopland.varde.Varde
import io.github.khopland.varde.jackson.JacksonPayloadCodecs
import io.github.khopland.varde.recurring.RecurringSchedule
import io.github.khopland.varde.recurring.VardeScheduler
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
    private val declared = mutableListOf<RecurringSchedule<*>>()
    private val names = mutableSetOf<String>()

    /** The schedules declared so far, in declaration order. */
    val schedules: List<RecurringSchedule<*>> get() = declared

    /** Fires [topic] every [interval], starting from the scheduler's clock. */
    fun <T : Any> fixedRate(
        name: String,
        topic: TopicRef<T>,
        identifier: String,
        interval: Duration,
        payload: T? = null,
        headers: Map<String, String> = emptyMap(),
    ): RecurringSchedule<T> = add(
        RecurringSchedule.fixedRate(name, topic, identifier, payload, interval).withHeaders(headers),
    )

    /** Fires [topic] on a five-field cron [expression]. */
    fun <T : Any> cron(
        name: String,
        topic: TopicRef<T>,
        identifier: String,
        expression: String,
        zone: ZoneId = ZoneOffset.UTC,
        payload: T? = null,
        headers: Map<String, String> = emptyMap(),
    ): RecurringSchedule<T> = add(
        RecurringSchedule.cron(name, topic, identifier, payload, expression, zone).withHeaders(headers),
    )

    private fun <T : Any> add(schedule: RecurringSchedule<T>): RecurringSchedule<T> {
        require(names.add(schedule.name())) { "Duplicate recurring schedule: '${schedule.name()}'" }
        declared += schedule
        return schedule
    }
}

/** Registers every declared schedule on [scheduler]. */
@Suppress("UNCHECKED_CAST")
fun RecurringDsl.applyTo(scheduler: VardeScheduler) {
    schedules.forEach { scheduler.register(it as RecurringSchedule<Any>) }
}

/**
 * A scheduler for a hand-built [Varde] engine, sharing the engine's schema:
 *
 * ```
 * val varde = varde(dataSource) { ... }
 * val scheduler = varde.scheduler(dataSource)
 * scheduler.register(RecurringSchedule.fixedRate("nightly", DIGEST, "daily", null, 1.days))
 * scheduler.start()
 * ```
 *
 * Prefer `vardeApplication(dataSource) { recurring { } }`: it starts and closes the scheduler with
 * the application and shares the configured JSON mapper.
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
