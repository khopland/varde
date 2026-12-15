package io.github.khopland.varde.kotlin

import java.time.Duration

/** `30.seconds` instead of `Duration.ofSeconds(30)`. */
val Int.milliseconds: Duration get() = Duration.ofMillis(toLong())
val Int.seconds: Duration get() = Duration.ofSeconds(toLong())
val Int.minutes: Duration get() = Duration.ofMinutes(toLong())
val Int.hours: Duration get() = Duration.ofHours(toLong())
val Int.days: Duration get() = Duration.ofDays(toLong())

/** `500L.milliseconds` for values that are already `Long`. */
val Long.milliseconds: Duration get() = Duration.ofMillis(this)
val Long.seconds: Duration get() = Duration.ofSeconds(this)
val Long.minutes: Duration get() = Duration.ofMinutes(this)
val Long.hours: Duration get() = Duration.ofHours(this)
val Long.days: Duration get() = Duration.ofDays(this)
