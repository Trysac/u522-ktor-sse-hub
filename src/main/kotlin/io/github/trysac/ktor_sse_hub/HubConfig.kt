package io.github.trysac.ktor_sse_hub

import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

private const val DEFAULT_HEARTBEAT_SECONDS = 15

/** Settings of an [SseHub]; invalid values throw [IllegalArgumentException]. */
public data class HubConfig(
    /** Events kept per channel for replay. */
    val historySize: Int = DEFAULT_HISTORY_SIZE,
    /** Events a subscriber may have waiting before it is closed as slow. */
    val queueSize: Int = DEFAULT_QUEUE_SIZE,
    /** Quiet time after which a ping comment is sent. */
    val heartbeat: Duration = DEFAULT_HEARTBEAT_SECONDS.seconds,
    /** Maximum number of channels kept; idle ones are evicted first. */
    val maxChannels: Int = DEFAULT_MAX_CHANNELS,
    /** Maximum UTF-8 size of the data of one event. */
    val maxEventBytes: Int = DEFAULT_MAX_EVENT_BYTES,
) {
    init {
        require(historySize >= 0) { "historySize must not be negative" }
        require(queueSize >= 1) { "queueSize must be at least 1" }
        require(heartbeat.isPositive()) { "heartbeat must be positive" }
        require(maxChannels >= 1) { "maxChannels must be at least 1" }
        require(maxEventBytes >= 1) { "maxEventBytes must be at least 1" }
    }

    /** Defaults. */
    public companion object {
        /** Default history size. */
        public const val DEFAULT_HISTORY_SIZE: Int = 100

        /** Default queue size. */
        public const val DEFAULT_QUEUE_SIZE: Int = 256

        /** Default channel limit. */
        public const val DEFAULT_MAX_CHANNELS: Int = 1000

        /** Default event data limit in bytes. */
        public const val DEFAULT_MAX_EVENT_BYTES: Int = 65536
    }
}
