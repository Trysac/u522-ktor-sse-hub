package io.github.trysac.ktor_sse_hub

/** Counters of one channel. */
public data class ChannelStats(
    /** Subscribers currently attached. */
    val subscribers: Int,
    /** Events published since the channel was created. */
    val published: Long,
    /** Events that did not fit in a slow subscriber's queue. */
    val dropped: Long,
)
