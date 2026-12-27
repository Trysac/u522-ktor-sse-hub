package io.github.trysac.ktor_sse_hub

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout

private const val POLL_MILLIS = 5L
private const val WAIT_MILLIS = 10_000L

/** Waits until [channel] has exactly [count] subscribers. */
internal suspend fun awaitSubscribers(
    hub: SseHub,
    channel: String,
    count: Int,
) {
    withContext(Dispatchers.Default) {
        withTimeout(WAIT_MILLIS) {
            while (hub.stats(channel).subscribers != count) {
                delay(POLL_MILLIS)
            }
        }
    }
}

/** Subscribes with [lastEventId], then closes the hub and returns the replayed events. */
internal suspend fun collectReplay(
    hub: SseHub,
    channel: String,
    lastEventId: Long?,
): List<HubEvent> =
    coroutineScope {
        val out = mutableListOf<HubEvent>()
        val job = launch { hub.subscribe(channel, lastEventId).toList(out) }
        awaitSubscribers(hub, channel, 1)
        hub.close()
        job.join()
        out
    }
