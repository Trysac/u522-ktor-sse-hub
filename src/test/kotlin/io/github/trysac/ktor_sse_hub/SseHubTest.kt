package io.github.trysac.ktor_sse_hub

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.yield
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import kotlin.time.Duration

/** Tests of the hub without HTTP. */
class SseHubTest {
    @Test
    fun subscribeReturnsFlowOfHubEvent() {
        val flow: Flow<HubEvent> = SseHub(HubConfig()).subscribe("a")
        assertTrue(flow.toString().isNotEmpty())
    }

    @Test
    fun idsGrowByOnePerChannel() {
        val hub = SseHub(HubConfig())
        assertEquals(1L, hub.publish("a", HubEvent("x")))
        assertEquals(2L, hub.publish("a", HubEvent("y")))
        assertEquals(1L, hub.publish("b", HubEvent("z")))
        assertEquals(ChannelStats(0, 2L, 0L), hub.stats("a"))
        assertEquals(ChannelStats(0, 0L, 0L), hub.stats("unknown"))
    }

    @Test
    fun replaysAfterLastEventIdWithoutGapOrDuplicate() =
        runBlocking<Unit> {
            val hub = SseHub(HubConfig())
            repeat(10) { hub.publish("c", HubEvent("e${it + 1}")) }
            val got = hub.subscribe("c", 5L).take(5).toList()
            assertEquals(listOf(6L, 7L, 8L, 9L, 10L), got.map { it.id })
            assertEquals(0, hub.stats("c").subscribers)
        }

    @Test
    fun replayThenLiveEvents() =
        runBlocking<Unit> {
            val hub = SseHub(HubConfig())
            repeat(3) { hub.publish("c", HubEvent("e")) }
            val pending = async { hub.subscribe("c", 2L).take(2).toList() }
            awaitSubscribers(hub, "c", 1)
            hub.publish("c", HubEvent("live"))
            assertEquals(listOf(3L, 4L), pending.await().map { it.id })
        }

    @Test
    fun firstEventIsResetWhenHistoryLostTheId() =
        runBlocking<Unit> {
            val hub = SseHub(HubConfig(historySize = 3))
            repeat(10) { hub.publish("c", HubEvent("e")) }
            val got = hub.subscribe("c", 2L).take(4).toList()
            assertEquals("reset", got[0].event)
            assertEquals(listOf(0L, 8L, 9L, 10L), got.map { it.id })
        }

    @Test
    fun resetWhenClientIsAheadOfTheChannel() =
        runBlocking<Unit> {
            val hub = SseHub(HubConfig())
            repeat(3) { hub.publish("c", HubEvent("e")) }
            assertEquals("reset", hub.subscribe("c", 99L).first().event)
        }

    @Test
    fun noReplayWhenClientIsUpToDate() =
        runBlocking<Unit> {
            val hub = SseHub(HubConfig())
            repeat(3) { hub.publish("c", HubEvent("e")) }
            val pending = async { hub.subscribe("c", 3L).first() }
            awaitSubscribers(hub, "c", 1)
            hub.publish("c", HubEvent("next"))
            assertEquals(4L, pending.await().id)
        }

    @Test
    fun leavingClientLowersSubscribers() =
        runBlocking<Unit> {
            val hub = SseHub(HubConfig())
            val job = launch { hub.subscribe("c").collect { } }
            awaitSubscribers(hub, "c", 1)
            assertEquals(1, hub.stats("c").subscribers)
            job.cancelAndJoin()
            assertEquals(0, hub.stats("c").subscribers)
        }

    @Test
    fun slowSubscriberIsClosedAndOthersKeepReceiving() =
        runBlocking<Unit> {
            val hub = SseHub(HubConfig(queueSize = 2))
            val gate = CompletableDeferred<Unit>()
            var slowError: Throwable? = null
            val fast = mutableListOf<HubEvent>()
            val slow =
                launch {
                    slowError = runCatching { hub.subscribe("c").collect { gate.await() } }.exceptionOrNull()
                }
            val fastJob = launch { hub.subscribe("c").toList(fast) }
            awaitSubscribers(hub, "c", 2)
            repeat(10) {
                hub.publish("c", HubEvent("m$it"))
                yield()
            }
            assertEquals(1L, hub.stats("c").dropped)
            assertEquals(1, hub.stats("c").subscribers)
            gate.complete(Unit)
            slow.join()
            hub.close()
            fastJob.join()
            assertTrue(slowError is SlowConsumerException)
            assertEquals("slow_consumer", (slowError as SlowConsumerException).code)
            assertEquals((1L..10L).toList(), fast.map { it.id })
        }

    @Test
    fun closeEndsStreamsAndRejectsPublish() =
        runBlocking<Unit> {
            val hub = SseHub(HubConfig())
            val pending = async { hub.subscribe("c").toList() }
            awaitSubscribers(hub, "c", 1)
            hub.publish("c", HubEvent("last"))
            hub.close()
            hub.close()
            assertEquals(listOf(1L), pending.await().map { it.id })
            val error = assertThrows<HubClosedException> { hub.publish("c", HubEvent("x")) }
            assertEquals("hub_closed", error.code)
            assertThrows<HubClosedException> { hub.subscribe("c").toList() }
        }

    @Test
    fun channelLimitEvictsIdleChannelsThenFails() =
        runBlocking<Unit> {
            val hub = SseHub(HubConfig(maxChannels = 2))
            hub.publish("a", HubEvent("x"))
            hub.publish("b", HubEvent("x"))
            hub.publish("c", HubEvent("x"))
            assertEquals(0L, hub.stats("a").published)
            val jobs = listOf("b", "c").map { name -> launch { hub.subscribe(name).collect { } } }
            awaitSubscribers(hub, "b", 1)
            awaitSubscribers(hub, "c", 1)
            val error = assertThrows<HubLimitException> { hub.publish("d", HubEvent("x")) }
            assertEquals("channel_limit", error.code)
            hub.close()
            jobs.forEach { it.join() }
        }

    @Test
    fun rejectsInvalidInput() {
        val hub = SseHub(HubConfig(maxEventBytes = 4))
        assertThrows<IllegalArgumentException> { hub.publish("", HubEvent("x")) }
        assertThrows<IllegalArgumentException> { hub.publish("a\nb", HubEvent("x")) }
        assertThrows<IllegalArgumentException> { hub.subscribe("x".repeat(129)) }
        assertThrows<IllegalArgumentException> { hub.subscribe("a", -1L) }
        assertThrows<IllegalArgumentException> { hub.publish("a", HubEvent("12345")) }
        assertEquals(1L, hub.publish("a", HubEvent("1234")))
    }

    @Test
    fun rejectsInvalidConfig() {
        assertThrows<IllegalArgumentException> { HubConfig(historySize = -1) }
        assertThrows<IllegalArgumentException> { HubConfig(queueSize = 0) }
        assertThrows<IllegalArgumentException> { HubConfig(heartbeat = Duration.ZERO) }
        assertThrows<IllegalArgumentException> { HubConfig(maxChannels = 0) }
        assertThrows<IllegalArgumentException> { HubConfig(maxEventBytes = 0) }
        assertEquals(100, HubConfig().historySize)
    }
}
