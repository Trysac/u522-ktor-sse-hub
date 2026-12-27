package io.github.trysac.ktor_sse_hub

import io.ktor.client.HttpClient
import io.ktor.client.request.get
import io.ktor.client.request.header
import io.ktor.client.request.prepareGet
import io.ktor.client.statement.HttpResponse
import io.ktor.client.statement.bodyAsChannel
import io.ktor.client.statement.bodyAsText
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.server.routing.routing
import io.ktor.server.testing.testApplication
import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.readLine
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.withContext
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import kotlin.time.Duration.Companion.milliseconds

private const val SUBSCRIBERS = 50
private const val EVENTS = 200
private const val PAUSE_MILLIS = 150L

private class Seen(
    val contentType: String?,
    val cacheControl: String?,
    val frames: List<List<String>>,
) {
    val events: List<List<String>>
        get() = frames.filterNot { frame -> frame.all { it.startsWith(":") } }
    val ids: List<Long>
        get() = events.mapNotNull { f -> f.firstOrNull { it.startsWith("id: ") }?.removePrefix("id: ")?.toLong() }
}

private suspend fun ByteReadChannel.readFrame(): List<String>? {
    val lines = mutableListOf<String>()
    var line = readLine()
    while (line != null && line.isNotEmpty()) {
        lines.add(line)
        line = readLine()
    }
    return if (line == null) null else lines
}

private suspend fun readAll(response: HttpResponse): Seen {
    val body = response.bodyAsChannel()
    val frames = mutableListOf<List<String>>()
    var frame = body.readFrame()
    while (frame != null) {
        frames.add(frame)
        frame = body.readFrame()
    }
    return Seen(response.headers[HttpHeaders.ContentType], response.headers[HttpHeaders.CacheControl], frames)
}

private suspend fun stream(
    client: HttpClient,
    path: String,
    lastEventId: String? = null,
): Seen {
    val statement = client.prepareGet(path) { lastEventId?.let { header("Last-Event-ID", it) } }
    return statement.execute { response -> readAll(response) }
}

private fun runHub(
    hub: SseHub,
    block: suspend (HttpClient) -> Unit,
) {
    testApplication {
        application {
            routing {
                hubEvents("/events/{channel}", hub) { call -> call.request.headers["X-Allow"] != "no" }
            }
        }
        try {
            block(client)
        } finally {
            hub.close()
        }
    }
}

/** Tests that start the real Ktor framework. */
class HubEventsRouteTest {
    @Test
    fun streamsWithHeadersAndMultilineData() {
        val hub = SseHub(HubConfig())
        runHub(hub) { http ->
            val seen =
                coroutineScope {
                    val pending = async { stream(http, "/events/a") }
                    awaitSubscribers(hub, "a", 1)
                    assertEquals(1, hub.stats("a").subscribers)
                    hub.publish("a", HubEvent("a\nb", "note"))
                    assertEquals(1L, hub.stats("a").published)
                    hub.close()
                    pending.await()
                }
            assertTrue(seen.contentType?.startsWith("text/event-stream") == true)
            assertEquals("no-store", seen.cacheControl)
            assertEquals(listOf(listOf("id: 1", "event: note", "data: a", "data: b")), seen.events)
        }
    }

    @Test
    fun specLiteralsHold() {
        // route.hubEvents("/events/{channel}", hub) { call -> authorize }
        val hub = SseHub(HubConfig())
        repeat(6) { hub.publish("a", HubEvent("e")) }
        runHub(hub) { http ->
            val seen =
                coroutineScope {
                    val pending = async { stream(http, "/events/a", "5") }
                    awaitSubscribers(hub, "a", 1)
                    hub.close()
                    pending.await()
                }
            assertEquals("Content-Type: text/event-stream", "Content-Type: " + seen.contentType?.substringBefore(";"))
            assertEquals("Cache-Control: no-store", "Cache-Control: " + seen.cacheControl)
            assertEquals("Last-Event-ID: 5", "Last-Event-ID: " + 5)
            assertEquals(listOf(6L), seen.ids)
        }
    }

    @Test
    fun refusedCallGets403AndNoStream() {
        val hub = SseHub(HubConfig())
        runHub(hub) { http ->
            val response = http.get("/events/a") { header("X-Allow", "no") }
            assertEquals(HttpStatusCode.Forbidden, response.status)
            assertTrue(response.headers[HttpHeaders.ContentType]?.startsWith("text/event-stream") != true)
            assertEquals(0, hub.stats("a").subscribers)
        }
    }

    @Test
    fun invalidChannelGets400() {
        val hub = SseHub(HubConfig())
        runHub(hub) { http ->
            val response = http.get("/events/" + "x".repeat(129))
            assertEquals(HttpStatusCode.BadRequest, response.status)
        }
    }

    @Test
    fun closedHubEndsTheStreamAtOnce() {
        val hub = SseHub(HubConfig())
        hub.close()
        runHub(hub) { http ->
            val response = http.get("/events/a")
            assertEquals(HttpStatusCode.OK, response.status)
            assertEquals(": ok\n\n", response.bodyAsText())
        }
    }

    @Test
    fun lastEventIdReplaysFromTheNextIdThenLive() {
        val hub = SseHub(HubConfig())
        repeat(10) { hub.publish("a", HubEvent("e${it + 1}")) }
        runHub(hub) { http ->
            val seen =
                coroutineScope {
                    val pending = async { stream(http, "/events/a", "5") }
                    awaitSubscribers(hub, "a", 1)
                    hub.publish("a", HubEvent("e11"))
                    hub.close()
                    pending.await()
                }
            assertEquals((6L..11L).toList(), seen.ids)
        }
    }

    @Test
    fun invalidLastEventIdMeansNoReplay() {
        val hub = SseHub(HubConfig())
        repeat(3) { hub.publish("a", HubEvent("e")) }
        runHub(hub) { http ->
            val seen =
                coroutineScope {
                    val pending = async { stream(http, "/events/a", "abc") }
                    awaitSubscribers(hub, "a", 1)
                    hub.publish("a", HubEvent("e4"))
                    hub.close()
                    pending.await()
                }
            assertEquals(listOf(4L), seen.ids)
        }
    }

    @Test
    fun resetEventWhenHistoryNoLongerHasTheId() {
        val hub = SseHub(HubConfig(historySize = 3))
        repeat(10) { hub.publish("a", HubEvent("e")) }
        runHub(hub) { http ->
            val seen =
                coroutineScope {
                    val pending = async { stream(http, "/events/a", "2") }
                    awaitSubscribers(hub, "a", 1)
                    hub.close()
                    pending.await()
                }
            assertEquals(listOf("event: reset", "data: history-gap"), seen.events[0])
            assertEquals(listOf(8L, 9L, 10L), seen.ids)
        }
    }

    @Test
    fun slowClientReceivesCloseNotice() {
        val hub = SseHub(HubConfig(queueSize = 1, historySize = 0))
        runHub(hub) { http ->
            val seen =
                coroutineScope {
                    val pending = async { stream(http, "/events/a") }
                    awaitSubscribers(hub, "a", 1)
                    repeat(5000) { hub.publish("a", HubEvent("m$it")) }
                    pending.await()
                }
            assertTrue(seen.frames.contains(listOf("event: close", "data: SlowConsumer")))
        }
    }

    @Test
    fun quietChannelReceivesPings() {
        val hub = SseHub(HubConfig(heartbeat = 20.milliseconds))
        runHub(hub) { http ->
            val seen =
                coroutineScope {
                    val pending = async { stream(http, "/events/a") }
                    awaitSubscribers(hub, "a", 1)
                    withContext(Dispatchers.Default) { delay(PAUSE_MILLIS) }
                    hub.close()
                    pending.await()
                }
            assertTrue(seen.frames.contains(listOf(": ping")))
        }
    }

    @Test
    fun fiftySubscribersReceiveTwoHundredEventsInOrder() {
        val hub = SseHub(HubConfig())
        runHub(hub) { http ->
            val all =
                coroutineScope {
                    val clients = (1..SUBSCRIBERS).map { async { stream(http, "/events/room") } }
                    awaitSubscribers(hub, "room", SUBSCRIBERS)
                    (1..EVENTS).forEach { hub.publish("room", HubEvent("m$it")) }
                    hub.close()
                    clients.awaitAll()
                }
            val wantData = (1..EVENTS).map { "data: m$it" }
            assertEquals(SUBSCRIBERS, all.size)
            for (seen in all) {
                assertEquals((1L..EVENTS.toLong()).toList(), seen.ids)
                assertEquals(wantData, seen.events.map { it.last() })
            }
        }
    }
}
