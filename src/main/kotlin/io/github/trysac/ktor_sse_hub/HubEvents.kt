package io.github.trysac.ktor_sse_hub

import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.ApplicationCall
import io.ktor.server.response.respond
import io.ktor.server.response.respondBytesWriter
import io.ktor.server.routing.Route
import io.ktor.server.routing.get
import io.ktor.utils.io.ByteWriteChannel
import io.ktor.utils.io.writeStringUtf8
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ChannelResult
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.produceIn
import kotlinx.coroutines.selects.onTimeout
import kotlinx.coroutines.selects.select

private const val LAST_EVENT_ID = "Last-Event-ID"
private const val OPEN_COMMENT = ": ok\n\n"
private const val PING_COMMENT = ": ping\n\n"
private const val SLOW_NOTICE = "event: close\ndata: SlowConsumer\n\n"

private class Delivery(
    val event: HubEvent?,
    val error: Throwable?,
)

/**
 * Registers a GET route at [path] that streams the events of one channel as text/event-stream.
 *
 * The channel is the path parameter named [channelParameter]. [authorize] runs first; when it returns
 * false the call gets 403 and no stream. An invalid channel name gets 400. The `Last-Event-ID` header
 * selects the replay. Responses carry `Cache-Control: no-store`.
 */
public fun Route.hubEvents(
    path: String,
    hub: SseHub,
    channelParameter: String = "channel",
    authorize: suspend (ApplicationCall) -> Boolean = { true },
): Route =
    get(path) {
        serve(call, hub, channelParameter, authorize)
    }

private suspend fun serve(
    call: ApplicationCall,
    hub: SseHub,
    channelParameter: String,
    authorize: suspend (ApplicationCall) -> Boolean,
) {
    val allowed = authorize(call)
    val channel = call.parameters[channelParameter]
    when {
        !allowed -> call.respond(HttpStatusCode.Forbidden)
        channel == null || !isValidChannelName(channel) -> call.respond(HttpStatusCode.BadRequest)
        else -> openStream(call, hub, channel)
    }
}

private suspend fun openStream(
    call: ApplicationCall,
    hub: SseHub,
    channel: String,
) {
    val lastEventId =
        call.request.headers[LAST_EVENT_ID]
            ?.trim()
            ?.toLongOrNull()
            ?.takeIf { it >= 0 }
    if (!hub.hasCapacity(channel)) {
        call.respond(HttpStatusCode.ServiceUnavailable)
        return
    }
    call.response.headers.append(HttpHeaders.CacheControl, "no-store")
    call.respondBytesWriter(ContentType.Text.EventStream) {
        pump(this, hub, channel, lastEventId)
    }
}

private suspend fun write(
    out: ByteWriteChannel,
    text: String,
) {
    out.writeStringUtf8(text)
    out.flush()
}

@OptIn(ExperimentalCoroutinesApi::class)
private suspend fun pump(
    out: ByteWriteChannel,
    hub: SseHub,
    channel: String,
    lastEventId: Long?,
) {
    write(out, OPEN_COMMENT)
    coroutineScope {
        val deliveries =
            hub
                .subscribe(channel, lastEventId)
                .map { Delivery(it, null) }
                .catch { emit(Delivery(null, it)) }
                .buffer(Channel.RENDEZVOUS)
                .produceIn(this)
        try {
            var open = true
            while (open) {
                val next =
                    select<ChannelResult<Delivery>?> {
                        deliveries.onReceiveCatching { it }
                        onTimeout(hub.config.heartbeat) { null }
                    }
                open = relay(out, next)
            }
        } finally {
            deliveries.cancel()
        }
    }
}

private suspend fun relay(
    out: ByteWriteChannel,
    next: ChannelResult<Delivery>?,
): Boolean {
    if (next == null) {
        write(out, PING_COMMENT)
        return true
    }
    val delivery = next.getOrNull()
    return when {
        delivery == null -> {
            false
        }

        delivery.event != null -> {
            write(out, delivery.event.toSseText())
            true
        }

        else -> {
            if (delivery.error is SlowConsumerException) {
                write(out, SLOW_NOTICE)
            }
            false
        }
    }
}
