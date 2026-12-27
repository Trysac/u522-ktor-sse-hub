# ktor-sse-hub

Named Server-Sent Events channels for Ktor with bounded queues, heartbeats and replay of missed events after a reconnection.

The SSE route of Ktor sends events to one client; channels, slow clients and replay after a lost connection are left to each project. `ktor-sse-hub` provides them in process, on top of `respondBytesWriter` (the Ktor SSE plugin is not used). Sharing channels between servers, storing events on disk and WebSocket are not supported.

## Installation

The package is not published. Clone the repository next to your project and use a composite build in your `settings.gradle.kts`:

```kotlin
includeBuild("../u522-ktor-sse-hub")
```

then depend on `io.github.trysac:ktor-sse-hub:0.1.0`.

## Usage

```kotlin
import io.github.trysac.ktor_sse_hub.*
import io.ktor.server.application.Application
import io.ktor.server.routing.routing

fun Application.module(hub: SseHub) {
    routing {
        hubEvents("/events/{channel}", hub) { call -> call.request.headers["X-Token"] != null }
    }
}

fun publishExample(hub: SseHub) {
    val id = hub.publish("news", HubEvent("hello", event = "greeting"))
    println("published $id: ${hub.stats("news")}")
    hub.close()
}
```

## API summary

- `SseHub(config)` with `publish(channel, event)`, which returns the id assigned to the event (the `id` of the given `HubEvent` is ignored). Ids grow by one per channel, starting at 1.
- `subscribe(channel, lastEventId)` returns a `Flow<HubEvent>`. A client sending `Last-Event-ID: 5` receives id 6 and later events from the retained history (`historySize` events, 100 by default). If the history no longer holds the next id, the first event is named `reset` and the whole history follows. A malformed `Last-Event-ID` is ignored and no replay is sent.
- `hubEvents(path, hub, channelParameter, authorize)` registers a GET route. It answers `Content-Type: text/event-stream` and `Cache-Control: no-store`. A refused `authorize` gets 403 and no stream; an invalid channel name gets 400; a request for a new channel when `maxChannels` channels are all in use gets 503.
- `HubEvent(data, event, id)` renders itself with `toSseText()`. Each line of `data` becomes a `data:` line. The event name must be 1 to 128 characters without a line break.
- A subscriber with more than `queueSize` waiting events (256 by default) is closed with `SlowConsumerException` (code `slow_consumer`); the other subscribers keep receiving. The HTTP response then ends with an `event: close` notice carrying `data: SlowConsumer`.
- A `: ping` comment is sent after `heartbeat` (15 seconds by default) without events.
- `stats(channel)` returns `ChannelStats` with `subscribers`, `published` and `dropped`. `dropped` counts events that did not fit in a slow subscriber's queue.
- `close()` ends every stream; a later `publish` or `subscribe` throws `HubClosedException` (code `hub_closed`).
- Limits: channel names are 1 to 128 characters without control characters; event data is limited to `maxEventBytes` (65536 bytes by default); `maxChannels` (1000 by default) channels are kept, and idle channels are evicted first.
- Errors: `HubException` is the base class; every error has a stable `code`. Invalid arguments throw `IllegalArgumentException`.

See [SECURITY.md](docs/SECURITY.md) for the threat model and the limits of this library.

## How to verify

```
java scripts/Gradle.java test
java scripts/Check.java
```

The tests start the real Ktor framework with `testApplication`; no network is used. One test runs 50 subscribers and 200 events and compares their order.
