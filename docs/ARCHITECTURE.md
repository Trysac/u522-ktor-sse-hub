# Architecture

`ktor-sse-hub` has three layers, all in package `io.github.trysac.ktor_sse_hub`.

- `SseHub` (SseHub.kt): in-process state. One lock guards an access-ordered map of channels, capped by `maxChannels`. Each channel holds the next id, a bounded history and its subscribers. `publish` assigns the id, appends the event to the history, trims the history to `historySize`, and offers the event to each subscriber queue with a non-blocking `trySend`. A full queue removes that subscriber, closes it with `SlowConsumerException` and counts the event as dropped.
- `subscribe` returns a cold flow. On collection it registers a subscriber with a bounded queue and computes the replay under the same lock, so replayed and live events have no gap and no duplicate. The replay is emitted from a list, not from the queue, so it does not count against `queueSize`.
- `hubEvents` (HubEvents.kt): a Ktor GET route. It runs `authorize`, validates the channel name, writes the response with `respondBytesWriter` and waits for the next event in a `select` with a heartbeat timeout. A `: ping` comment is written only after a quiet interval.

Errors: `HubException` is the base class with a stable `code`; `HubClosedException`, `SlowConsumerException` and `HubLimitException` extend it. Invalid input throws `IllegalArgumentException`.

Out of scope: sharing channels between servers, persistence and WebSocket.
