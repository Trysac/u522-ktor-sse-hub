# Testing

## Running

```sh
java scripts/Gradle.java test   # JUnit 5 and jqwik tests
java scripts/Check.java         # every gate
```

## Policy

- Tests exercise the public API and assert the observable effects: returned values, thrown exceptions (`assertThrows<T>`) and their codes.
- Property tests (jqwik `@Property`) compare the replay of `subscribe` with a simple model of the history.
- Tests are deterministic in intent: the HTTP tests run in `testApplication` without network access. The heartbeat and slow-consumer tests rely on timing and waiting helpers.

## Tiers

All tests run in one tier under the Gradle test task: JUnit 5 example tests and jqwik property tests. No external service or download is required.

## Layout

Tests live in `src/test/kotlin/io/github/trysac/ktor_sse_hub/`:

- `HubEventTest.kt`: wire format of `HubEvent.toSseText()`, multi-line data, id and event name rendering, and rejection of invalid event names.
- `SseHubTest.kt`: the hub without HTTP: id sequence, stats, replay after `Last-Event-ID`, `reset` when the history lost the id, replay then live events, slow subscriber closure, `close` behavior, channel limit eviction and errors, and config validation.
- `SseHubPropertiesTest.kt`: a jqwik property comparing replay against a model over random counts, history sizes and last ids.
- `HubEventsRouteTest.kt`: the Ktor route through `testApplication`: headers, 403 and 400 responses, closed hub, `Last-Event-ID` replay, `reset`, slow client `close` notice, `ping` on a quiet channel, and 50 subscribers receiving 200 events in order.
- `TestSupport.kt`: helpers `awaitSubscribers` and `collectReplay` shared by the tests.
