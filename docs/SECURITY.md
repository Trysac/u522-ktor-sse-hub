# Security notes

## Threat model

`io.github.trysac:ktor-sse-hub` is an in-process library with no network, file or database access of its own. Its runtime inputs are channel names, event names, event data, the `Last-Event-ID` header and the result of the `authorize` callback.

Defended:

- Channel names must be 1 to 128 characters without control characters; invalid names throw `IllegalArgumentException` in the API and get HTTP 400 in the route.
- Event names must be 1 to 128 characters without a line break, so an event name cannot inject a field.
- Event data is split on CR, LF and CRLF, and each line is written as its own `data:` line.
- Event data above `maxEventBytes` (65536 bytes by default) is rejected by `publish`.
- Each subscriber has a queue of `queueSize` events (256 by default). A subscriber that overflows is closed, so a slow client cannot make the hub buffer without limit or block publishers.
- At most `maxChannels` channels (1000 by default) are kept; idle channels are evicted first, and a new channel when every channel has subscribers gets HTTP 503 or `HubLimitException`.
- A malformed `Last-Event-ID` is ignored, and no replay is sent.
- The `authorize` callback runs before the stream opens; a refused request gets 403 and no stream.
- Responses carry `Cache-Control: no-store`.

Not defended:

- Authentication and authorization by default: the default `authorize` allows every request. The library does not authenticate callers; the application must supply the check.
- Rate limiting and per-client connection limits. The number of streams per channel is not capped.
- Memory across channels: each channel keeps up to `historySize` events of up to `maxEventBytes` each, so a hostile publisher can fill up to `maxChannels` histories. The configuration bounds each channel, not the process total.
- Transport security: the library does not provide TLS. Run it behind a TLS-terminating server.
- Output encoding: event data is written as given. Clients that render it as HTML must escape it.
- Supply chain (project practice, not a runtime guarantee): dependencies pinned to exact versions in `build.gradle.kts`, locked in `gradle.lockfile`, scanned with OSV-Scanner, and updated by Dependabot.

## Publishing

Releases are git tags; publishing to Maven Central needs a namespace account and a signing key, which are never stored in the repository.

To report a vulnerability, see [SECURITY.md](../SECURITY.md).
