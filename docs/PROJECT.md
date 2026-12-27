# Project record

## Objective

Adds named Server-Sent Events channels to Ktor with bounded queues, heartbeats and replay of missed events after a reconnection. The SSE route of Ktor sends events to one client; channels, slow clients and replay after a lost connection are left to each project. This library provides them in process.

## Scope

- In scope: the public API `SseHub`, `HubConfig`, `HubEvent`, `hubEvents`, `ChannelStats` and `HubClosedException` (with the other `HubException` types), documented in [README.md](../README.md) and covered by tests.
- In scope: per-channel ids, bounded history replay with `reset`, bounded subscriber queues with slow consumer closure, heartbeats, per-channel counters and `close`.
- Out of scope: sharing channels between servers, storing events on disk, and WebSocket.

## Timeline

| Date | Event                                                 |
| ---- | ----------------------------------------------------- |
| 2026 | Repository created from the factory utility template. |

## Effort metrics

Measured values only; a value that has not been measured stays "pending measurement".

| Metric                  | Value               |
| ----------------------- | ------------------- |
| Tokens (input / output) | 262949 / 70493      |
| Hours (human)           | pending measurement |
| Cost (USD)              | 0.4387              |
