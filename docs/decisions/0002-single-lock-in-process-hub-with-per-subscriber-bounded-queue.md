# Single-lock in-process hub with per-subscriber bounded queues

Status: accepted (generated, pending human review)

## Context

Ktor's SSE support serves one client; projects need named channels, protection against slow clients and replay after reconnection, without extra infrastructure and without the Ktor SSE plugin.

## Decision

One SseHub guards all channel state with a single lock. Publishing is non-blocking: each subscriber has a bounded kotlinx Channel offered events with trySend, and overflow closes only that subscriber with SlowConsumerException. Replay is computed from a bounded per-channel history under the same lock that registers the subscriber, so replay and live events are gapless. The route writes with respondBytesWriter and waits using select with a timeout for heartbeats.

## Consequences

Simple, correct ordering and no unbounded memory; throughput is limited by one lock, which suits in-process fan-out of modest size. Channels live only in memory of one server, and evicting an idle channel loses its history, which clients see as a reset event.
