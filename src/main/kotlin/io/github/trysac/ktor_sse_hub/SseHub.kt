package io.github.trysac.ktor_sse_hub

import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow

private const val MAX_CHANNEL_NAME_LENGTH = 128
private const val MAP_CAPACITY = 16
private const val MAP_LOAD_FACTOR = 0.75f
private const val DEL_CODE = 127
private const val RESET_EVENT = "reset"
private const val RESET_DATA = "history-gap"

internal fun isValidChannelName(name: String): Boolean =
    name.length in 1..MAX_CHANNEL_NAME_LENGTH && name.none { it < ' ' || it.code == DEL_CODE }

private fun requireValidChannel(name: String) {
    require(isValidChannelName(name)) { "channel name must be 1 to 128 characters without control characters" }
}

private class Subscriber(
    val queue: Channel<HubEvent>,
)

private class ChannelState {
    var nextId: Long = 1L
    var published: Long = 0L
    var dropped: Long = 0L
    val history: ArrayDeque<HubEvent> = ArrayDeque()
    val subscribers: MutableSet<Subscriber> = LinkedHashSet()
}

private class Registration(
    val replay: List<HubEvent>,
    val subscriber: Subscriber,
)

private fun replayFor(
    state: ChannelState,
    lastEventId: Long?,
): List<HubEvent> {
    if (lastEventId == null || lastEventId == state.nextId - 1) {
        return emptyList()
    }
    val oldest = state.history.firstOrNull()?.id
    val gap = oldest == null || lastEventId > state.nextId - 1 || lastEventId + 1 < oldest
    return if (gap) {
        listOf(HubEvent(RESET_DATA, RESET_EVENT)) + state.history.toList()
    } else {
        state.history.filter { it.id > lastEventId }
    }
}

private fun fanOut(
    state: ChannelState,
    event: HubEvent,
) {
    val iterator = state.subscribers.iterator()
    while (iterator.hasNext()) {
        val subscriber = iterator.next()
        val result = subscriber.queue.trySend(event)
        if (result.isFailure) {
            iterator.remove()
            if (!result.isClosed) {
                state.dropped += 1
                subscriber.queue.close(SlowConsumerException())
            }
        }
    }
}

/**
 * In-process hub of named Server-Sent Events channels.
 *
 * Every channel numbers its events 1, 2, 3 and so on, keeps the last [HubConfig.historySize] of them
 * for replay and gives each subscriber a bounded queue. All members are thread safe.
 */
public class SseHub(
    /** The settings of this hub. */
    public val config: HubConfig = HubConfig(),
) {
    private val lock = Any()
    private val channels = LinkedHashMap<String, ChannelState>(MAP_CAPACITY, MAP_LOAD_FACTOR, true)
    private var closed = false

    /**
     * Publishes [event] on [channel] and returns the id assigned to it (the id of [event] is ignored).
     *
     * @throws IllegalArgumentException for an invalid channel name or data above [HubConfig.maxEventBytes]
     * @throws HubClosedException after [close]
     * @throws HubLimitException when every one of [HubConfig.maxChannels] channels has subscribers
     */
    public fun publish(
        channel: String,
        event: HubEvent,
    ): Long {
        requireValidChannel(channel)
        require(event.data.toByteArray(Charsets.UTF_8).size <= config.maxEventBytes) {
            "event data exceeds maxEventBytes"
        }
        return synchronized(lock) {
            if (closed) {
                throw HubClosedException()
            }
            val state = stateFor(channel)
            val stored = event.copy(id = state.nextId)
            state.nextId += 1
            state.published += 1
            state.history.addLast(stored)
            while (state.history.size > config.historySize) {
                state.history.removeFirst()
            }
            fanOut(state, stored)
            stored.id
        }
    }

    /**
     * Returns a cold flow of the events of [channel]; the subscription starts when it is collected.
     *
     * With [lastEventId] the events after that id are replayed first, with no gap or duplicate; when
     * the history no longer holds the next id, a first event named `reset` is emitted and the whole
     * history follows. The flow fails with [SlowConsumerException] when the queue overflows, with
     * [HubClosedException] when the hub is closed at collection time, and completes on [close].
     *
     * @throws IllegalArgumentException for an invalid channel name or a negative [lastEventId]
     */
    public fun subscribe(
        channel: String,
        lastEventId: Long? = null,
    ): Flow<HubEvent> {
        requireValidChannel(channel)
        require(lastEventId == null || lastEventId >= 0) { "lastEventId must not be negative" }
        return flow {
            val registration = register(channel, lastEventId)
            try {
                registration.replay.forEach { emit(it) }
                for (event in registration.subscriber.queue) {
                    emit(event)
                }
            } finally {
                unregister(channel, registration.subscriber)
            }
        }
    }

    internal fun hasCapacity(channel: String): Boolean =
        synchronized(lock) {
            channels.containsKey(channel) || channels.size < config.maxChannels ||
                channels.values.any { it.subscribers.isEmpty() }
        }

    /** Returns the counters of [channel]; all zero for an unknown channel. */
    public fun stats(channel: String): ChannelStats =
        synchronized(lock) {
            val state = channels[channel]
            if (state == null) {
                ChannelStats(0, 0L, 0L)
            } else {
                ChannelStats(state.subscribers.size, state.published, state.dropped)
            }
        }

    /** Ends every stream after the events already queued and refuses further publishing; idempotent. */
    public fun close() {
        synchronized(lock) {
            closed = true
            for (state in channels.values) {
                state.subscribers.forEach { it.queue.close() }
                state.subscribers.clear()
            }
        }
    }

    private fun register(
        channel: String,
        lastEventId: Long?,
    ): Registration =
        synchronized(lock) {
            if (closed) {
                throw HubClosedException()
            }
            val state = stateFor(channel)
            val subscriber = Subscriber(Channel(config.queueSize))
            val replay = replayFor(state, lastEventId)
            state.subscribers.add(subscriber)
            Registration(replay, subscriber)
        }

    private fun unregister(
        channel: String,
        subscriber: Subscriber,
    ) {
        synchronized(lock) {
            channels[channel]?.subscribers?.remove(subscriber)
        }
        subscriber.queue.cancel()
    }

    private fun stateFor(channel: String): ChannelState {
        val existing = channels[channel]
        if (existing != null) {
            return existing
        }
        if (channels.size >= config.maxChannels) {
            val idle = channels.entries.firstOrNull { it.value.subscribers.isEmpty() } ?: throw HubLimitException()
            channels.remove(idle.key)
        }
        return ChannelState().also { channels[channel] = it }
    }
}
