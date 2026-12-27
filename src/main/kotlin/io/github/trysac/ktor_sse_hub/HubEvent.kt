package io.github.trysac.ktor_sse_hub

private const val MAX_EVENT_NAME_LENGTH = 128

private fun isValidEventName(name: String): Boolean =
    name.length in 1..MAX_EVENT_NAME_LENGTH && name.none { it == '\n' || it == '\r' }

/**
 * One Server-Sent Event.
 *
 * The [id] is assigned by [SseHub.publish]; 0 means none and no `id:` line is written.
 * The `reset` event has none, so the client's cursor moves on with the history events after it.
 * An invalid [event] name (empty, longer than 128 characters or with a line break) throws [IllegalArgumentException].
 */
public data class HubEvent(
    /** Payload; each line becomes a `data:` line. */
    val data: String,
    /** Optional event name. */
    val event: String? = null,
    /** Identifier, assigned by the hub. */
    val id: Long = 0L,
) {
    init {
        require(id >= 0) { "id must not be negative" }
        require(event == null || isValidEventName(event)) {
            "event name must be 1 to 128 characters without a line break"
        }
    }

    /** Renders the event in the text/event-stream wire format, ending with a blank line. */
    public fun toSseText(): String =
        buildString {
            if (id > 0) {
                append("id: ").append(id).append('\n')
            }
            if (event != null) {
                append("event: ").append(event).append('\n')
            }
            for (line in data.lines()) {
                append("data: ").append(line).append('\n')
            }
            append('\n')
        }
}
