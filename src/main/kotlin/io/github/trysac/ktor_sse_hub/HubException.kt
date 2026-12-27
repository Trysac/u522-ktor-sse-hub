package io.github.trysac.ktor_sse_hub

/** Base class of every error raised by this library; [code] is stable and machine readable. */
public open class HubException(
    /** Stable machine-readable error code. */
    public val code: String,
    message: String,
) : IllegalStateException(message)
