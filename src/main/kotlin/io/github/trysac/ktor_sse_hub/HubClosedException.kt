package io.github.trysac.ktor_sse_hub

/** Raised when the hub is used after [SseHub.close]; its code is `hub_closed`. */
public class HubClosedException : HubException("hub_closed", "the hub is closed")
