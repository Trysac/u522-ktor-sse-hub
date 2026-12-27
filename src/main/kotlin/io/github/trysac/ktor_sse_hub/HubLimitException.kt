package io.github.trysac.ktor_sse_hub

/** Raised when [HubConfig.maxChannels] channels are all in use; its code is `channel_limit`. */
public class HubLimitException : HubException("channel_limit", "too many channels with subscribers")
