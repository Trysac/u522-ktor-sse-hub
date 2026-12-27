package io.github.trysac.ktor_sse_hub

/** Cause of the end of a subscription whose queue overflowed; its code is `slow_consumer`. */
public class SlowConsumerException : HubException("slow_consumer", "subscriber queue is full")
