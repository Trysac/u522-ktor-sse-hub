package io.github.trysac.ktor_sse_hub

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

/** Tests of the wire format. */
class HubEventTest {
    @Test
    fun multilineDataGivesOneDataLinePerLine() {
        assertEquals("data: a\ndata: b\n\n", HubEvent("a\nb").toSseText())
        assertEquals("data: a\ndata: b\ndata: c\n\n", HubEvent("a\r\nb\rc").toSseText())
        assertEquals("data: \n\n", HubEvent("").toSseText())
    }

    @Test
    fun rendersIdAndName() {
        assertEquals("id: 7\nevent: tick\ndata: x\n\n", HubEvent("x", "tick", 7L).toSseText())
    }

    @Test
    fun eventNameWithLineBreakThrows() {
        assertThrows<IllegalArgumentException> { HubEvent("x", "a\nb") }
        assertThrows<IllegalArgumentException> { HubEvent("x", "a\rb") }
        assertThrows<IllegalArgumentException> { HubEvent("x", "") }
        assertThrows<IllegalArgumentException> { HubEvent("x", "n".repeat(129)) }
        assertThrows<IllegalArgumentException> { HubEvent("x", null, -1L) }
    }

    @Test
    fun publishRejectsNameWithLineBreak() {
        val hub = SseHub(HubConfig())
        assertThrows<IllegalArgumentException> { hub.publish("c", HubEvent("x", "a\nb")) }
    }
}
