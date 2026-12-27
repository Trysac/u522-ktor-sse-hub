package io.github.trysac.ktor_sse_hub

import kotlinx.coroutines.runBlocking
import net.jqwik.api.ForAll
import net.jqwik.api.Property
import net.jqwik.api.constraints.IntRange
import org.junit.jupiter.api.Assertions.assertEquals

private fun expectedIds(
    count: Int,
    history: Int,
    last: Int,
): List<Long> {
    val retained = (1..count).toList().takeLast(history).map { it.toLong() }
    return when {
        last == count -> emptyList()
        retained.isEmpty() || last > count || last + 1 < retained.first() -> listOf(0L) + retained
        else -> retained.filter { it > last }
    }
}

/** Property tests of the replay against a simple model. */
class SseHubPropertiesTest {
    @Property(tries = 40)
    fun replayMatchesModel(
        @ForAll @IntRange(min = 0, max = 30) count: Int,
        @ForAll @IntRange(min = 1, max = 10) history: Int,
        @ForAll @IntRange(min = 0, max = 35) last: Int,
    ) {
        runBlocking {
            val hub = SseHub(HubConfig(historySize = history))
            repeat(count) { hub.publish("p", HubEvent("d$it")) }
            val got = collectReplay(hub, "p", last.toLong()).map { it.id }
            assertEquals(expectedIds(count, history, last), got)
        }
    }
}
