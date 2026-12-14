package com.github.avrokotlin.avro4k.encoding

import com.github.avrokotlin.avro4k.Avro
import com.github.avrokotlin.avro4k.schema
import io.kotest.core.spec.style.StringSpec
import io.kotest.matchers.shouldBe
import kotlinx.serialization.Serializable

class NestedStructuresTest : StringSpec({
    val avro = Avro { validateSerialization = true }

    "list of records with nested lists and maps round trips" {
        val value =
            Outer(
                items =
                    List(5) { i ->
                        Item(
                            id = i,
                            values = List(i) { it * 10 + i },
                            groups = List(3) { g -> Group(g.toString(), List(g) { it.toLong() }, mapOf("k$g" to listOf(g, g + 1))) },
                            next = if (i % 2 == 0) Item(100 + i, listOf(i), emptyList(), null) else null
                        )
                    },
                tail = listOf(listOf(1, 2), emptyList(), listOf(3))
            )

        val bytes = avro.encodeToByteArray(Outer.serializer(), value)

        avro.decodeFromByteArray(avro.schema(Outer.serializer()), Outer.serializer(), bytes) shouldBe value
    }
})

@Serializable
private data class Group(val name: String, val longs: List<Long>, val map: Map<String, List<Int>>)

@Serializable
private data class Item(val id: Int, val values: List<Int>, val groups: List<Group>, val next: Item?)

@Serializable
private data class Outer(val items: List<Item>, val tail: List<List<Int>>)