package com.github.avrokotlin.avro4k

import io.kotest.core.spec.style.StringSpec
import io.kotest.matchers.shouldBe
import kotlinx.serialization.Serializable
import org.apache.avro.io.EncoderFactory
import java.io.ByteArrayOutputStream

/**
 * The direct decoder reuses its child decoders (one per kind and nesting depth). These tests make sure no state leaks between
 * the successive records, lists and maps that share a child decoder.
 */
class DirectDecoderReuseTest : StringSpec({
    val avro = Avro {}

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

    "multi-block arrays are fully decoded" {
        val schema = avro.schema(Blocks.serializer())
        val out = ByteArrayOutputStream()
        val encoder = EncoderFactory.get().binaryEncoder(out, null)
        encoder.writeArrayStart()
        encoder.setItemCount(2)
        encoder.startItem()
        encoder.writeInt(1)
        encoder.startItem()
        encoder.writeInt(2)
        encoder.setItemCount(3)
        repeat(3) {
            encoder.startItem()
            encoder.writeInt(10 + it)
        }
        encoder.writeArrayEnd()
        encoder.writeArrayStart()
        encoder.setItemCount(1)
        encoder.startItem()
        encoder.writeInt(7)
        encoder.writeArrayEnd()
        encoder.flush()

        avro.decodeFromByteArray(schema, Blocks.serializer(), out.toByteArray()) shouldBe Blocks(listOf(1, 2, 10, 11, 12), listOf(7))
    }
})

@Serializable
private data class Group(val name: String, val longs: List<Long>, val map: Map<String, List<Int>>)

@Serializable
private data class Item(val id: Int, val values: List<Int>, val groups: List<Group>, val next: Item?)

@Serializable
private data class Outer(val items: List<Item>, val tail: List<List<Int>>)

@Serializable
private data class Blocks(val first: List<Int>, val second: List<Int>)