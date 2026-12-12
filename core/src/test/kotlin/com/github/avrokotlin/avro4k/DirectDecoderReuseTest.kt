package com.github.avrokotlin.avro4k

import io.kotest.core.spec.style.StringSpec
import io.kotest.matchers.shouldBe
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.builtins.ListSerializer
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

    "reused decoders handle schema evolution, unions and defaults" {
        val writerValues =
            listOf(
                HolderWriter(LeafWriter(1, "x"), OtherWriter("o1", "dropped", listOf(LeafWriter(2, "y"), LeafWriter(3, "z"))), LeafWriter(4, "w"), listOf(LeafWriter(5, "v"))),
                HolderWriter(LeafWriter(6, "x"), OtherWriter("o2", "dropped", emptyList()), null, emptyList()),
                HolderWriter(LeafWriter(7, "x"), OtherWriter("o3", "dropped", listOf(LeafWriter(8, "y"))), LeafWriter(9, "w"), listOf(LeafWriter(10, "v"), LeafWriter(11, "u")))
            )
        val writerSerializer = ListSerializer(HolderWriter.serializer())
        val bytes = avro.encodeToByteArray(writerSerializer, writerValues)

        val decoded = avro.decodeFromByteArray(avro.schema(writerSerializer), ListSerializer(HolderReader.serializer()), bytes)

        decoded shouldBe
            listOf(
                HolderReader(LeafReader(1), OtherReader("o1", listOf(LeafReader(2), LeafReader(3))), LeafReader(4), listOf(LeafReader(5))),
                HolderReader(LeafReader(6), OtherReader("o2", emptyList()), null, emptyList()),
                HolderReader(LeafReader(7), OtherReader("o3", listOf(LeafReader(8))), LeafReader(9), listOf(LeafReader(10), LeafReader(11)))
            )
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
@SerialName("test.Leaf")
private data class LeafWriter(val a: Int, val skipped: String)

@Serializable
@SerialName("test.Other")
private data class OtherWriter(val name: String, val dropped: String, val leaves: List<LeafWriter>)

@Serializable
@SerialName("test.Holder")
private data class HolderWriter(val leaf: LeafWriter, val other: OtherWriter, val maybe: LeafWriter?, val list: List<LeafWriter>)

@Serializable
@SerialName("test.Leaf")
private data class LeafReader(
    val a: Int,
    @AvroDefault("7") val extra: Int = 7,
)

@Serializable
@SerialName("test.Other")
private data class OtherReader(val name: String, val leaves: List<LeafReader>)

@Serializable
@SerialName("test.Holder")
private data class HolderReader(val leaf: LeafReader, val other: OtherReader, val maybe: LeafReader?, val list: List<LeafReader>)

@Serializable
private data class Blocks(val first: List<Int>, val second: List<Int>)