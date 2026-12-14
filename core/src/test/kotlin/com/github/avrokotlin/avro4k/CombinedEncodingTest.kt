package com.github.avrokotlin.avro4k

import io.kotest.core.spec.style.StringSpec
import io.kotest.matchers.shouldBe
import kotlinx.serialization.KSerializer
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.builtins.ListSerializer
import kotlinx.serialization.builtins.MapSerializer
import kotlinx.serialization.builtins.serializer
import org.apache.avro.io.BinaryEncoder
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

    for ((mode, codec) in listOf("default" to avro, "validating" to Avro { validateSerialization = true })) {
        "$mode: one reader class decoded from two writer schemas at the same depth" {
            val written = WriterPair(WriterA(1, "e"), WriterB(9L, 2), listOf(WriterA(3, "f"), WriterA(4, "g")), listOf(WriterB(8L, 5)))
            val bytes = codec.encodeToByteArray(WriterPair.serializer(), written)

            codec.decodeFromByteArray(codec.schema(WriterPair.serializer()), ReaderPair.serializer(), bytes) shouldBe
                ReaderPair(ReaderX(1), ReaderX(2), listOf(ReaderX(3), ReaderX(4)), listOf(ReaderX(5)))
        }

        "$mode: arrays in several blocks inside an array in several blocks" {
            val serializer = ListSerializer(ListSerializer(Int.serializer()))
            val bytes =
                encodeRaw {
                    writeLong(1)
                    writeIntBlocks(listOf(1, 2), listOf(3))
                    writeLong(2)
                    writeIntBlocks()
                    writeIntBlocks(listOf(4), listOf(5, 6))
                    writeLong(0)
                }

            codec.decodeFromByteArray(codec.schema(serializer), serializer, bytes) shouldBe listOf(listOf(1, 2, 3), emptyList(), listOf(4, 5, 6))
        }

        "$mode: map in several blocks with arrays in several blocks as values" {
            val serializer = MapSerializer(String.serializer(), ListSerializer(Int.serializer()))
            val bytes =
                encodeRaw {
                    writeLong(1)
                    writeString("a")
                    writeIntBlocks(listOf(1), listOf(2))
                    writeLong(2)
                    writeString("b")
                    writeIntBlocks()
                    writeString("c")
                    writeIntBlocks(listOf(3))
                    writeLong(0)
                }

            codec.decodeFromByteArray(codec.schema(serializer), serializer, bytes) shouldBe mapOf("a" to listOf(1, 2), "b" to emptyList(), "c" to listOf(3))
        }

        "$mode: list of sealed types with a data object" {
            val value =
                ShapeHolder(
                    shapes = listOf(ReuseCircle(listOf(1, 2)), ReuseEmpty, ReuseSquare(3, mapOf("t" to 1)), ReuseCircle(emptyList())),
                    nested = listOf(listOf(ReuseSquare(1, emptyMap()), ReuseEmpty), emptyList(), listOf(ReuseCircle(listOf(9)))),
                    after = ReusePoint(7, listOf(7))
                )

            codec.roundTrip(ShapeHolder.serializer(), value)
        }

        "$mode: value classes wrapping a record and a list" {
            val value =
                WrapperHolder(
                    wrapped = listOf(WrappedPoint(ReusePoint(1, listOf(1))), WrappedPoint(ReusePoint(2, emptyList()))),
                    ids = WrappedIds(listOf(5L, 6L)),
                    after = ReusePoint(7, listOf(7))
                )

            codec.roundTrip(WrapperHolder.serializer(), value)
        }

        "$mode: map of records" {
            val value = mapOf("x" to ReusePoint(3, listOf(3, 3)), "y" to ReusePoint(4, emptyList()), "z" to ReusePoint(5, listOf(5)))
            val serializer = MapSerializer(String.serializer(), ReusePoint.serializer())

            codec.roundTrip(serializer, value)
        }

        "$mode: record read as a map inside a list" {
            val writerSerializer = ListSerializer(WriterA.serializer())
            val bytes = codec.encodeToByteArray(writerSerializer, listOf(WriterA(1, "a"), WriterA(2, "b")))
            val readerSerializer = ListSerializer(MapSerializer(String.serializer(), String.serializer()))

            codec.decodeFromByteArray(codec.schema(writerSerializer), readerSerializer, bytes) shouldBe
                listOf(mapOf("x" to "1", "extra" to "a"), mapOf("x" to "2", "extra" to "b"))
        }
    }
})

private fun <T> Avro.roundTrip(
    serializer: KSerializer<T>,
    value: T,
) {
    val bytes = encodeToByteArray(serializer, value)

    decodeFromByteArray(schema(serializer), serializer, bytes) shouldBe value
}

private fun encodeRaw(block: BinaryEncoder.() -> Unit): ByteArray {
    val out = ByteArrayOutputStream()
    val encoder = EncoderFactory.get().directBinaryEncoder(out, null)
    encoder.block()
    encoder.flush()
    return out.toByteArray()
}

/** Writes an Avro array of ints split in the given blocks, empty blocks are skipped. */
private fun BinaryEncoder.writeIntBlocks(vararg blocks: List<Int>) {
    for (block in blocks) {
        if (block.isNotEmpty()) {
            writeLong(block.size.toLong())
            block.forEach { writeInt(it) }
        }
    }
    writeLong(0)
}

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

@Serializable
@SerialName("test.reuse.A")
private data class WriterA(val x: Int, val extra: String)

@Serializable
@SerialName("test.reuse.B")
private data class WriterB(val pad: Long, val x: Int)

@Serializable
@SerialName("test.reuse.Pair")
private data class WriterPair(val a: WriterA, val b: WriterB, val list: List<WriterA>, val listB: List<WriterB>)

@Serializable
@SerialName("test.reuse.X")
private data class ReaderX(val x: Int)

@Serializable
@SerialName("test.reuse.Pair")
private data class ReaderPair(val a: ReaderX, val b: ReaderX, val list: List<ReaderX>, val listB: List<ReaderX>)

@Serializable
private sealed interface ReuseShape

@Serializable
@SerialName("test.reuse.Circle")
private data class ReuseCircle(val r: List<Int>) : ReuseShape

@Serializable
@SerialName("test.reuse.Square")
private data class ReuseSquare(val side: Int, val tags: Map<String, Int>) : ReuseShape

@Serializable
@SerialName("test.reuse.Empty")
private data object ReuseEmpty : ReuseShape

@Serializable
@SerialName("test.reuse.Point")
private data class ReusePoint(val x: Int, val ys: List<Int>)

@Serializable
@JvmInline
private value class WrappedPoint(val point: ReusePoint)

@Serializable
@JvmInline
private value class WrappedIds(val ids: List<Long>)

@Serializable
@SerialName("test.reuse.ShapeHolder")
private data class ShapeHolder(val shapes: List<ReuseShape>, val nested: List<List<ReuseShape>>, val after: ReusePoint)

@Serializable
@SerialName("test.reuse.WrapperHolder")
private data class WrapperHolder(val wrapped: List<WrappedPoint>, val ids: WrappedIds, val after: ReusePoint)