package com.github.avrokotlin.avro4k.encoding

import com.github.avrokotlin.avro4k.Avro
import com.github.avrokotlin.avro4k.AvroAlias
import com.github.avrokotlin.avro4k.AvroDefault
import com.github.avrokotlin.avro4k.decodeFromByteArray
import com.github.avrokotlin.avro4k.encodeToByteArray
import com.github.avrokotlin.avro4k.schema
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import org.apache.avro.Schema
import org.apache.avro.SchemaBuilder

class RecordDecodingCompatibilityTests : FunSpec() {
    init {
        test("should skip written boolean when absent from reading data class") {
            testCompatibility(
                Schema.create(Schema.Type.BOOLEAN),
                true
            )
        }
        test("should skip written int when absent from reading data class") {
            testCompatibility(
                Schema.create(Schema.Type.INT),
                42
            )
        }
        test("should skip written long when absent from reading data class") {
            testCompatibility(
                Schema.create(Schema.Type.LONG),
                17L
            )
        }
        test("should skip written float when absent from reading data class") {
            testCompatibility(
                Schema.create(Schema.Type.FLOAT),
                3.14f
            )
        }
        test("should skip written double when absent from reading data class") {
            testCompatibility(
                Schema.create(Schema.Type.DOUBLE),
                21.9
            )
        }
        test("should skip written string when absent from reading data class") {
            testCompatibility(
                Schema.create(Schema.Type.STRING),
                "text"
            )
        }
        test("should skip written bytes when absent from reading data class") {
            testCompatibility(
                Schema.create(Schema.Type.BYTES),
                byteArrayOf(1, 2, 3)
            )
        }
        test("should skip written fixed when absent from reading data class") {
            testCompatibility(
                Schema.createFixed("FixedName", null, null, 3),
                byteArrayOf(1, 2, 3)
            )
        }
        test("should skip written enum when absent from reading data class") {
            testCompatibility(
                Schema.createEnum("EnumName", null, null, listOf("A", "B")),
                "B"
            )
        }
        test("should skip written array when absent from reading data class") {
            testCompatibility(
                Schema.createArray(Schema.create(Schema.Type.INT)),
                listOf(4, 2)
            )
        }
        test("should skip written map when absent from reading data class") {
            testCompatibility(
                Schema.createMap(Schema.create(Schema.Type.STRING)),
                mapOf("key" to "value")
            )
        }
        test("should skip written null when absent from reading data class") {
            testCompatibility<Int?>(
                SchemaBuilder.nullable().intType(),
                null
            )
        }
        test("should skip written record when absent from reading data class") {
            testCompatibility<ReadDataClass>(
                Avro.schema<ReadDataClass>(),
                ReadDataClass("test", 42)
            )
        }
        test("should decode a list of records with skipped, defaulted and nullable fields") {
            val written =
                listOf(
                    HolderWriter(LeafWriter(1, "x"), OtherWriter("o1", "dropped", listOf(LeafWriter(2, "y"), LeafWriter(3, "z"))), LeafWriter(4, "w"), listOf(LeafWriter(5, "v"))),
                    HolderWriter(LeafWriter(6, "x"), OtherWriter("o2", "dropped", emptyList()), null, emptyList()),
                    HolderWriter(LeafWriter(7, "x"), OtherWriter("o3", "dropped", listOf(LeafWriter(8, "y"))), LeafWriter(9, "w"), listOf(LeafWriter(10, "v"), LeafWriter(11, "u")))
                )
            val writerSchema = Avro.schema<List<HolderWriter>>()
            val bytes = Avro.encodeToByteArray(writerSchema, written)

            Avro.decodeFromByteArray<List<HolderReader>>(writerSchema, bytes) shouldBe
                listOf(
                    HolderReader(LeafReader(1), OtherReader("o1", listOf(LeafReader(2), LeafReader(3))), LeafReader(4), listOf(LeafReader(5))),
                    HolderReader(LeafReader(6), OtherReader("o2", emptyList()), null, emptyList()),
                    HolderReader(LeafReader(7), OtherReader("o3", listOf(LeafReader(8))), LeafReader(9), listOf(LeafReader(10), LeafReader(11)))
                )
        }
        test("should decode records of one writer schema into different classes") {
            val written = SharedPairWriter(SharedWriter(1, "a"), SharedWriter(2, "b"), listOf(SharedWriter(3, "c"), SharedWriter(4, "d")))
            val writerSchema = Avro.schema<SharedPairWriter>()
            val bytes = Avro.encodeToByteArray(writerSchema, written)

            Avro.decodeFromByteArray<SharedPairReader>(writerSchema, bytes) shouldBe
                SharedPairReader(SharedIntReader(1), SharedTextReader("b"), listOf(SharedIntReader(3), SharedIntReader(4)))
        }
        test("should decode records of one class that were written with different schemas") {
            val written = PairWriter(RecordAWriter(1, "e"), RecordBWriter(9L, 2), listOf(RecordAWriter(3, "f"), RecordAWriter(4, "g")), listOf(RecordBWriter(8L, 5)))
            val writerSchema = Avro.schema<PairWriter>()
            val bytes = Avro.encodeToByteArray(writerSchema, written)

            Avro.decodeFromByteArray<PairReader>(writerSchema, bytes) shouldBe
                PairReader(ReaderX(1), ReaderX(2), listOf(ReaderX(3), ReaderX(4)), listOf(ReaderX(5)))
        }
    }

    private inline fun <reified T> testCompatibility(
        skippedSchema: Schema,
        writtenData: T,
    ) {
        val schema =
            SchemaBuilder.record("WrittenDataClass")
                .fields()
                .name("firstField").type().stringType().noDefault()
                .name("skippedField").type(skippedSchema).noDefault()
                .name("secondField").type().intType().noDefault()
                .endRecord()
        val encodedBytes = Avro.encodeToByteArray(schema, WrittenDataClass("test", writtenData, 42))
        val decodedData = Avro.decodeFromByteArray<ReadDataClass>(schema, encodedBytes)

        decodedData shouldBe ReadDataClass("test", 42)
    }

    @Serializable
    @SerialName("WrittenDataClass")
    private data class WrittenDataClass<T>(val firstField: String, val skippedField: T, val secondField: Int)

    @Serializable
    @AvroAlias("WrittenDataClass")
    private data class ReadDataClass(val firstField: String, val secondField: Int)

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
    @SerialName("test.A")
    private data class RecordAWriter(val x: Int, val extra: String)

    @Serializable
    @SerialName("test.B")
    private data class RecordBWriter(val pad: Long, val x: Int)

    @Serializable
    @SerialName("test.Pair")
    private data class PairWriter(val a: RecordAWriter, val b: RecordBWriter, val list: List<RecordAWriter>, val listB: List<RecordBWriter>)

    @Serializable
    @SerialName("test.Shared")
    private data class SharedWriter(val number: Int, val text: String)

    @Serializable
    @SerialName("test.SharedPair")
    private data class SharedPairWriter(val first: SharedWriter, val second: SharedWriter, val list: List<SharedWriter>)

    @Serializable
    @SerialName("test.Shared")
    private data class SharedIntReader(val number: Int)

    @Serializable
    @SerialName("test.Shared")
    private data class SharedTextReader(val text: String)

    @Serializable
    @SerialName("test.SharedPair")
    private data class SharedPairReader(val first: SharedIntReader, val second: SharedTextReader, val list: List<SharedIntReader>)

    @Serializable
    @SerialName("test.X")
    private data class ReaderX(val x: Int)

    @Serializable
    @SerialName("test.Pair")
    private data class PairReader(val a: ReaderX, val b: ReaderX, val list: List<ReaderX>, val listB: List<ReaderX>)
}