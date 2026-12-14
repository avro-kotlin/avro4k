package com.github.avrokotlin.avro4k.encoding

import com.github.avrokotlin.avro4k.Avro
import com.github.avrokotlin.avro4k.AvroAssertions
import com.github.avrokotlin.avro4k.decodeFromByteArray
import com.github.avrokotlin.avro4k.encodeRaw
import com.github.avrokotlin.avro4k.record
import com.github.avrokotlin.avro4k.schema
import com.github.avrokotlin.avro4k.writeIntBlocks
import io.kotest.core.spec.style.StringSpec
import io.kotest.matchers.shouldBe
import kotlinx.serialization.Serializable

internal class ArrayEncodingTest : StringSpec({
    "support array of booleans" {
        @Serializable
        data class TestArrayBooleans(val booleans: List<Boolean>)

        AvroAssertions.assertThat(TestArrayBooleans(listOf(true, false, true)))
            .isEncodedAs(record(listOf(true, false, true)))
    }
    "support array of nullable booleans" {
        @Serializable
        data class TestArrayBooleans(val booleans: List<Boolean?>)

        AvroAssertions.assertThat(TestArrayBooleans(listOf(true, null, false)))
            .isEncodedAs(record(listOf(true, null, false)))
    }
    "support List of doubles" {
        AvroAssertions.assertThat(TestListDoubles(listOf(12.54, 23.5, 9123.2314)))
            .isEncodedAs(record(listOf(12.54, 23.5, 9123.2314)))
    }
    "support List of records" {
        @Serializable
        data class TestListRecords(val records: List<Record>)

        AvroAssertions.assertThat(
            TestListRecords(
                listOf(
                    Record("qwe", 123.4),
                    Record("wer", 8234.324)
                )
            )
        ).isEncodedAs(
            record(
                listOf(
                    record("qwe", 123.4),
                    record("wer", 8234.324)
                )
            )
        )
    }
    "support List of nullable records" {
        @Serializable
        data class TestListNullableRecords(val records: List<Record?>)

        AvroAssertions.assertThat(
            TestListNullableRecords(
                listOf(
                    Record("qwe", 123.4),
                    null,
                    Record("wer", 8234.324)
                )
            )
        ).isEncodedAs(
            record(
                listOf(
                    record("qwe", 123.4),
                    null,
                    record("wer", 8234.324)
                )
            )
        )
    }
    "support Set of records" {
        AvroAssertions.assertThat(
            TestSetRecords(
                setOf(
                    Record("qwe", 123.4),
                    Record("wer", 8234.324)
                )
            )
        ).isEncodedAs(
            record(
                listOf(
                    record("qwe", 123.4),
                    record("wer", 8234.324)
                )
            )
        )
    }

    "support Set of strings" {
        AvroAssertions.assertThat(TestSetString(setOf("Qwe", "324", "q")))
            .isEncodedAs(record(listOf("Qwe", "324", "q")))
    }

    "decode arrays written in several blocks" {
        @Serializable
        data class TestTwoIntArrays(val first: List<Int>, val second: List<Int>)

        val bytes =
            encodeRaw {
                writeIntBlocks(listOf(1, 2), listOf(10, 11, 12))
                writeIntBlocks(listOf(7))
            }

        Avro.decodeFromByteArray<TestTwoIntArrays>(Avro.schema<TestTwoIntArrays>(), bytes) shouldBe TestTwoIntArrays(listOf(1, 2, 10, 11, 12), listOf(7))
    }
    "decode nested arrays written in several blocks" {
        val bytes =
            encodeRaw {
                writeLong(1)
                writeIntBlocks(listOf(1, 2), listOf(3))
                writeLong(2)
                writeIntBlocks()
                writeIntBlocks(listOf(4), listOf(5, 6))
                writeLong(0)
            }

        Avro.decodeFromByteArray<List<List<Int>>>(Avro.schema<List<List<Int>>>(), bytes) shouldBe listOf(listOf(1, 2, 3), emptyList(), listOf(4, 5, 6))
    }
}) {
    @Serializable
    private data class TestListDoubles(val doubles: List<Double>)

    @Serializable
    private data class TestSetString(val strings: Set<String>)

    @Serializable
    private data class TestSetRecords(val records: Set<Record>)

    @Serializable
    private data class Record(val str: String, val double: Double)
}