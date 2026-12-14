package com.github.avrokotlin.avro4k.encoding

import com.github.avrokotlin.avro4k.Avro
import com.github.avrokotlin.avro4k.AvroAssertions
import com.github.avrokotlin.avro4k.decodeFromByteArray
import com.github.avrokotlin.avro4k.encodeToByteArray
import com.github.avrokotlin.avro4k.schema
import io.kotest.core.spec.style.StringSpec
import io.kotest.matchers.shouldBe
import kotlinx.serialization.Serializable

class ValueClassTest : StringSpec({
    "encode/decode value classes" {
        AvroAssertions.assertThat(ValueClass(42))
            .isEncodedAs(42)
        AvroAssertions.assertThat<ValueClassNullable?>(null)
            .isEncodedAs(null)
        AvroAssertions.assertThat<ValueClassNullable?>(ValueClassNullable(42))
            .isEncodedAs(42)
        AvroAssertions.assertThat<ValueClassNullable?>(ValueClassNullable(null))
            .isEncodedAs(null, expectedDecodedValue = null)
    }
    "encode/decode value classes wrapping a record and a list" {
        val value =
            WrapperHolder(
                wrapped = listOf(WrappedRecord(Point(1, listOf(1))), WrappedRecord(Point(2, emptyList()))),
                ids = WrappedIds(listOf(5L, 6L)),
                after = Point(7, listOf(7))
            )

        val schema = Avro.schema<WrapperHolder>()

        Avro.decodeFromByteArray<WrapperHolder>(schema, Avro.encodeToByteArray(schema, value)) shouldBe value
    }
}) {
    @Serializable
    private data class Point(val x: Int, val ys: List<Int>)

    @JvmInline
    @Serializable
    private value class WrappedRecord(val point: Point)

    @JvmInline
    @Serializable
    private value class WrappedIds(val ids: List<Long>)

    @Serializable
    private data class WrapperHolder(val wrapped: List<WrappedRecord>, val ids: WrappedIds, val after: Point)

    @JvmInline
    @Serializable
    private value class ValueClass(val value: Int)

    @JvmInline
    @Serializable
    private value class ValueClassNullable(val value: Int?)
}