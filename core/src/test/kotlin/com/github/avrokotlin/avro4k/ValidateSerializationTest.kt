package com.github.avrokotlin.avro4k

import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.StringSpec
import kotlinx.serialization.KSerializer
import kotlinx.serialization.Serializable
import kotlinx.serialization.descriptors.SerialDescriptor
import kotlinx.serialization.encoding.Decoder
import kotlinx.serialization.encoding.Encoder
import kotlinx.serialization.encoding.encodeStructure
import org.apache.avro.AvroTypeException

// The core test task sets the AVRO4K_VALIDATE_SERIALIZATION environment variable to true
class ValidateSerializationTest : StringSpec({
    "default instance validates the serialization when enabled by the environment variable" {
        shouldThrow<AvroTypeException> {
            Avro.encodeToByteArray(Outer.serializer(), Outer(Inner(1, 2), "after"))
        }
    }

    "instance built from the default one validates the serialization when enabled by the environment variable" {
        shouldThrow<AvroTypeException> {
            Avro {}.encodeToByteArray(Outer.serializer(), Outer(Inner(1, 2), "after"))
        }
    }
})

@Serializable
private data class Inner(val first: Int, val second: Int)

@Serializable
private data class Outer(
    @Serializable(with = FirstFieldOnlySerializer::class) val inner: Inner,
    val after: String,
)

private object FirstFieldOnlySerializer : KSerializer<Inner> {
    override val descriptor: SerialDescriptor = Inner.serializer().descriptor

    override fun serialize(
        encoder: Encoder,
        value: Inner,
    ) {
        encoder.encodeStructure(descriptor) { encodeIntElement(descriptor, 0, value.first) }
    }

    override fun deserialize(decoder: Decoder): Inner = throw UnsupportedOperationException()
}