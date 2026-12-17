package com.github.avrokotlin.avro4k

import io.kotest.assertions.throwables.shouldThrow
import io.kotest.assertions.withClue
import io.kotest.core.spec.style.StringSpec
import io.kotest.matchers.shouldBe
import kotlinx.serialization.KSerializer
import kotlinx.serialization.Serializable
import kotlinx.serialization.descriptors.SerialDescriptor
import kotlinx.serialization.encoding.Decoder
import kotlinx.serialization.encoding.Encoder
import kotlinx.serialization.encoding.encodeStructure
import org.apache.avro.AvroTypeException
import java.io.File

// The core test task sets the AVRO4K_VALIDATE_SERIALIZATION environment variable to true
class ValidateSerializationTest : StringSpec({
    "default instance validates the serialization when enabled by the environment variable" {
        shouldThrow<AvroTypeException> {
            Avro.encodeToByteArray(Outer.serializer(), Outer(Inner(1, 2), "after"))
        }
    }

    "instance created with Avro { } validates the serialization when enabled by the environment variable" {
        shouldThrow<AvroTypeException> {
            Avro {}.encodeToByteArray(Outer.serializer(), Outer(Inner(1, 2), "after"))
        }
    }

    listOf(
        null to false,
        "false" to false,
        "yes" to false,
        "TRUE" to true
    ).forEach { (envVarValue, expectedValidateSerialization) ->
        "default instance validateSerialization is $expectedValidateSerialization when the environment variable is ${envVarValue ?: "absent"}" {
            // The environment of the running JVM can't be changed, so the default instance is created in another one
            val process =
                ProcessBuilder(
                    File(System.getProperty("java.home"), "bin/java").path,
                    "-cp",
                    System.getProperty("java.class.path"),
                    DefaultValidateSerializationPrinter::class.java.name
                ).redirectError(ProcessBuilder.Redirect.INHERIT)
                    .apply {
                        environment().remove(VALIDATE_SERIALIZATION_ENV_VAR)
                        envVarValue?.let { environment()[VALIDATE_SERIALIZATION_ENV_VAR] = it }
                    }.start()
            val output = process.inputStream.bufferedReader().use { it.readText() }

            withClue("Child JVM output: $output") {
                process.waitFor() shouldBe 0
                output.trim() shouldBe expectedValidateSerialization.toString()
            }
        }
    }
})

private const val VALIDATE_SERIALIZATION_ENV_VAR = "AVRO4K_VALIDATE_SERIALIZATION"

internal object DefaultValidateSerializationPrinter {
    @JvmStatic
    fun main(args: Array<String>) {
        print(Avro.configuration.validateSerialization)
    }
}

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