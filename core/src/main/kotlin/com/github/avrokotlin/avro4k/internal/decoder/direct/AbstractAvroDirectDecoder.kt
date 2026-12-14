package com.github.avrokotlin.avro4k.internal.decoder.direct

import com.github.avrokotlin.avro4k.Avro
import com.github.avrokotlin.avro4k.AvroDecoder
import com.github.avrokotlin.avro4k.internal.SerializerLocatorMiddleware
import com.github.avrokotlin.avro4k.internal.decoder.AbstractPolymorphicDecoder
import com.github.avrokotlin.avro4k.internal.isFullNameOrAliasMatch
import com.github.avrokotlin.avro4k.internal.toByteExact
import com.github.avrokotlin.avro4k.internal.toFloatExact
import com.github.avrokotlin.avro4k.internal.toIntExact
import com.github.avrokotlin.avro4k.internal.toShortExact
import com.github.avrokotlin.avro4k.unsupportedWriterTypeError
import kotlinx.serialization.DeserializationStrategy
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.SerializationException
import kotlinx.serialization.descriptors.PolymorphicKind
import kotlinx.serialization.descriptors.SerialDescriptor
import kotlinx.serialization.descriptors.StructureKind
import kotlinx.serialization.encoding.CompositeDecoder
import kotlinx.serialization.encoding.Decoder
import kotlinx.serialization.modules.SerializersModule
import org.apache.avro.Schema
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericFixed

internal const val COLLECTION_SIZE_NOT_DECODED_YET = -1

@OptIn(ExperimentalSerializationApi::class)
internal abstract class AbstractAvroDirectDecoder(
    internal val avro: Avro,
    protected val binaryDecoder: org.apache.avro.io.Decoder,
) : AbstractInterceptingDecoder(), AvroDecoder {
    abstract override var currentWriterSchema: Schema
    internal var decodedCollectionSize = COLLECTION_SIZE_NOT_DECODED_YET

    private val onCollectionSizeDecoded: (Int) -> Unit = { decodedCollectionSize = it }
    private var reusedArrayDecoder: ArrayBlockDirectDecoder? = null
    private var reusedMapDecoder: MapBlockDirectDecoder? = null
    private var reusedRecordDecoder: RecordDirectDecoder? = null

    override val serializersModule: SerializersModule
        get() = avro.serializersModule

    @Deprecated("Do not use it for direct encoding")
    final override fun decodeValue(): Any {
        throw UnsupportedOperationException("Direct decoding doesn't support decoding generic values")
    }

    override fun <T> decodeSerializableValue(deserializer: DeserializationStrategy<T>): T {
        decodeAndResolveUnion()
        return SerializerLocatorMiddleware.deserialize(this, deserializer)
    }

    override fun beginStructure(descriptor: SerialDescriptor): CompositeDecoder {
        return when (descriptor.kind) {
            StructureKind.LIST ->
                when (currentWriterSchema.type) {
                    Schema.Type.ARRAY -> {
                        val decodeFirstBlock = decodedCollectionSize == COLLECTION_SIZE_NOT_DECODED_YET
                        reusedArrayDecoder?.reset(onCollectionSizeDecoded, currentWriterSchema, decodeFirstBlock)
                            ?: ArrayBlockDirectDecoder(onCollectionSizeDecoded, currentWriterSchema, decodeFirstBlock, avro, binaryDecoder)
                                .also { reusedArrayDecoder = it }
                    }

                    else -> throw unsupportedWriterTypeError(Schema.Type.ARRAY)
                }

            StructureKind.MAP ->
                when (currentWriterSchema.type) {
                    Schema.Type.MAP -> {
                        val decodeFirstBlock = decodedCollectionSize == COLLECTION_SIZE_NOT_DECODED_YET
                        reusedMapDecoder?.reset(onCollectionSizeDecoded, currentWriterSchema, decodeFirstBlock)
                            ?: MapBlockDirectDecoder(onCollectionSizeDecoded, currentWriterSchema, decodeFirstBlock, avro, binaryDecoder)
                                .also { reusedMapDecoder = it }
                    }

                    Schema.Type.RECORD ->
                        RecordAsMapDirectDecoder(
                            currentWriterSchema,
                            avro,
                            binaryDecoder
                        )

                    else -> throw unsupportedWriterTypeError(Schema.Type.MAP)
                }

            StructureKind.CLASS, StructureKind.OBJECT ->
                when (currentWriterSchema.type) {
                    Schema.Type.RECORD ->
                        reusedRecordDecoder?.reset(currentWriterSchema, descriptor)
                            ?: RecordDirectDecoder(currentWriterSchema, descriptor, avro, binaryDecoder).also { reusedRecordDecoder = it }

                    else -> throw unsupportedWriterTypeError(Schema.Type.RECORD)
                }

            is PolymorphicKind -> PolymorphicDecoder(avro, descriptor, currentWriterSchema, binaryDecoder)

            else -> throw SerializationException("Unsupported descriptor for structure decoding: $descriptor")
        }
    }

    private fun decodeAndResolveUnion() {
        if (currentWriterSchema.type == Schema.Type.UNION) {
            currentWriterSchema = currentWriterSchema.types[binaryDecoder.readIndex()]
        }
    }

    override fun decodeNotNullMark(): Boolean {
        decodeAndResolveUnion()

        return currentWriterSchema.type != Schema.Type.NULL
    }

    override fun decodeNull(): Nothing? {
        if (currentWriterSchema.type != Schema.Type.NULL) {
            throw unsupportedWriterTypeError(Schema.Type.NULL)
        }
        binaryDecoder.readNull()
        return null
    }

    override fun decodeBoolean(): Boolean {
        return when (currentWriterSchema.type) {
            Schema.Type.BOOLEAN -> binaryDecoder.readBoolean()
            Schema.Type.STRING -> binaryDecoder.readString().toBooleanStrict()
            else -> throw unsupportedWriterTypeError(Schema.Type.BOOLEAN, Schema.Type.STRING)
        }
    }

    override fun decodeByte(): Byte {
        return decodeInt().toByteExact()
    }

    override fun decodeShort(): Short {
        return decodeInt().toShortExact()
    }

    override fun decodeInt(): Int {
        return when (currentWriterSchema.type) {
            Schema.Type.INT -> binaryDecoder.readInt()
            Schema.Type.LONG -> binaryDecoder.readLong().toIntExact()
            Schema.Type.STRING -> binaryDecoder.readString().toInt()
            else -> throw unsupportedWriterTypeError(Schema.Type.INT, Schema.Type.LONG, Schema.Type.STRING)
        }
    }

    override fun decodeLong(): Long {
        return when (currentWriterSchema.type) {
            Schema.Type.LONG -> binaryDecoder.readLong()
            Schema.Type.INT -> binaryDecoder.readInt().toLong()
            Schema.Type.STRING -> binaryDecoder.readString().toLong()
            else -> throw unsupportedWriterTypeError(Schema.Type.LONG, Schema.Type.INT, Schema.Type.STRING)
        }
    }

    override fun decodeFloat(): Float {
        return when (currentWriterSchema.type) {
            Schema.Type.FLOAT -> binaryDecoder.readFloat()
            Schema.Type.DOUBLE -> binaryDecoder.readDouble().toFloatExact()
            Schema.Type.INT -> binaryDecoder.readInt().toFloat()
            Schema.Type.LONG -> binaryDecoder.readLong().toFloat()
            Schema.Type.STRING -> binaryDecoder.readString().toFloat()
            else -> throw unsupportedWriterTypeError(Schema.Type.FLOAT, Schema.Type.DOUBLE, Schema.Type.INT, Schema.Type.LONG, Schema.Type.STRING)
        }
    }

    override fun decodeDouble(): Double {
        return when (currentWriterSchema.type) {
            Schema.Type.FLOAT -> binaryDecoder.readFloat().toDouble()
            Schema.Type.DOUBLE -> binaryDecoder.readDouble()
            Schema.Type.INT -> binaryDecoder.readInt().toDouble()
            Schema.Type.LONG -> binaryDecoder.readLong().toDouble()
            Schema.Type.STRING -> binaryDecoder.readString().toDouble()
            else -> throw unsupportedWriterTypeError(Schema.Type.DOUBLE, Schema.Type.FLOAT, Schema.Type.INT, Schema.Type.LONG, Schema.Type.STRING)
        }
    }

    override fun decodeChar(): Char {
        return when (currentWriterSchema.type) {
            Schema.Type.INT -> binaryDecoder.readInt().toChar()
            Schema.Type.STRING -> binaryDecoder.readString(null).single()
            else -> throw unsupportedWriterTypeError(Schema.Type.INT, Schema.Type.STRING)
        }
    }

    override fun decodeString(): String {
        return when (currentWriterSchema.type) {
            Schema.Type.STRING -> binaryDecoder.readString()

            Schema.Type.BYTES -> binaryDecoder.readBytes().decodeToString()

            Schema.Type.FIXED -> binaryDecoder.readFixedBytes(currentWriterSchema.fixedSize).decodeToString()

            Schema.Type.BOOLEAN -> binaryDecoder.readBoolean().toString()

            Schema.Type.INT -> binaryDecoder.readInt().toString()

            Schema.Type.LONG -> binaryDecoder.readLong().toString()

            Schema.Type.FLOAT -> binaryDecoder.readFloat().toString()

            Schema.Type.DOUBLE -> binaryDecoder.readDouble().toString()

            Schema.Type.ENUM -> currentWriterSchema.enumSymbols[binaryDecoder.readEnum()]

            else -> throw unsupportedWriterTypeError(
                Schema.Type.STRING,
                Schema.Type.BYTES,
                Schema.Type.FIXED,
                Schema.Type.BOOLEAN,
                Schema.Type.INT,
                Schema.Type.LONG,
                Schema.Type.FLOAT,
                Schema.Type.DOUBLE,
                Schema.Type.ENUM
            )
        }
    }

    override fun decodeEnum(enumDescriptor: SerialDescriptor): Int {
        return when (currentWriterSchema.type) {
            Schema.Type.ENUM -> {
                if (currentWriterSchema.isFullNameOrAliasMatch(enumDescriptor)) {
                    val enumSymbol = currentWriterSchema.enumSymbols[binaryDecoder.readEnum()]
                    enumDescriptor.getEnumIndex(enumSymbol)
                } else {
                    throw unsupportedWriterTypeError(Schema.Type.ENUM, Schema.Type.STRING)
                }
            }

            Schema.Type.STRING -> {
                val enumSymbol = binaryDecoder.readString()
                enumDescriptor.getEnumIndex(enumSymbol)
            }

            else -> throw unsupportedWriterTypeError(Schema.Type.ENUM, Schema.Type.STRING)
        }
    }

    private fun SerialDescriptor.getEnumIndex(enumName: String): Int {
        val idx = getElementIndex(enumName)
        return if (idx >= 0) {
            idx
        } else {
            avro.enumResolver.getDefaultValueIndex(this)
                ?: throw SerializationException("Unknown enum symbol name '$enumName' for Enum '${this.serialName}' for writer schema $currentWriterSchema")
        }
    }

    override fun decodeBytes(): ByteArray {
        return when (currentWriterSchema.type) {
            Schema.Type.BYTES -> binaryDecoder.readBytes()
            Schema.Type.FIXED -> binaryDecoder.readFixedBytes(currentWriterSchema.fixedSize)
            Schema.Type.STRING -> binaryDecoder.readString(null).bytes
            else -> throw unsupportedWriterTypeError(Schema.Type.BYTES, Schema.Type.FIXED, Schema.Type.STRING)
        }
    }

    override fun decodeFixed(): GenericFixed {
        return when (currentWriterSchema.type) {
            Schema.Type.BYTES -> GenericData.Fixed(currentWriterSchema, binaryDecoder.readBytes())
            Schema.Type.FIXED -> GenericData.Fixed(currentWriterSchema, binaryDecoder.readFixedBytes(currentWriterSchema.fixedSize))
            Schema.Type.STRING -> GenericData.Fixed(currentWriterSchema, binaryDecoder.readString(null).bytes)
            else -> throw unsupportedWriterTypeError(Schema.Type.FIXED, Schema.Type.BYTES, Schema.Type.STRING)
        }
    }
}

private fun org.apache.avro.io.Decoder.readFixedBytes(size: Int): ByteArray {
    return ByteArray(size).also { buf -> readFixed(buf) }
}

private fun org.apache.avro.io.Decoder.readBytes(): ByteArray {
    val buffer = readBytes(null)
    if (buffer.hasArray()) {
        return buffer.array()
    }
    return ByteArray(buffer.remaining())
        .apply { buffer.get(this) }
}

private class PolymorphicDecoder(
    avro: Avro,
    descriptor: SerialDescriptor,
    schema: Schema,
    private val binaryDecoder: org.apache.avro.io.Decoder,
) : AbstractPolymorphicDecoder(avro, descriptor, schema) {
    override fun tryFindSerialNameForUnion(
        namesAndAliasesToSerialName: Map<String, String>,
        schema: Schema,
    ): Pair<String, Schema>? {
        return tryFindSerialName(namesAndAliasesToSerialName, schema.types[binaryDecoder.readIndex()])
    }

    override fun newDecoder(chosenSchema: Schema): Decoder {
        return AvroValueDirectDecoder(chosenSchema, avro, binaryDecoder)
    }
}