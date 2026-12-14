package com.github.avrokotlin.avro4k.internal.decoder.direct

import com.github.avrokotlin.avro4k.Avro
import com.github.avrokotlin.avro4k.internal.IllegalIndexedAccessError
import com.github.avrokotlin.avro4k.internal.SerializerLocatorMiddleware
import kotlinx.serialization.DeserializationStrategy
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.descriptors.SerialDescriptor
import org.apache.avro.Schema

internal class ArrayBlockDirectDecoder(
    arraySchema: Schema,
    private var decodeFirstBlock: Boolean,
    private val onCollectionSizeDecoded: (Int) -> Unit,
    avro: Avro,
    binaryDecoder: org.apache.avro.io.Decoder,
) : AbstractAvroDirectDecoder(avro, binaryDecoder) {
    private var elementSchema: Schema = arraySchema.elementType
    override var currentWriterSchema: Schema = elementSchema

    private var lastPassThroughDeserializer: DeserializationStrategy<*>? = null
    private var lastMiddlewareDeserializer: DeserializationStrategy<*>? = null

    fun reset(
        arraySchema: Schema,
        decodeFirstBlock: Boolean,
    ): ArrayBlockDirectDecoder {
        elementSchema = arraySchema.elementType
        currentWriterSchema = elementSchema
        this.decodeFirstBlock = decodeFirstBlock
        decodedCollectionSize = COLLECTION_SIZE_NOT_DECODED_YET
        return this
    }

    override fun decodeCollectionSize(descriptor: SerialDescriptor): Int {
        return if (decodeFirstBlock) {
            binaryDecoder.readArrayStart().toInt()
        } else {
            binaryDecoder.arrayNext().toInt()
        }.also(onCollectionSizeDecoded)
    }

    override fun beginElement(
        descriptor: SerialDescriptor,
        index: Int,
    ) {
        // a union element is resolved to one of its branches, so the union is restored before the next element
        if (elementSchema.type == Schema.Type.UNION) {
            currentWriterSchema = elementSchema
        }
    }

    override fun <T> decodeSerializableValue(deserializer: DeserializationStrategy<T>): T {
        if (elementSchema.type != Schema.Type.UNION) {
            if (deserializer === lastPassThroughDeserializer) {
                return deserializer.deserialize(this)
            }
            if (deserializer !== lastMiddlewareDeserializer) {
                if (SerializerLocatorMiddleware.isPassThrough(deserializer)) {
                    lastPassThroughDeserializer = deserializer
                    return deserializer.deserialize(this)
                }
                lastMiddlewareDeserializer = deserializer
            }
        }
        return super.decodeSerializableValue(deserializer)
    }

    override fun decodeBoolean(): Boolean = if (elementSchema.type == Schema.Type.BOOLEAN) binaryDecoder.readBoolean() else super.decodeBoolean()

    override fun decodeInt(): Int = if (elementSchema.type == Schema.Type.INT) binaryDecoder.readInt() else super.decodeInt()

    override fun decodeLong(): Long = if (elementSchema.type == Schema.Type.LONG) binaryDecoder.readLong() else super.decodeLong()

    override fun decodeFloat(): Float = if (elementSchema.type == Schema.Type.FLOAT) binaryDecoder.readFloat() else super.decodeFloat()

    override fun decodeDouble(): Double = if (elementSchema.type == Schema.Type.DOUBLE) binaryDecoder.readDouble() else super.decodeDouble()

    @OptIn(ExperimentalSerializationApi::class)
    override fun decodeSequentially() = true

    override fun decodeElementIndex(descriptor: SerialDescriptor): Int {
        throw IllegalIndexedAccessError()
    }
}

internal class MapBlockDirectDecoder(
    private var mapSchema: Schema,
    private var decodeFirstBlock: Boolean,
    private val onCollectionSizeDecoded: (Int) -> Unit,
    avro: Avro,
    binaryDecoder: org.apache.avro.io.Decoder,
) : AbstractAvroDirectDecoder(avro, binaryDecoder) {
    override lateinit var currentWriterSchema: Schema

    fun reset(
        mapSchema: Schema,
        decodeFirstBlock: Boolean,
    ): MapBlockDirectDecoder {
        this.mapSchema = mapSchema
        this.decodeFirstBlock = decodeFirstBlock
        decodedCollectionSize = COLLECTION_SIZE_NOT_DECODED_YET
        return this
    }

    override fun decodeCollectionSize(descriptor: SerialDescriptor): Int {
        return if (decodeFirstBlock) {
            binaryDecoder.readMapStart().toInt()
        } else {
            binaryDecoder.mapNext().toInt()
        }.also(onCollectionSizeDecoded)
    }

    override fun beginElement(
        descriptor: SerialDescriptor,
        index: Int,
    ) {
        // reset the current writer schema in of the element is a union (as a union is resolved)
        currentWriterSchema = if (index % 2 == 0) KEY_SCHEMA else mapSchema.valueType
    }

    @OptIn(ExperimentalSerializationApi::class)
    override fun decodeSequentially() = true

    override fun decodeElementIndex(descriptor: SerialDescriptor): Int {
        throw IllegalIndexedAccessError()
    }

    companion object {
        private val KEY_SCHEMA = Schema.create(Schema.Type.STRING)
    }
}