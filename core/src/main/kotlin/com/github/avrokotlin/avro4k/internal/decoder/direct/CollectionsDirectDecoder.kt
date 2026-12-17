package com.github.avrokotlin.avro4k.internal.decoder.direct

import com.github.avrokotlin.avro4k.Avro
import com.github.avrokotlin.avro4k.internal.IllegalIndexedAccessError
import com.github.avrokotlin.avro4k.internal.SerializerLocatorMiddleware
import kotlinx.serialization.DeserializationStrategy
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.descriptors.SerialDescriptor
import org.apache.avro.Schema

internal class ArrayBlockDirectDecoder(
    private var arraySchema: Schema,
    private var decodeFirstBlock: Boolean,
    private val onCollectionSizeDecoded: (Int) -> Unit,
    avro: Avro,
    binaryDecoder: org.apache.avro.io.Decoder,
) : AbstractAvroDirectDecoder(avro, binaryDecoder) {
    override lateinit var currentWriterSchema: Schema

    private var cachedPassThroughDeserializer: DeserializationStrategy<*>? = null
    private var cachedNotPassThroughDeserializer: DeserializationStrategy<*>? = null

    fun reset(
        arraySchema: Schema,
        decodeFirstBlock: Boolean,
    ): ArrayBlockDirectDecoder {
        this.arraySchema = arraySchema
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
        // reset the current writer schema in of the element is a union (as a union is resolved)
        currentWriterSchema = arraySchema.elementType
    }

    override fun <T> decodeSerializableValue(deserializer: DeserializationStrategy<T>): T {
        if (arraySchema.elementType.type != Schema.Type.UNION) {
            if (deserializer === cachedPassThroughDeserializer) {
                return deserializer.deserialize(this)
            }
            if (deserializer !== cachedNotPassThroughDeserializer) {
                if (SerializerLocatorMiddleware.isPassThrough(deserializer)) {
                    cachedPassThroughDeserializer = deserializer
                    return deserializer.deserialize(this)
                }
                cachedNotPassThroughDeserializer = deserializer
            }
        }
        return super.decodeSerializableValue(deserializer)
    }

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