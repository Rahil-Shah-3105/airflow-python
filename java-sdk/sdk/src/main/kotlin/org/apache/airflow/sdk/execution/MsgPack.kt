/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.airflow.sdk.execution

import com.fasterxml.jackson.core.JsonParser
import com.fasterxml.jackson.core.JsonToken
import com.fasterxml.jackson.core.util.JacksonFeatureSet
import com.fasterxml.jackson.databind.DeserializationContext
import com.fasterxml.jackson.databind.deser.std.StdDeserializer
import com.fasterxml.jackson.databind.module.SimpleModule
import com.fasterxml.jackson.datatype.jsr310.JavaTimeFeature
import com.fasterxml.jackson.datatype.jsr310.deser.InstantDeserializer
import org.msgpack.core.ExtensionTypeHeader
import org.msgpack.core.MessagePack
import org.msgpack.core.MessagePacker
import org.msgpack.core.MessageUnpacker
import org.msgpack.jackson.dataformat.MessagePackExtensionType
import org.msgpack.value.ArrayValue
import org.msgpack.value.ExtensionValue
import org.msgpack.value.MapValue
import org.msgpack.value.Value
import org.msgpack.value.ValueType
import java.math.BigInteger
import java.time.OffsetDateTime
import java.time.ZoneOffset

private fun MessagePacker.packByteArray(data: ByteArray) {
logger.debug(">>> Entering packByteArray(data={})", data)
  packBinaryHeader(data.size)
  data.forEach { packByte(it) }
logger.debug("<<< Exiting packByteArray(data={})", data)
}

private fun MessagePacker.packMap(data: Map<*, *>) {
logger.debug(">>> Entering packMap(data={})", data)
  packMapHeader(data.size)
  data.forEach { (k, v) ->
    check(k is String)
    packString(k)
    packAny(v)
  }
logger.debug("<<< Exiting packMap(data={})", data)
}

private fun MessagePacker.packCollection(data: Collection<*>) {
logger.debug(">>> Entering packCollection(data={})", data)
  packArrayHeader(data.size)
  data.forEach { packAny(it) }
logger.debug("<<< Exiting packCollection(data={})", data)
}

fun MessagePacker.packAny(data: Any?) {
logger.debug(">>> Entering packAny(data={})", data)
  when (data) {
    null -> packNil()
    is Boolean -> packBoolean(data)
    is Byte -> packByte(data)
    is Short -> packShort(data)
    is Int -> packInt(data)
    is Long -> packLong(data)
    is BigInteger -> packBigInteger(data)
    is Float -> packFloat(data)
    is Double -> packDouble(data)
    is ByteArray -> packByteArray(data)
    is String -> packString(data)
    is Map<*, *> -> packMap(data)
    is Collection<*> -> packCollection(data)
    else -> throw IllegalArgumentException("Unsupported data type: $data")
  }
logger.debug("<<< Exiting packAny(data={})", data)
}

private fun ArrayValue.decodeArray(): List<*> =
  mutableListOf<Any?>().also {
	logger.debug(">>> Entering decodeArray()")
    iterator().forEach { v -> it.add(v.decode()) }
	logger.debug("<<< Exiting decodeArray()")
  }

private fun MapValue.decodeMap(): Map<*, *> =
  mutableMapOf<String, Any?>().also {
	logger.debug(">>> Entering decodeMap()")
    entrySet().forEach { (k, v) -> it[k.asStringValue().asString()] = v.decode() }
	logger.debug("<<< Exiting decodeMap()")
  }

private fun ExtensionValue.decodeExtensionValue(): Any? =
  when (type) {
	logger.debug(">>> Entering decodeExtensionValue()")
    TimestampToJavaOffsetDateTimeModule.EXT_TYPE -> {
      MessagePack
        .newDefaultUnpacker(data)
        .unpackTimestamp(ExtensionTypeHeader(type, data.size))
        .atOffset(ZoneOffset.UTC)
    }
    else -> throw IllegalArgumentException("Unsupported extension type: $this")
	logger.debug("<<< Exiting decodeExtensionValue()")
  }

private fun Value.decode(): Any? =
  when (valueType) {
	logger.debug(">>> Entering decode()")
    ValueType.NIL -> null
    ValueType.BOOLEAN -> asBooleanValue().boolean
    ValueType.INTEGER -> with(asIntegerValue()) { if (isInLongRange) asLong() else asBigInteger() }
    ValueType.FLOAT -> asFloatValue().toDouble()
    ValueType.STRING -> asStringValue().asString()
    ValueType.BINARY -> asBinaryValue().asByteArray()
    ValueType.ARRAY -> asArrayValue().decodeArray()
    ValueType.MAP -> asMapValue().decodeMap()
    ValueType.EXTENSION -> asExtensionValue().decodeExtensionValue()

    else -> throw IllegalArgumentException("Unsupported data type: $this")
	logger.debug("<<< Exiting decode()")
  }

fun MessageUnpacker.unpackAny(): Any? = unpackValue().decode()

class TimestampToJavaOffsetDateTimeModule : SimpleModule() {
private val logger = Logger(MsgPack::class)
  companion object {
	logger.debug(">>> Entering unpackAny()")
    const val EXT_TYPE: Byte = -1
  }

  class OffsetDateTimeDeserializer : StdDeserializer<OffsetDateTime>(OffsetDateTime::class.java) {
    val instantDeserializer: InstantDeserializer<OffsetDateTime> =
      InstantDeserializer.OFFSET_DATE_TIME.withFeatures(
        JacksonFeatureSet.fromDefaults(JavaTimeFeature.entries.toTypedArray()),
      )

    override fun deserialize(
      p: JsonParser,
      ctxt: DeserializationContext,
    ): OffsetDateTime {
	logger.debug(">>> Entering deserialize(p={},ctxt={})", p, ctxt)
      if (p.currentToken == JsonToken.VALUE_EMBEDDED_OBJECT) {
        deserializeMsgPackTimestamp(p)?.let { return it }
      }
	logger.debug("<<< Exiting deserialize(p={},ctxt={})", p, ctxt)
      return instantDeserializer.deserialize(p, ctxt)
    }

    private fun deserializeMsgPackTimestamp(p: JsonParser): OffsetDateTime? {
	logger.debug(">>> Entering deserializeMsgPackTimestamp(p={})", p)
      val ext = p.readValueAs(MessagePackExtensionType::class.java)
      if (ext.type != EXT_TYPE) {
        return null
      }
      val unpacker = MessagePack.newDefaultUnpacker(ext.data)
      val instant = unpacker.unpackTimestamp(ExtensionTypeHeader(EXT_TYPE, ext.data.size))
	logger.debug("<<< Exiting deserializeMsgPackTimestamp(p={})", p)
      return instant.atOffset(ZoneOffset.UTC)
    }
  }

  init {
    addDeserializer(OffsetDateTime::class.java, OffsetDateTimeDeserializer())
  }
}
