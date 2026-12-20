// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.chronon.online.temporalstore

import java.util

import ai.chronon.api.StructType
import ai.chronon.online.{
  Api,
  ExternalSourceRegistry,
  FlagStore,
  GroupByServingInfoParsed,
  KVStore,
  LoggableResponse,
  Mutation,
  StreamDecoder
}

/** A [[FlagStore]] with nothing switched on. */
class NoOpFlagStore extends FlagStore {
  override def isSet(flagName: String, attributes: util.Map[String, String]): java.lang.Boolean = false
}

/** Chronon `Api` whose KV store is TemporalStore. Chronon constructs it with a `Map[String,String]`
  * of user settings; see [[TemporalStoreConfig.fromProps]] for the keys.
  *
  * Only the KV store is provided by this module. Streaming decode, response logging and external
  * sources are not part of this change: `streamDecoder` refuses, `logResponse` drops the record,
  * and `externalRegistry` is an empty registry.
  */
class TemporalStoreApi(userConf: Map[String, String]) extends Api(userConf) {
  setFlagStore(new NoOpFlagStore)

  private lazy val store: TemporalStoreKVStore = new TemporalStoreKVStore(TemporalStoreConfig.fromProps(userConf))

  override def genKvStore: KVStore = store

  override def streamDecoder(groupByServingInfoParsed: GroupByServingInfoParsed): StreamDecoder =
    new StreamDecoder {
      override def decode(bytes: Array[Byte]): Mutation =
        throw new UnsupportedOperationException("streaming decode is not provided by this module")
      override def schema: StructType =
        throw new UnsupportedOperationException("streaming decode is not provided by this module")
    }

  override lazy val externalRegistry: ExternalSourceRegistry = new ExternalSourceRegistry

  override def logResponse(resp: LoggableResponse): Unit = ()
}
