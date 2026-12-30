# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 MatrixArkAI
"""A Feast **online store** backed by TemporalStore.

This is the online store integration point, not an offline store and not a
materialization engine. The distinction decides what Feast will and will not
call, so it is worth being exact about:

* An **online store** implements :class:`feast.infra.online_stores.online_store.OnlineStore`
  -- ``online_write_batch`` and ``online_read`` -- and is what
  ``store.get_online_features(...)`` reads from at serving time. That is what
  this module is.
* An **offline store** answers historical, point-in-time-correct training
  queries over a warehouse. TemporalStore is not wired up as one here.
* A **materialization engine** is the thing that *moves* rows from the offline
  store into the online store. This integration does not replace it: the stock
  local and Bytewax engines materialize **into** this store by calling
  ``online_write_batch``, which is the normal arrangement.

Layout
------
One TemporalStore hash per ``(project, entity key)``, which is the same
granularity Feast's own Redis store uses, so a row's feature values and its
event timestamp are one key's worth of work:

* **Key** -- ``"{hex(serialized_entity_key)}:{project}"``. TemporalStore keys
  are UTF-8 ``String``, and a serialized Feast entity key is arbitrary binary,
  so it is hex-encoded. That is 2x on the **key**, and nothing on the value.
  Feast's Redis store can use the raw bytes because a Redis key is a byte
  string; this is a real difference in stored key footprint and it is stated
  here so nobody quotes a footprint ratio off it without knowing.
* **Field** -- ``"{feature_view}:{feature_name}"``, plus one
  ``"_ts:{feature_view}"`` holding the row's event timestamp as a serialized
  protobuf ``Timestamp``. Feast's Redis store hashes that same string through
  mmh3 into 8 raw bytes; a TemporalStore hash field is a ``String``, so the
  readable name is kept instead of hex-encoding a digest to the same or
  greater width.
* **Value** -- ``ValueProto.SerializeToString()``, byte for byte what Feast's
  Redis, SQLite and Postgres stores keep. The values are therefore matched
  across stores by construction, which is the only reason a latency comparison
  between them means anything.

Reads use bounded protobuf batches with shared field projections over HTTP or
gRPC. The latest-value write compares timestamps and replaces accepted rows
atomically, with optional expiry. Augmented or mixed-layout writes use
bounded protobuf command batches.
"""

from __future__ import annotations

import asyncio
import logging
import struct
import zlib
from collections import defaultdict
from calendar import timegm
from datetime import datetime, timezone
from functools import lru_cache
from itertools import chain, islice
from typing import Any, Callable, Dict, Iterable, List, Literal, Optional, Sequence, Tuple, Union

from google.protobuf.timestamp_pb2 import Timestamp
from pydantic import Field, StrictStr

from feast import Entity, FeatureView, RepoConfig, utils
from feast.infra.key_encoding_utils import serialize_entity_key
from feast.infra.online_stores.online_store import OnlineStore
from feast.infra.supported_async_methods import SupportedAsyncMethods
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto, ValueType

from feast.repo_config import FeastConfigBaseModel
from feast.types import Int32, Int64

from ._wire import WireError, _Reader, _bytes_field
from .client import TemporalStoreClient, _BinaryProjectionRows, decode_bytes
from .projected_response import (
    populate_projected_response, populate_streamed_projections, streamed_projection_columns,
)

logger = logging.getLogger(__name__)

_UNIX_EPOCH_ORDINAL = datetime(1970, 1, 1).toordinal()


def _write_timestamp_parts(timestamp: datetime) -> tuple[int, int]:
    # Feast supplies Python datetimes. UTC and naive values need no calendar tuple.
    if type(timestamp) is datetime and (timestamp.tzinfo is None or timestamp.tzinfo is timezone.utc):
        seconds = (
            (timestamp.toordinal() - _UNIX_EPOCH_ORDINAL) * 86400
            + timestamp.hour * 3600 + timestamp.minute * 60 + timestamp.second
        )
        return seconds, timestamp.microsecond * 1000
    aware = utils.make_tzaware(timestamp)
    return timegm(aware.utctimetuple()), aware.microsecond * 1000

_AggregateEntityKeyCacheEntry = Union[
    Tuple[EntityKeyProto, str],
    Tuple[EntityKeyProto, str, str, bool, str],
]

__all__ = ["TemporalStoreCommandOnlineStoreConfig", "TemporalStoreCommandOnlineStore"]

_FULL_CLASS_PATH = "feast_temporalstore_command.TemporalStoreCommandOnlineStore"
_TEARDOWN_TRACKING_SHARDS = 1024
_LATEST_TEARDOWN_TRACKING_SHARDS = 128
_MAX_TRACKING_MEMBERS = 1024  # TemporalStore SetAddMany limit.
_VECTOR_BYTES_FIELD = ValueProto.DESCRIPTOR.fields_by_name["bytes_val"].number
_VECTOR_BYTES_TAG = (_VECTOR_BYTES_FIELD << 3) | 2


def _decode_precomputed_vector(raw: bytes) -> Optional[bytes]:
    # Vectors written here contain one bytes field. Copy its payload directly.
    if raw and raw[0] == _VECTOR_BYTES_TAG:
        length = len(raw)
        if length >= 2:
            first = raw[1]
            if first < 0x80:
                if first == length - 2:
                    return raw[2:]
            elif length >= 3 and raw[2] < 0x80:
                if ((raw[2] << 7) | (first & 0x7f)) == length - 3:
                    return raw[3:]
        reader = _Reader(raw, 1)
        try:
            start, end = reader.span()
        except WireError:
            pass
        else:
            if start <= 5 and end == len(raw):
                return raw[start:end]
    # Preserve protobuf oneof and error semantics for other stored shapes.
    value = ValueProto.FromString(raw)
    return value.bytes_val if value.HasField("bytes_val") else None

_NO_VECTOR_SEARCH = (
    "TemporalStore's online store does not serve vector or document retrieval. It "
    "stores a feature row as a hash of serialized values addressed by entity key, "
    "and keeps no embedding index, so there is nothing to search by distance and no "
    "cheap way to synthesise one at query time. "
    "`retrieve_online_documents` and `retrieve_online_documents_v2` are therefore "
    "refused HERE, deliberately, rather than inherited from Feast's base class: an "
    "inherited NotImplementedError names an abstract method and leaves a reader "
    "wondering whether the integration is unfinished. This one is finished, and this "
    "query is out of scope for it. Use an online store with a vector index for "
    "document retrieval, and this one for key-addressed feature serving."
)


class TemporalStoreCommandOnlineStoreConfig(FeastConfigBaseModel):
    """Online store config for TemporalStore."""

    type: Literal[_FULL_CLASS_PATH] = _FULL_CLASS_PATH
    """Online store type selector."""

    host: StrictStr = "127.0.0.1"
    """Host of the TemporalStore data node."""

    transport: Literal["grpc", "http"] = "grpc"
    """Protobuf transport to the datanode. HTTP uses an explicitly configured shard."""

    port: int = 17202
    """Datanode command port. The default is 17202 for gRPC and 17102 for HTTP."""

    shard_id: int = 1
    """Shard the commands are addressed to."""

    meta_url: Optional[StrictStr] = None
    """Metaserver URL for the shared gRPC table client."""

    proxy_target: Optional[StrictStr] = None
    """Optional protobuf proxy authority for a metadata-routed table."""

    namespace: StrictStr = "feast"
    """TemporalStore namespace for the online store's table."""

    table_name: Optional[StrictStr] = None
    """Existing TemporalStore table to use when meta_url is set."""

    timeout_seconds: float = 10.0
    """Per-request socket timeout."""

    max_batch_commands: int = 512
    """Maximum commands per gRPC batch during reads."""

    max_vector_read_batch_commands: Optional[int] = Field(default=None, ge=1)
    """Optional tighter command limit for precomputed vector reads."""

    max_async_read_batch_commands: Optional[int] = Field(default=None, ge=1, strict=True)
    """Optional tighter command limit for asynchronous online reads."""

    max_async_read_batches: int = 1
    """Concurrent gRPC batches per async read, from 1 to 32; 1 keeps serial reads."""

    max_write_batch_commands: int = 4096
    """Maximum commands per gRPC batch during materialization writes."""

    interleave_materialization: bool = True
    """Let readers run between atomic row groups; await the configured durability."""

    max_batch_request_bytes: int = 4 * 1024 * 1024
    """Approximate encoded command bytes per gRPC batch."""

    key_ttl_seconds: Optional[int] = None
    """Expiry armed on each entity key and feature history series after a write.

    TemporalStore's command surface has no key-space scan, so this is the only
    mechanism that reclaims rows without the caller remembering their keys --
    see :meth:`TemporalStoreCommandOnlineStore.teardown`.
    """

    skip_dedup: bool = False
    """Disable stored-event timestamp suppression when set to True.

    The default uses an atomic conditional write for common latest-value
    batches. History, tracking, mixed layouts and older nodes use timestamp
    reads plus writes instead. True permits older input to replace newer data.
    """

    adaptive_timestamp_prefetch: bool = True
    """Read timestamps before serializing mostly stale latest-value batches.

    A per-thread hint learns from bulk stale rejections and turns off for
    mostly fresh input. No timestamp values are cached. Surviving shared-layout
    rows still use atomic conditional writes; False disables this optimization.
    """

    write_feature_history: bool = False
    """Also append every value to a TemporalStore feature series.

    Off by default. When on, each written value is additionally appended to a
    per-``(view, entity, feature)`` feature series keyed by its event
    timestamp. Scalar integer features also get a numeric series for native
    windowed aggregates; the raw history keeps its original serialized value.

    Serving reads do **not** change: ``online_read`` always answers from the
    hash. That is deliberate. ``FeatureQuery`` returns a window in ascending
    timestamp order and truncates with ``take(count)``, so asking it for "the
    latest point" costs O(points in the window) rather than O(1); it is a
    history read, not a latest-value read. Turning this on adds one history
    append per feature series in the batch to the **write** path and leaves the
    read path alone.
    """

    compact_numeric_history: bool = False
    """Store numeric history only as serialized feature values.

    Requires a node with ``feature_proto_agg_query`` support. Windowed numeric
    aggregates scan the retained points instead of using the separate numeric
    series, reducing write and storage cost for write-heavy history workloads.
    """

    history_base64_json: bool = False
    """Deprecated compatibility setting. Protobuf history always carries raw bytes."""

    batch_teardown_tracking: bool = False
    """Group tracked entity keys when the node supports SetAddMany."""

    split_latest_teardown_tracking: bool = False
    """Track new latest-only materializations separately to skip absent history deletes."""

    track_keys_for_teardown: bool = False
    """Record each written entity key in a per-view set so teardown can find it.

    Off by default because it adds one write per row. With it
    off, :meth:`TemporalStoreCommandOnlineStore.teardown` has nothing to enumerate and
    says so rather than silently leaving data behind.

    Async commit is supported. A release-build regression run on a fresh shard
    retained all 20,000 feature-shaped rows while this option wrote the shared
    tracking set. Container blocks can be recovered from their WAL records
    after cache pressure, so the tracking write cannot make an acknowledged
    hash row disappear.

    Tracking is spread over 1,024 deterministic sets. Each set therefore holds
    roughly one key in 1,024 instead of becoming a single ever-growing hot
    container. The count is fixed rather than configurable so a deployment
    cannot strand keys by changing it before teardown. Teardown also reads the
    former unsharded set, so views written by an older provider remain
    cleanable after an upgrade.
    """

    teardown_batch_size: int = 512
    """How many deletes `teardown` sends per round trip.

    THIS BOUND IS NOT COSMETIC. `teardown` deletes one key per row the view
    ever wrote, and that count is a property of the data, not of the caller --
    so without a bound the request size is unbounded. Measured against a live
    node: a view holding 5,000 entities built a single 5,001-command
    `/batch_execute` and the call timed out, taking the rest of the run with
    it. A view with a million entities would have built a million-command
    request. Chunking keeps each round trip's size a function of this setting
    and makes teardown's cost linear in a bounded number of calls instead of
    one unbounded one. Tracking-set reads use cursor pages of at most 256
    members, further capped by this setting.
    """


def _ts_field(feature_view_name: str) -> str:
    return f"_ts:{feature_view_name}"


def _feature_field(feature_view_name: str, feature_name: str) -> str:
    return f"{feature_view_name}:{feature_name}"


@lru_cache(maxsize=128)
def _cached_view_projection(view_name: str, features: Tuple[str, ...]):
    fields = [_feature_field(view_name, name) for name in features] + [_ts_field(view_name)]
    projection = []
    positions = []
    indexes = {}
    for field in fields:
        position = indexes.get(field)
        if position is None:
            position = len(projection)
            indexes[field] = position
            projection.append(field)
        positions.append(position)
    return tuple(projection), tuple(positions)


def _cacheable_view_projection(view_name: str, features: Sequence[str]) -> bool:
    field_chars = len(view_name) + 4 + len(features) * (len(view_name) + 1)
    return len(features) <= 128 and field_chars + sum(map(len, features)) <= 4096


def _view_projection(view_name: str, features: Tuple[str, ...]):
    if _cacheable_view_projection(view_name, features):
        return _cached_view_projection(view_name, features)
    return _cached_view_projection.__wrapped__(view_name, features)


def _group_projection(views):
    projection = []
    indexes = {}
    layouts = []
    for view_name, features in views:
        fields = [_feature_field(view_name, name) for name in features] + [_ts_field(view_name)]
        positions = []
        for field in fields:
            position = indexes.get(field)
            if position is None:
                position = len(projection)
                indexes[field] = position
                projection.append(field)
            positions.append(position)
        layouts.append(positions)
    return projection, layouts


_INT64_ENTITY_VALUE = struct.Struct("<q")


@lru_cache(maxsize=128)
def _single_entity_prefix(join_key: str) -> Optional[str]:
    prototype = EntityKeyProto(
        join_keys=[join_key], entity_values=[ValueProto(int64_val=0)]
    )
    encoded = serialize_entity_key(prototype, entity_key_serialization_version=3)
    suffix = struct.pack("<IIq", ValueType.INT64, 8, 0)
    return encoded[:-_INT64_ENTITY_VALUE.size].hex() if encoded.endswith(suffix) else None


class TemporalStoreCommandOnlineStore(OnlineStore):
    """TemporalStore implementation of Feast's online store interface."""

    _client: Optional[TemporalStoreClient] = None
    _client_signature: Optional[Tuple[Any, ...]] = None
    _last_group_projection = None

    # -- plumbing ------------------------------------------------------------

    def _get_client(
        self, config: RepoConfig
    ) -> TemporalStoreClient:  # pragma: no cover - trivial
        online_config = config.online_store
        assert isinstance(online_config, TemporalStoreCommandOnlineStoreConfig)
        transport = online_config.transport
        if transport == "http" and (online_config.meta_url or online_config.proxy_target):
            raise ValueError("transport=http requires a direct datanode and shard; use grpc for table routing")
        port = online_config.port
        if transport == "http" and "port" not in online_config.model_fields_set:
            port = 17102
        signature = (
            online_config.host,
            port,
            online_config.shard_id,
            online_config.timeout_seconds,
            online_config.max_batch_commands,
            online_config.max_batch_request_bytes,
            online_config.max_write_batch_commands,
            online_config.max_async_read_batches,
        )
        async_limit = online_config.max_async_read_batch_commands
        client_options = {} if async_limit is None else {"max_async_read_batch_commands": async_limit}
        routing = (online_config.meta_url, online_config.namespace, online_config.table_name)
        connection_signature = ("http",) + signature if transport == "http" else signature
        if async_limit is not None:
            connection_signature += (async_limit,)
        if online_config.meta_url:
            connection_signature += routing
        # Rebuild on a config change rather than handing back a client pointed
        # at the previous node: a cached client that outlives its config reads
        # the wrong store and still answers.
        if online_config.proxy_target:
            if not online_config.meta_url:
                raise ValueError("meta_url is required with proxy_target")
            connection_signature += (online_config.proxy_target,)
        if self._client is None or self._client_signature != connection_signature:
            if online_config.meta_url:
                if not online_config.table_name:
                    raise ValueError("table_name is required with meta_url")
                from .table_client import TableFeastClient

                client = TableFeastClient(*routing, *signature, proxy_target=online_config.proxy_target, **client_options)
            elif transport == "http":
                from .table_client import DirectHttpFeastClient

                client = DirectHttpFeastClient(*signature, **client_options)
            else:
                from .table_client import DirectGrpcFeastClient

                client = DirectGrpcFeastClient(*signature, **client_options)
            if self._client is not None:
                self._client.close()
            self._client = client
            self._client_signature = connection_signature
        return self._client

    @staticmethod
    def _view_name(table: FeatureView, config: RepoConfig) -> str:
        # Mirror the Redis store's handling of online feature-view versioning so
        # a repo that enables it gets the same key space from either backend.
        try:
            from feast.infra.online_stores.helpers import compute_versioned_name

            return compute_versioned_name(
                table, config.registry.enable_online_feature_view_versioning
            )
        except Exception:
            return table.name

    def _is_versioned_read_supported(self) -> bool:
        """Version tags are part of every feature and timestamp field name."""
        return True

    @staticmethod
    def _entity_key_hex(config: RepoConfig, entity_key: EntityKeyProto) -> str:
        version = config.entity_key_serialization_version
        if version == 3:
            join_keys, values = entity_key.join_keys, entity_key.entity_values
            if len(join_keys) == len(values) == 1:
                value = values[0]
                if value.WhichOneof("val") == "int64_val":
                    prefix = _single_entity_prefix(join_keys[0])
                    if prefix is not None:
                        return prefix + _INT64_ENTITY_VALUE.pack(value.int64_val).hex()
        return serialize_entity_key(
            entity_key,
            entity_key_serialization_version=version,
        ).hex()

    @classmethod
    def _entity_hash_key(cls, config: RepoConfig, entity_key: EntityKeyProto) -> str:
        return f"{cls._entity_key_hex(config, entity_key)}:{config.project}"

    @staticmethod
    def _write_entity_keys(config, data, encode):
        keys = []
        previous = None
        for row in data:
            entity = row[0]
            if not keys or entity is not previous:
                key = encode(config, entity)
                previous = entity
            keys.append(key)
        return keys

    # -- writes --------------------------------------------------------------

    @staticmethod
    def _read_stored_timestamps(client, keys, field, timestamps):
        read_rows = getattr(client, "iter_hash_multi_get", client.batch_hash_multi_get)
        previous = None
        event_nanos = 0
        for values, key in zip(read_rows(keys, [field]), keys):
            raw = values[0] if values else None
            if raw is None:
                continue
            if type(raw) is not bytes:
                raw = decode_bytes(raw)
            if raw != previous:
                stamp = Timestamp.FromString(raw)
                event_nanos = stamp.seconds * 1_000_000_000 + stamp.nanos
                previous = raw
            timestamps[key] = event_nanos

    def online_write_batch(
        self,
        config: RepoConfig,
        table: FeatureView,
        data: List[
            Tuple[EntityKeyProto, Dict[str, ValueProto], datetime, Optional[datetime]]
        ],
        progress: Optional[Callable[[int], Any]],
    ) -> None:
        if not data:
            return
        online_config = config.online_store
        assert isinstance(online_config, TemporalStoreCommandOnlineStoreConfig)
        ttl_ms = (
            int(online_config.key_ttl_seconds) * 1000
            if online_config.key_ttl_seconds
            else None
        )
        client = self._get_client(config)
        view_name = self._view_name(table, config)
        ts_field = _ts_field(view_name)

        entity_key_hexes: List[str] = []
        if online_config.write_feature_history:
            # Only allocate a cache when the sample includes an entity that
            # recurs after a different entity.
            recent = set()
            previous = None
            for entity, _values, _timestamp, _created in islice(data, 256):
                if entity is previous:
                    continue
                identity = id(entity)
                if identity in recent:
                    reuse_history_keys = True
                    break
                recent.add(identity)
                previous = entity
            else:
                reuse_history_keys = False
            del recent
            if reuse_history_keys:
                history_entities = {}
                entity_key_hexes = []
                hash_keys = []
                for entity, _values, _timestamp, _created in data:
                    identity = id(entity)
                    encoded = history_entities.get(identity)
                    if encoded is None:
                        entity_hex = self._entity_key_hex(config, entity)
                        encoded = entity_hex, f"{entity_hex}:{config.project}"
                        # Materialization often interleaves rows for the same entities.
                        # The input list holds the protobuf objects alive for this cache.
                        if len(history_entities) == 256:
                            history_entities.clear()
                        history_entities[identity] = encoded
                    entity_hex, hash_key = encoded
                    entity_key_hexes.append(entity_hex)
                    hash_keys.append(hash_key)
                del history_entities
            else:
                entity_key_hexes = self._write_entity_keys(config, data, self._entity_key_hex)
                hash_keys = [
                    f"{entity_key_hex}:{config.project}" for entity_key_hex in entity_key_hexes
                ]
        else:
            hash_keys = self._write_entity_keys(config, data, self._entity_hash_key)

        defer_stored_dedup = (
            not online_config.skip_dedup
            and not online_config.write_feature_history
            and not online_config.track_keys_for_teardown
        )
        adaptive_dedup = (
            defer_stored_dedup and online_config.adaptive_timestamp_prefetch
        )
        prefetch_timestamps = (
            adaptive_dedup and client.timestamp_prefetch_preferred(data)
        )
        prefetch_total = 0
        stored_nanos: Dict[str, int] = {}
        if not online_config.skip_dedup and (
            not defer_stored_dedup or prefetch_timestamps
        ):
            # Read just the timestamp field before the bounded write batches.
            unique_hash_keys = list(dict.fromkeys(hash_keys))
            if prefetch_timestamps:
                prefetch_total = len(unique_hash_keys)
            self._read_stored_timestamps(client, unique_hash_keys, ts_field, stored_nanos)
            del unique_hash_keys

        latest_timestamps: Dict[str, Timestamp] = {}
        latest_values: Dict[str, Dict[str, ValueProto]] = {}
        latest_serialized_values: Dict[str, Tuple[Tuple[str, ...], List[bytes]]] = {}
        history_points = defaultdict(list)
        numeric_points = defaultdict(list)
        written = 0
        skipped = 0
        previous_timestamp: Optional[datetime] = None
        previous_proto_ts: Optional[Timestamp] = None
        event_nanos = 0
        timestamp_ms = 0
        write_history = online_config.write_feature_history
        compact_numeric_history = online_config.compact_numeric_history
        write_prepared_history = getattr(client, "write_prepared_history", None) if write_history else None

        for index, ((_entity_key, values, timestamp, _created), hash_key) in enumerate(
            zip(data, hash_keys)
        ):
            # Compare epoch parts before allocating a protobuf for the accepted row.
            if previous_timestamp is None or timestamp != previous_timestamp:
                seconds, nanos = _write_timestamp_parts(timestamp)
                previous_timestamp = timestamp
                previous_proto_ts = None
                event_nanos = seconds * 1_000_000_000 + nanos
                if write_history:
                    timestamp_ms = seconds * 1000 + nanos // 1_000_000

            # The latest-row map also fences earlier rows for this key in the batch.
            queued_timestamp = latest_timestamps.get(hash_key)
            queued_event_nanos = (
                queued_timestamp.seconds * 1_000_000_000 + queued_timestamp.nanos
                if queued_timestamp is not None
                else 0
            )
            stored_event_nanos = stored_nanos.get(hash_key)
            if (
                stored_event_nanos is not None
                and event_nanos <= stored_event_nanos
            ) or (
                queued_timestamp is not None and event_nanos <= queued_event_nanos
            ):
                skipped += 1
                if progress:
                    progress(1)
                continue
            # A Feast batch can contain many events for one entity. Only its
            # newest accepted row belongs in the latest-value hash; history
            # below retains every accepted timestamp.
            if previous_proto_ts is None:
                previous_proto_ts = Timestamp(seconds=seconds, nanos=nanos)
            latest_timestamps[hash_key] = previous_proto_ts

            if write_history:
                entity_key_hex = entity_key_hexes[index]
                history_prefix = self._history_key_from_hex(config, view_name, entity_key_hex, "")
                aggregate_prefix = None
                if write_prepared_history is None:
                    serialized_values = []
                    latest_serialized_values[hash_key] = (tuple(values), serialized_values)
                else:
                    latest_values[hash_key] = values
                for feature_name, value in values.items():
                    if write_prepared_history is None:
                        serialized_value = value.SerializeToString()
                        serialized_values.append(serialized_value)
                        point = {"timestamp_ms": timestamp_ms, "value": serialized_value}
                    else:
                        point = (timestamp_ms, value if type(value) is ValueProto else value.SerializeToString())
                    history_points[history_prefix + feature_name].append(point)
                    if compact_numeric_history:
                        continue
                    numeric_field = value.WhichOneof("val")
                    if numeric_field in ("int32_val", "int64_val"):
                        if aggregate_prefix is None:
                            aggregate_prefix = self._aggregate_key_from_hex(config, view_name, entity_key_hex, "")
                        numeric_value = str(getattr(value, numeric_field)).encode("ascii")
                        numeric_points[aggregate_prefix + feature_name].append(
                            (timestamp_ms, numeric_value) if write_prepared_history is not None
                            else {"timestamp_ms": timestamp_ms, "value": numeric_value}
                        )
            else:
                latest_values[hash_key] = values

            written += 1

        del entity_key_hexes, hash_keys
        if not defer_stored_dedup:
            stored_nanos.clear()
        prefetch_skipped = (
            prefetch_total - len(latest_timestamps) if prefetch_timestamps else 0
        )
        if prefetch_timestamps and not latest_timestamps:
            client.observe_timestamp_dedup(prefetch_total, prefetch_skipped)

        write_latest = getattr(client, "write_latest_projection", None)
        if (
            write_latest is not None
            and len(latest_values) > 1
            and not write_history
            and not online_config.track_keys_for_teardown
        ):
            feature_order = tuple(next(iter(latest_values.values())))
            if all(tuple(values) == feature_order for values in latest_values.values()):
                fields = [ts_field, *(_feature_field(view_name, name) for name in feature_order)]
                write_options = {}
                if (defer_stored_dedup and online_config.interleave_materialization
                        and getattr(client, "_interleaved_conditional_write_supported", False) is not False):
                    write_options["interleaved"] = True
                batch_skipped = write_latest(
                    fields, latest_timestamps, latest_values,
                    conditional=defer_stored_dedup, ttl_ms=ttl_ms,
                    **write_options,
                )
                if batch_skipped is not None:
                    if adaptive_dedup:
                        client.observe_timestamp_dedup(
                            prefetch_total if prefetch_timestamps else len(latest_timestamps),
                            prefetch_skipped + batch_skipped,
                        )
                    self._report_online_write(progress, view_name, len(data), written, skipped + batch_skipped)
                    return

        prepared_rows: List[Tuple[str, int, int, List[bytes]]] = []
        prepared_shape_bytes = 0
        row_layouts: List[Tuple[str, ...]] = []
        shared_fields: Optional[Tuple[str, ...]] = None
        shared_layout = True
        layouts: Dict[Tuple[str, ...], Tuple[str, ...]] = {}
        encoded_timestamp: Optional[Timestamp] = None
        timestamp_bytes = b""
        encoded_seconds = 0
        encoded_nanos = 0
        commands: List[Dict[str, Any]] = []
        prepared_history_latest = []
        generic_write = bool(history_points) or online_config.track_keys_for_teardown
        hash_kind = "hash_multi_set" if ttl_ms is None else "hash_multi_set_with_ttl"

        def hash_command(key, fields, values):
            command = {"kind": hash_kind, "key": key, "entries": list(zip(fields, values))}
            if ttl_ms is not None:
                command["ttl_ms"] = ttl_ms
            return command

        for hash_key, proto_ts in latest_timestamps.items():
            serialized_values = latest_serialized_values.get(hash_key)
            if proto_ts is not encoded_timestamp:
                timestamp_bytes = proto_ts.SerializeToString()
                encoded_timestamp = proto_ts
                if not generic_write:
                    encoded_seconds, encoded_nanos = proto_ts.seconds, proto_ts.nanos
            if serialized_values is None:
                row_values = latest_values[hash_key]
                feature_names = tuple(row_values)
                values = [value.SerializeToString() for value in row_values.values()]
            else:
                feature_names, values = serialized_values
            values.insert(0, timestamp_bytes)
            row_fields = layouts.get(feature_names)
            if row_fields is None:
                row_fields = (ts_field,) + tuple(
                    _feature_field(view_name, feature_name)
                    for feature_name in feature_names
                )
                layouts[feature_names] = row_fields
            if generic_write:
                if write_prepared_history is None:
                    commands.append(hash_command(hash_key, row_fields, values))
                else:
                    prepared_history_latest.append((hash_key, row_fields, values))
                continue
            prepared_rows.append(
                (hash_key, encoded_seconds, encoded_nanos, values)
            )
            row_layouts.append(row_fields)
            if shared_fields is None:
                shared_fields = row_fields
            elif row_fields != shared_fields:
                shared_layout = False
            if shared_layout:
                prepared_shape_bytes += 4 * len(hash_key) + 5 * len(values) + sum(map(len, values))
        latest_serialized_values.clear()
        latest_values.clear()
        if write_prepared_history is not None and generic_write:
            tracking = self._tracking_commands(config, view_name, latest_timestamps) if (
                online_config.track_keys_for_teardown and latest_timestamps
            ) else ()
            write_prepared_history(prepared_history_latest, (history_points, numeric_points), tracking, ttl_ms)
            self._report_online_write(progress, view_name, len(data), written, skipped)
            return
        for series in (history_points, numeric_points):
            for key, points in series.items():
                command: Dict[str, Any] = {
                    "kind": (
                        "feature_append_with_ttl"
                        if ttl_ms is not None
                        else "feature_append"
                    ),
                    "key": key,
                    "points": points,
                }
                if ttl_ms is not None:
                    command["ttl_ms"] = ttl_ms
                commands.append(command)
            series.clear()
        if online_config.track_keys_for_teardown and latest_timestamps:
            commands.extend(self._tracking_commands(config, view_name, latest_timestamps))

        if generic_write and commands:
            client.batch_write(commands)
        conditional_handled = generic_write
        if (
            defer_stored_dedup
            and shared_fields is not None
            and shared_layout
            and not commands
        ):
            request_upper_bound = (
                160
                + 4 * len(ts_field)
                + 5
                + 4 * sum(map(len, shared_fields))
                + 5 * len(shared_fields)
                + prepared_shape_bytes
                + 33 * len(prepared_rows)
            )
            conditional_write = client.batch_hash_timestamp_set
            if (
                online_config.interleave_materialization
                and getattr(client, "_interleaved_conditional_write_supported", None)
                is not False
            ):
                conditional_write = getattr(
                    client, "batch_hash_timestamp_set_interleaved", conditional_write
                )
            if ttl_ms is None:
                conditional_result = conditional_write(
                    list(shared_fields),
                    ts_field,
                    prepared_rows,
                    request_upper_bound,
                )
            else:
                conditional_result = conditional_write(
                    list(shared_fields),
                    ts_field,
                    prepared_rows,
                    request_upper_bound,
                    ttl_ms,
                )
            if conditional_result is not None:
                conditional_handled = True
                skipped += conditional_result[1]
                if adaptive_dedup:
                    client.observe_timestamp_dedup(
                        prefetch_total if prefetch_timestamps else len(prepared_rows),
                        prefetch_skipped + conditional_result[1],
                    )

        if not conditional_handled:
            if defer_stored_dedup and prepared_rows:
                unique_hash_keys = [row[0] for row in prepared_rows]
                self._read_stored_timestamps(client, unique_hash_keys, ts_field, stored_nanos)
                if stored_nanos:
                    retained_rows: List[Tuple[str, int, int, List[bytes]]] = []
                    retained_layouts: List[Tuple[str, ...]] = []
                    for row, layout in zip(prepared_rows, row_layouts):
                        hash_key, seconds, nanos, _values = row
                        event_nanos = seconds * 1_000_000_000 + nanos
                        stored_event_nanos = stored_nanos.get(hash_key)
                        if (
                            stored_event_nanos is not None
                            and event_nanos <= stored_event_nanos
                        ):
                            skipped += 1
                        else:
                            retained_rows.append(row)
                            retained_layouts.append(layout)
                    if shared_layout and len(retained_rows) != len(prepared_rows):
                        prepared_shape_bytes = sum(
                            4 * len(key) + 5 * len(values) + sum(map(len, values))
                            for key, _seconds, _nanos, values in retained_rows
                        )
                    prepared_rows = retained_rows
                    row_layouts = retained_layouts

            if shared_fields is not None and shared_layout and not commands:
                shared_rows = [
                    (hash_key, values)
                    for hash_key, _seconds, _nanos, values in prepared_rows
                ]
                request_upper_bound = (
                    128
                    + 4 * sum(map(len, shared_fields))
                    + 5 * len(shared_fields)
                    + prepared_shape_bytes
                    + 15 * len(prepared_rows)
                )
                if ttl_ms is None:
                    client.batch_hash_multi_set(
                        list(shared_fields), shared_rows, request_upper_bound
                    )
                else:
                    client.batch_hash_multi_set(
                        list(shared_fields), shared_rows, request_upper_bound, ttl_ms
                    )
            if (shared_fields is None or not shared_layout or commands) and (
                prepared_rows or commands
            ):
                client.batch_write(
                    [
                        hash_command(row[0], layout, row[3])
                        for row, layout in zip(prepared_rows, row_layouts)
                    ]
                    + commands
                )
        self._report_online_write(progress, view_name, len(data), written, skipped)

    @staticmethod
    def _report_online_write(progress, view_name, input_rows, written, skipped):
        if progress and written:
            progress(written)
        logger.debug(
            "temporalstore online_write_batch: view=%s rows=%d written=%d skipped_stale=%d",
            view_name,
            input_rows,
            written,
            skipped,
        )

    @staticmethod
    def _history_key_from_hex(
        config: RepoConfig,
        view_name: str,
        entity_key_hex: str,
        feature_name: str,
    ) -> str:
        return f"fh:{config.project}:{view_name}:{entity_key_hex}:{feature_name}"

    @classmethod
    def _history_key(
        cls,
        config: RepoConfig,
        view_name: str,
        entity_key: EntityKeyProto,
        feature_name: str,
    ) -> str:
        return cls._history_key_from_hex(
            config, view_name, cls._entity_key_hex(config, entity_key), feature_name
        )

    @staticmethod
    def _aggregate_key_from_hex(
        config: RepoConfig,
        view_name: str,
        entity_key_hex: str,
        feature_name: str,
    ) -> str:
        return f"fa:{config.project}:{view_name}:{entity_key_hex}:{feature_name}"

    @classmethod
    def _aggregate_key(
        cls,
        config: RepoConfig,
        view_name: str,
        entity_key: EntityKeyProto,
        feature_name: str,
    ) -> str:
        return cls._aggregate_key_from_hex(
            config, view_name, cls._entity_key_hex(config, entity_key), feature_name
        )

    def query_feature_aggregate(
        self,
        config: RepoConfig,
        table: FeatureView,
        entity_key: EntityKeyProto,
        feature_name: str,
        start_ms: int,
        end_ms: int,
        aggregator: str,
        count: Optional[int] = None,
    ) -> int:
        """Query a history window; numeric aggregates require scalar integer values."""
        return self.query_feature_aggregates(
            config,
            table,
            [(entity_key, feature_name, start_ms, end_ms, aggregator, count)],
        )[0]

    def query_feature_aggregates(
        self,
        config: RepoConfig,
        table: FeatureView,
        queries: Sequence[
            Tuple[EntityKeyProto, str, int, int, str, Optional[int]]
        ],
    ) -> List[int]:
        """Query many history windows through bounded ordered batches."""
        if not queries:
            return []
        response_indexes = None
        unique_prefix = 0
        feature_types: Dict[str, Any] = {}
        for feature in table.features:
            feature_types.setdefault(feature.name, feature.dtype)
        view_name = self._view_name(table, config)
        if type(queries) in (list, tuple) and len(queries) == 1:
            windows = [self._feature_aggregate_identity(config, feature_types, view_name, *queries[0])]
        else:
            windows = []
            command_indexes = {}
            entity_hex_by_id: Dict[int, _AggregateEntityKeyCacheEntry] = {}
            for position, query in enumerate(queries):
                identity = self._feature_aggregate_identity(
                    config, feature_types, view_name, *query, entity_hex_by_id=entity_hex_by_id,
                )
                command_index = command_indexes.get(identity)
                if command_index is None:
                    command_index = len(windows)
                    command_indexes[identity] = command_index
                    windows.append(identity)
                elif response_indexes is None:
                    if position > 256:
                        # The prefix is already in request order.
                        unique_prefix = position
                        response_indexes = []
                    else:
                        response_indexes = list(range(position))
                if response_indexes is not None:
                    response_indexes.append(command_index)

            command_indexes.clear()
            entity_hex_by_id.clear()
        client = self._get_client(config)
        batch_windows = (
            client.batch_feature_aggregate_windows
            if getattr(type(client), "batch_feature_aggregate_windows", None) is not None
            else None
        )
        if batch_windows is not None:
            unique_values = batch_windows(windows)
        else:
            documents = [
                {"kind": kind, "key": key, "start_ms": start_ms, "end_ms": end_ms,
                 "aggregator": aggregator, "count": count}
                for key, kind, start_ms, end_ms, aggregator, count in windows
            ]
            batch_aggregates = getattr(client, "batch_feature_aggregates", None)
            if batch_aggregates is not None and len(windows) > client.max_batch_commands:
                unique_values = batch_aggregates(documents)
            else:
                unique_values = []
                for answer in client.batch_execute(documents):
                    if answer.get("kind") != "aggregate":
                        raise ValueError("unexpected feature aggregate response")
                    unique_values.append(int(answer["value"]))
        if response_indexes is None:
            if len(unique_values) == len(windows):
                return unique_values
            response_indexes = range(len(windows))
        elif unique_prefix:
            response_indexes = chain(range(unique_prefix), response_indexes)
        return [unique_values[index] for index in response_indexes]

    def _feature_aggregate_identity(
        self,
        config: RepoConfig,
        feature_types: Dict[str, Any],
        view_name: str,
        entity_key: EntityKeyProto,
        feature_name: str,
        start_ms: int,
        end_ms: int,
        aggregator: str,
        count: Optional[int],
        *,
        entity_hex_by_id: Optional[Dict[int, _AggregateEntityKeyCacheEntry]] = None,
    ) -> Tuple[str, str, int, int, str, Optional[int]]:
        online_config = config.online_store
        assert isinstance(online_config, TemporalStoreCommandOnlineStoreConfig)
        if not online_config.write_feature_history:
            raise ValueError("write_feature_history must be enabled")
        if start_ms < 0 or end_ms < start_ms or (count is not None and count < 0):
            raise ValueError("invalid aggregate window or count")
        if feature_name not in feature_types:
            raise ValueError(f"unknown feature: {feature_name}")
        name = aggregator.lower()
        if name not in (
            "sum", "avg", "average", "min", "max", "first", "last", "count", "events"
        ):
            raise ValueError(f"unsupported aggregator: {aggregator}")
        if name not in ("count", "events") and feature_types[feature_name] not in (Int32, Int64):
            raise ValueError("numeric aggregates require an Int32 or Int64 feature")
        if name == "average":
            name = "avg"
        elif name == "events":
            name = "count"
        compact_numeric = (
            online_config.compact_numeric_history and name != "count"
        )
        use_history_key = compact_numeric or name == "count"
        kind = "feature_proto_agg_query" if compact_numeric else "feature_agg_query"
        cached_entity = entity_hex_by_id.get(id(entity_key)) if entity_hex_by_id is not None else None
        if cached_entity is None:
            entity_hex = self._entity_key_hex(config, entity_key)
            if entity_hex_by_id is not None:
                # Keep the key alive so a lazily produced query cannot reuse its id.
                entity_hex_by_id[id(entity_key)] = (entity_key, entity_hex)
        else:
            entity_hex = cached_entity[1]
            if (
                len(cached_entity) == 5
                and cached_entity[2] == feature_name
                and cached_entity[3] == use_history_key
            ):
                return cached_entity[4], kind, start_ms, end_ms, name, count
        key = (
            self._history_key_from_hex(config, view_name, entity_hex, feature_name)
            if use_history_key
            else self._aggregate_key_from_hex(config, view_name, entity_hex, feature_name)
        )
        if cached_entity is not None and entity_hex_by_id is not None:
            # Keep one storage key per reused entity, without growing with its windows.
            entity_hex_by_id[id(entity_key)] = (entity_key, entity_hex, feature_name, use_history_key, key)
        return key, kind, start_ms, end_ms, name, count

    @staticmethod
    def _teardown_set_key(config: RepoConfig, view_name: str) -> str:
        return f"fkeys:{config.project}:{view_name}"

    @staticmethod
    def _latest_teardown_prefix(config: RepoConfig, view_name: str) -> str:
        return f"fkeys-latest:{config.project}:{view_name}:"

    def _tracking_commands(self, config, view_name, tracked_keys):
        unique_keys = tracked_keys if type(tracked_keys) is dict else dict.fromkeys(tracked_keys)
        shard_key = self._teardown_shard_key
        use_default_sharding = (
            getattr(shard_key, "__func__", None)
            is getattr(TemporalStoreCommandOnlineStore._teardown_shard_key, "__func__", None)
            and getattr(shard_key, "__func__", None) is not None
        )
        latest_only = (
            use_default_sharding
            and config.online_store.split_latest_teardown_tracking
            and not config.online_store.write_feature_history
        )
        if latest_only:
            prefix = self._latest_teardown_prefix(config, view_name)
            shard_mask = _LATEST_TEARDOWN_TRACKING_SHARDS - 1
        else:
            prefix = f"{self._teardown_set_key(config, view_name)}:" if use_default_sharding else ""
            shard_mask = _TEARDOWN_TRACKING_SHARDS - 1
        if not config.online_store.batch_teardown_tracking:
            for key in unique_keys:
                member = key.encode("utf-8")
                set_key = (f"{prefix}{self._teardown_shard(member) & shard_mask:03x}" if use_default_sharding
                           else shard_key(config, view_name, key))
                yield {"kind": "set_add", "key": set_key, "member": member}
            return

        members_by_shard: Dict[Union[int, str], Union[bytes, List[bytes]]] = {}
        for key in unique_keys:
            member = key.encode("utf-8")
            shard = (self._teardown_shard(member) & shard_mask if use_default_sharding
                     else shard_key(config, view_name, key))
            members = members_by_shard.get(shard)
            if type(members) is list:
                members.append(member)
            elif members is None:
                members_by_shard[shard] = member
            else:
                members_by_shard[shard] = [members, member]
        for shard, members in members_by_shard.items():
            key = f"{prefix}{shard:03x}" if use_default_sharding else shard
            if type(members) is bytes:
                yield {"kind": "set_add", "key": key, "member": members}
                continue
            count = len(members)
            # Bound the combined command even when entity or view names are large.
            available = config.online_store.max_batch_request_bytes - 128 - 12 * len(key)
            member_budget = 2 * max(map(len, members)) + 8
            limit = max(1, min(_MAX_TRACKING_MEMBERS, available // member_budget))
            if count <= limit:
                yield {"kind": "set_add_many", "key": key, "members": members}
                continue
            for start in range(0, count, limit):
                if limit == 1 or start + 1 == count:
                    yield {"kind": "set_add", "key": key, "member": members[start]}
                else:
                    yield {"kind": "set_add_many", "key": key, "members": members[start : start + limit]}

    @staticmethod
    def _teardown_shard(member: bytes) -> int:
        return zlib.crc32(member) & (_TEARDOWN_TRACKING_SHARDS - 1)

    @classmethod
    def _teardown_shard_key(
        cls, config: RepoConfig, view_name: str, row_key: str
    ) -> str:
        shard = cls._teardown_shard(row_key.encode("utf-8"))
        return f"{cls._teardown_set_key(config, view_name)}:{shard:03x}"

    @classmethod
    def _teardown_shard_keys(
        cls, config: RepoConfig, view_name: str
    ) -> List[str]:
        return list(cls._iter_teardown_shard_keys(config, view_name))

    @classmethod
    def _iter_teardown_shard_keys(cls, config, view_name):
        prefix = cls._teardown_set_key(config, view_name)
        return (f"{prefix}:{shard:03x}" for shard in range(_TEARDOWN_TRACKING_SHARDS))

    # -- reads ---------------------------------------------------------------

    @staticmethod
    def _decode_online_response(
        raw_values: Sequence[Any],
        fields: Sequence[str],
        feature_names: Sequence[str],
        binary: bool = False,
        timestamp_cache: Optional[Dict[bytes, datetime]] = None,
    ) -> Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]:
        if not raw_values or (
            raw_values[-1] is None and raw_values.count(None) == len(raw_values)
        ):
            return None, None
        # HashMultiGet answers positionally, one slot per requested field,
        # with null for a field the hash does not hold. A short answer would
        # shift every value onto the wrong feature, so pad rather than zip
        # a ragged pair.
        if len(raw_values) < len(fields):
            raw_values = list(raw_values) + [None] * (len(fields) - len(raw_values))

        decoded = raw_values if binary else [
            value if value is None or type(value) is bytes else decode_bytes(value)
            for value in raw_values
        ]
        ts_bytes = decoded[-1]
        event_timestamp: Optional[datetime] = None
        if ts_bytes:
            if timestamp_cache is not None and type(ts_bytes) is bytes:
                event_timestamp = timestamp_cache.get(ts_bytes)
            if event_timestamp is None:
                event_timestamp = Timestamp.FromString(ts_bytes).ToDatetime()
                if timestamp_cache is not None and type(ts_bytes) is bytes and len(timestamp_cache) < 64:
                    timestamp_cache[ts_bytes] = event_timestamp

        if event_timestamp is None and not any(decoded):
            return None, None

        row = {
            feature_name: ValueProto.FromString(value_bytes) if value_bytes else ValueProto()
            for feature_name, value_bytes in zip(feature_names, decoded)
        }

        return event_timestamp, row

    @staticmethod
    def _copy_online_row(row: Dict[str, ValueProto]) -> Dict[str, ValueProto]:
        copied: Dict[str, ValueProto] = {}
        for feature_name, value in row.items():
            copied_value = ValueProto()
            copied_value.CopyFrom(value)
            copied[feature_name] = copied_value
        return copied

    def online_read(
        self,
        config: RepoConfig,
        table: FeatureView,
        entity_keys: List[EntityKeyProto],
        requested_features: Optional[List[str]] = None,
    ) -> List[Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]]:
        if not entity_keys:
            return []
        client = self._get_client(config)
        keys, fields, names, indices = self._prepare_online_read(config, table, entity_keys, requested_features)
        if (
            getattr(client, "_projection_rows_type", None) is _BinaryProjectionRows
            and getattr(client.batch_hash_multi_get, "__func__", None)
            is TemporalStoreClient.batch_hash_multi_get
        ):
            project = getattr(client, "_iter_online_projection", client.iter_hash_multi_get)
            rows = project(keys, fields)
            return self._decode_online_rows(rows, fields, names, indices, binary=True)
        return self._decode_online_rows(client.batch_hash_multi_get(keys, fields), fields, names, indices)

    def _prepare_online_read(self, config: RepoConfig, table: FeatureView,
                             entity_keys: List[EntityKeyProto], requested_features: Optional[List[str]]):
        view_name = self._view_name(table, config)

        requested = requested_features or (feature.name for feature in table.features)
        # The result is a dictionary, so repeated names cannot add another
        # value. Collapse them before issuing the projection.
        feature_names = list(dict.fromkeys(requested))
        projection = ()
        if _cacheable_view_projection(view_name, feature_names):
            projection, _ = _cached_view_projection(view_name, tuple(feature_names))
        if len(projection) == len(feature_names) + 1:
            fields = list(projection)
        else:
            # Retain both positions if a feature collides with the timestamp field.
            fields = [_feature_field(view_name, name) for name in feature_names] + [_ts_field(view_name)]
        if len(entity_keys) == 1:
            return [self._entity_hash_key(config, entity_keys[0])], fields, feature_names, range(1)
        keys, indices = self._plan_hash_reads(entity_keys, self._entity_hash_key, config)
        return keys, fields, feature_names, indices if indices is not None else range(len(entity_keys))

    @staticmethod
    def _plan_hash_reads(entity_keys, encode, config, project=None):
        if not entity_keys:
            return [], None
        entities = iter(entity_keys)
        previous = next(entities)
        first_key = encode(config, previous) if project is None else encode(config, project, previous)
        unique_keys = [first_key]
        response_indexes = None
        unique_prefix = 0
        if len(entity_keys) > 1:
            index_by_key = {first_key: 0}
            index = 0
            for position, entity_key in enumerate(entities, start=1):
                if entity_key is not previous:
                    previous = entity_key
                    key = encode(config, entity_key) if project is None else encode(config, project, entity_key)
                    index = index_by_key.get(key)
                    if index is None:
                        index = len(unique_keys)
                        index_by_key[key] = index
                        unique_keys.append(key)
                        if response_indexes is not None:
                            response_indexes.append(index)
                        continue
                if response_indexes is None:
                    # Positions before the first duplicate map to themselves.
                    if position > 256:
                        unique_prefix = position
                        response_indexes = []
                    else:
                        response_indexes = list(range(position))
                response_indexes.append(index)
            index_by_key.clear()

        if unique_prefix:
            return unique_keys, chain(range(unique_prefix), response_indexes)
        return unique_keys, response_indexes

    def _decode_online_batch(self, responses, fields, feature_names, *, consume=False, binary=False):
        # Storage commands are already coalesced by entity key. Decode on that same
        # unique cardinality instead of reparsing every protobuf for every repeated
        # requested position.
        binary = binary or type(responses) is _BinaryProjectionRows
        # Shard grouping can interleave rows from several materialization timestamps.
        # Share immutable datetimes within this batch and keep feature messages distinct.
        timestamp_cache: Dict[bytes, datetime] = {}
        if consume:
            # The native async client returns a fresh list. Release wire cells as rows are decoded.
            decoded_rows = []
            for index, response in enumerate(responses):
                decoded_rows.append(
                    self._decode_online_response(response, fields, feature_names, binary, timestamp_cache)
                )
                responses[index] = None
        else:
            decoded_rows = [
                self._decode_online_response(response, fields, feature_names, binary, timestamp_cache)
                for response in responses
            ]
        return decoded_rows

    def _decode_online_rows(self, responses, fields, feature_names, response_indices, *, consume=False, binary=False):
        decoded = self._decode_online_batch(responses, fields, feature_names, consume=consume, binary=binary)
        return self._restore_online_row_order(decoded, response_indices)

    def _restore_online_row_order(self, decoded_rows, response_indices):
        if isinstance(response_indices, range) and len(response_indices) == len(decoded_rows):
            return decoded_rows
        returned = bytearray(len(decoded_rows))
        results: List[Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]] = []
        for response_index in response_indices:
            decoded = decoded_rows[response_index]
            event_timestamp, row = decoded
            if row is None:
                results.append((None, None))
            elif not returned[response_index]:
                returned[response_index] = 1
                results.append(decoded)
            else:
                # Feast callers may mutate returned protobufs. Repeated positions
                # therefore share parsing work, not mutable message instances.
                results.append((event_timestamp, self._copy_online_row(row)))
        return results

    def _read_entity_plan(self, config, table, join_key_values, entity_name_to_join_key_map):
        if (
            config.entity_key_serialization_version == 3
            and len(table.entities) == 1
            and len(entity_name_to_join_key_map) == 1
            and not table.projection.join_key_map
        ):
            join_key = entity_name_to_join_key_map.get(table.entities[0])
            values = join_key_values.get(join_key)
            prefix = _single_entity_prefix(join_key) if join_key and values else None
            if prefix is not None:
                indexes = {}
                for index, value in enumerate(values):
                    if value.WhichOneof("val") != "int64_val":
                        break
                    number = value.int64_val
                    destinations = indexes.get(number)
                    if destinations is None:
                        indexes[number] = [index]
                    else:
                        destinations.append(index)
                else:
                    # Match Feast's numeric sort and keep duplicate destinations.
                    ordered = sorted(indexes)
                    suffix = ":" + config.project
                    pack = _INT64_ENTITY_VALUE.pack
                    return (
                        [prefix + pack(number).hex() + suffix for number in ordered],
                        tuple(indexes[number] for number in ordered),
                        len(values),
                    )
        entities, row_indexes, output_len = utils._get_unique_entities(
            table, join_key_values, entity_name_to_join_key_map
        )
        return (
            [self._entity_hash_key(config, key) for key in utils._get_entity_key_protos(entities)],
            row_indexes,
            output_len,
        )

    def _grouped_read_plans(
        self,
        config: RepoConfig,
        grouped_refs: List[Any],
        join_key_values: Dict[str, Any],
        entity_name_to_join_key_map: Dict[str, str],
    ) -> Iterable[Tuple[Any, ...]]:
        if not grouped_refs:
            return
        if len(grouped_refs) == 1:
            table, requested_features = grouped_refs[0]
            feature_names = list(requested_features)
            hash_keys, row_indexes, output_len = self._read_entity_plan(
                config, table, join_key_values, entity_name_to_join_key_map
            )
            projection, positions = _view_projection(
                self._view_name(table, config), tuple(feature_names)
            )
            specs = [(table, feature_names, row_indexes, output_len)]
            yield hash_keys, list(projection), specs, [(feature_names, list(positions))]
            return
        groups: Dict[Tuple[str, ...], List[Tuple[Any, ...]]] = {}
        first_identity = None
        canonical_orders: Optional[Dict[frozenset, Tuple[str, ...]]] = None
        entity_plans: Dict[Any, Tuple[Any, ...]] = {}
        for table, requested_features in grouped_refs:
            entity_layout = (
                tuple(table.entities),
                tuple(sorted(table.projection.join_key_map.items())),
            )
            plan = entity_plans.get(entity_layout)
            if plan is None:
                hash_keys, row_indexes, output_len = self._read_entity_plan(
                    config, table, join_key_values, entity_name_to_join_key_map
                )
                identity = tuple(hash_keys)
                del hash_keys
                # A shared key set can arrive in a different order for another
                # view. Align its output positions to the first wire order.
                if first_identity is None:
                    first_identity = identity
                else:
                    # Only a second distinct layout can need order reconciliation.
                    if canonical_orders is None:
                        canonical_orders = {}
                        first_set = frozenset(first_identity)
                        if len(first_set) == len(first_identity):
                            canonical_orders[first_set] = first_identity
                        del first_set
                    key_set = frozenset(identity)
                    if len(key_set) == len(identity):
                        canonical = canonical_orders.setdefault(key_set, identity)
                        if canonical != identity:
                            indexes_by_key = dict(zip(identity, row_indexes))
                            row_indexes = [indexes_by_key[key] for key in canonical]
                            del indexes_by_key
                            identity = canonical
                plan = (row_indexes, output_len, identity)
                entity_plans[entity_layout] = plan
            row_indexes, output_len, identity = plan
            groups.setdefault(identity, []).append(
                (
                    table,
                    list(requested_features),
                    row_indexes,
                    output_len,
                )
            )

        for identity, specs in groups.items():
            hash_keys = list(identity)
            views = [
                (self._view_name(table, config), features)
                for table, features, _, _ in specs
            ]
            cached = self._last_group_projection
            signature = tuple((name, tuple(features)) for name, features in views) if len(views) <= 8 else None
            if signature is not None and cached is not None and signature == cached[0]:
                projection = list(cached[1])
                positions = [list(layout) for layout in cached[2]]
            else:
                projection, positions = _group_projection(views)
                # Keep only the most recent bounded layout. Keys and destinations belong
                # to this request, and callers may mutate the returned lists.
                if signature is not None and all(_cacheable_view_projection(*view) for view in views):
                    self._last_group_projection = (
                        signature, tuple(projection), tuple(map(tuple, positions)),
                    )
            layouts = [(spec[1], layout) for spec, layout in zip(specs, positions)]
            yield hash_keys, projection, specs, layouts

    @staticmethod
    def _populate_grouped_response(rows, specs, layouts, response, full_names, include_versions):
        for spec, layout in zip(specs, layouts):
            table, _requested_features, row_indexes, output_len = spec
            feature_names, positions = layout
            populate_projected_response(rows, positions, feature_names, row_indexes, response,
                full_names, table, output_len, include_versions)

    def _read_features_per_fv(
        self, config: RepoConfig, grouped_refs: List[Any], join_key_values: Dict[str, Any],
        entity_name_to_join_key_map: Dict[str, str], online_features_response: Any,
        full_feature_names: bool, include_feature_view_version_metadata: bool,
    ) -> None:
        """Read feature views sharing an entity set in one compact projection."""
        if not grouped_refs:
            return
        client = self._get_client(config)
        project = (
            getattr(client, "_iter_online_projection", None)
            if self._populate_grouped_response is TemporalStoreCommandOnlineStore._populate_grouped_response
            and getattr(client.batch_hash_multi_get, "__func__", None) is TemporalStoreClient.batch_hash_multi_get
            else None
        )
        for keys, fields, specs, layouts in self._grouped_read_plans(
            config, grouped_refs, join_key_values, entity_name_to_join_key_map,
        ):
            if self._can_stream_provider_projection(client, keys, fields):
                populate_streamed_projections(
                    (project or client.iter_hash_multi_get)(keys, fields), specs, layouts,
                    online_features_response, full_feature_names, include_feature_view_version_metadata,
                )
                continue
            rows = (_BinaryProjectionRows(project(keys, fields)) if project is not None
                    else client.batch_hash_multi_get(keys, fields))
            self._populate_grouped_response(rows, specs, layouts, online_features_response,
                full_feature_names, include_feature_view_version_metadata)
            del rows

    @staticmethod
    def _projection_spans_batches(client, keys, fields, *, async_read=False):
        if async_read:
            plan = getattr(type(client), "async_projection_spans_batches", None)
            if plan is not None:
                return plan(client, keys, fields)
        plan = getattr(type(client), "projection_spans_batches", None)
        return plan(client, keys, fields) if plan is not None else len(keys) > client.max_batch_commands

    def _can_stream_provider_projection(self, client, keys, fields, *, async_read=False):
        return (
            self._populate_grouped_response is TemporalStoreCommandOnlineStore._populate_grouped_response
            and getattr(client, "_projection_rows_type", None) is _BinaryProjectionRows
            and getattr(client.batch_hash_multi_get, "__func__", None)
            is TemporalStoreClient.batch_hash_multi_get
            and self._projection_spans_batches(client, keys, fields, async_read=async_read)
        )

    @staticmethod
    async def _stream_provider_projection_async(batches, specs, layouts, response, full_names, include_versions):
        import asyncio
        from contextlib import aclosing

        with streamed_projection_columns(specs, layouts, response, full_names, include_versions) as append:
            async with aclosing(batches):
                features_per_row = sum(len(names) for names, _ in layouts)
                async for rows in batches:
                    if not TemporalStoreCommandOnlineStore._read_response_needs_worker(
                        rows, len(rows) * features_per_row,
                    ):
                        append(rows)
                        del rows
                        continue
                    # Only the CPU-side append touches the response. Let it leave the
                    # protobuf before rolling back, even under repeated cancellation.
                    fill = asyncio.create_task(asyncio.to_thread(append, rows))
                    try:
                        await asyncio.shield(fill)
                    except asyncio.CancelledError:
                        while not fill.done():
                            try:
                                await asyncio.shield(fill)
                            except asyncio.CancelledError:
                                continue
                            except Exception:
                                break
                        if not fill.cancelled():
                            fill.exception()
                        raise
                    del rows

    @staticmethod
    async def _read_hash_rows_async(client, keys, fields):
        method = getattr(client, "batch_hash_multi_get_async", None)
        if method is not None:
            return await method(keys, fields)
        import asyncio
        return await asyncio.to_thread(client.batch_hash_multi_get, keys, fields)

    @staticmethod
    def _read_response_needs_worker(rows, output_cells):
        if output_cells > 256:
            return True
        remaining = 256 * 1024
        for row in rows:
            for value in row:
                if value is not None:
                    remaining -= len(value)
                    if remaining < 0:
                        return True
        return False

    async def _populate_grouped_response_async(self, rows, specs, layouts, response, full_names, include_versions):
        cells = sum(spec[3] * len(layout[0]) for spec, layout in zip(specs, layouts))
        if self._read_response_needs_worker(rows, cells):
            import asyncio
            await asyncio.to_thread(self._populate_grouped_response,
                rows, specs, layouts, response, full_names, include_versions)
        else:
            self._populate_grouped_response(rows, specs, layouts, response, full_names, include_versions)

    async def _read_features_per_fv_async(
        self,
        config: RepoConfig,
        grouped_refs: List[Any],
        join_key_values: Dict[str, Any],
        entity_name_to_join_key_map: Dict[str, str],
        online_features_response: Any,
        full_feature_names: bool,
        include_feature_view_version_metadata: bool,
    ) -> None:
        import asyncio

        method = self._read_features_per_fv
        if getattr(method, "__func__", None) is not TemporalStoreCommandOnlineStore._read_features_per_fv:
            await asyncio.to_thread(method, config, grouped_refs, join_key_values,
                entity_name_to_join_key_map, online_features_response, full_feature_names,
                include_feature_view_version_metadata)
            return
        if not grouped_refs:
            return
        client = self._get_client(config)
        for keys, fields, specs, layouts in self._grouped_read_plans(
            config, grouped_refs, join_key_values, entity_name_to_join_key_map,
        ):
            if (
                getattr(client, "supports_async_projection_stream", False)
                and self._can_stream_provider_projection(client, keys, fields, async_read=True)
                and getattr(self._populate_grouped_response_async, "__func__", None)
                is TemporalStoreCommandOnlineStore._populate_grouped_response_async
            ):
                project_batches = getattr(
                    client, "_iter_online_projection_batches_async", client.iter_projection_batches_async,
                )
                await self._stream_provider_projection_async(
                    project_batches(keys, fields), specs, layouts,
                    online_features_response, full_feature_names, include_feature_view_version_metadata,
                )
                continue
            project = (
                getattr(client, "_batch_online_projection_async", None)
                if self._populate_grouped_response is TemporalStoreCommandOnlineStore._populate_grouped_response
                and getattr(self._populate_grouped_response_async, "__func__", None)
                is TemporalStoreCommandOnlineStore._populate_grouped_response_async
                and getattr(client.batch_hash_multi_get, "__func__", None)
                is TemporalStoreClient.batch_hash_multi_get
                and not self._projection_spans_batches(client, keys, fields)
                else None
            )
            rows = await (project(keys, fields) if project is not None
                          else self._read_hash_rows_async(client, keys, fields))
            await self._populate_grouped_response_async(rows, specs, layouts, online_features_response,
                full_feature_names, include_feature_view_version_metadata)
            # A later projection may return another large wire reply.
            del rows

    # -- lifecycle -----------------------------------------------------------

    def update(
        self,
        config: RepoConfig,
        tables_to_delete: Sequence[FeatureView],
        tables_to_keep: Sequence[FeatureView],
        entities_to_delete: Sequence[Entity],
        entities_to_keep: Sequence[Entity],
        partial: bool,
    ) -> None:
        # Nothing to create: TemporalStore is schemaless at the command surface,
        # so a new feature view needs no table and no migration. Views being
        # removed are swept through the same path as `teardown`.
        if tables_to_delete:
            self._delete_views(config, tables_to_delete)

    def teardown(
        self,
        config: RepoConfig,
        tables: Sequence[FeatureView],
        entities: Sequence[Entity],
    ) -> None:
        self._delete_views(config, tables)

    def _delete_views(
        self, config: RepoConfig, tables: Sequence[FeatureView]
    ) -> None:
        online_config = config.online_store
        assert isinstance(online_config, TemporalStoreCommandOnlineStoreConfig)
        if not tables:
            return
        if not online_config.track_keys_for_teardown:
            # Said out loud rather than returning quietly. TemporalStore's
            # command surface has no key-space scan, so without the tracking set
            # there is no way to enumerate what was written, and a caller who
            # believes teardown emptied the store would be wrong.
            logger.warning(
                "temporalstore: cannot enumerate keys for %d feature view(s) because "
                "track_keys_for_teardown is off and the command surface has no "
                "key-space scan; rows remain until their key_ttl_seconds expiry. "
                "Set track_keys_for_teardown=true to make teardown exact.",
                len(tables),
            )
            return

        client = self._get_client(config)
        batch_size = max(1, int(online_config.teardown_batch_size))
        for table in tables:
            view_name = self._view_name(table, config)
            legacy_set_key = self._teardown_set_key(config, view_name)
            shard_keys = self._iter_teardown_shard_keys(config, view_name)
            latest_prefix = self._latest_teardown_prefix(config, view_name)
            latest_set_keys = (f"{latest_prefix}{shard:03x}" for shard in range(_LATEST_TEARDOWN_TRACKING_SHARDS))
            # DELETE THIS VIEW'S FIELDS, NOT THE WHOLE ROW. The layout is one
            # hash per (project, entity key), SHARED BY EVERY FEATURE VIEW in
            # the project -- the view appears only in the FIELD names. So a
            # `CommonDelete` on the row removed every other view's features for
            # that entity too, and the caller asked for one view to be torn
            # down.
            #
            # This is Feast's own issue #2150, and its universal suite has a
            # test for exactly it -- `test_online_store_cleanup`, which
            # registers two views over a shared `driver` entity, deletes one,
            # and requires the other's features to survive. That test is gated
            # `@pytest.mark.universal_online_stores(only=["redis"])`, so it
            # never ran against this store and the defect was not caught by it.
            #
            # The fields are derivable rather than discovered: a write puts
            # `"{view}:{feature}"` for each feature plus one `"_ts:{view}"`, so
            # the view's own schema names them. It costs F+1 `HashDelete`
            # commands per row instead of one `CommonDelete`, which is the
            # price of not destroying a neighbour's data.
            fields = [
                _feature_field(view_name, feature.name) for feature in table.features
            ] + [_ts_field(view_name)]
            history_features = [
                (feature.name, feature.dtype in (Int32, Int64))
                for feature in table.features
            ]
            project_suffix = f":{config.project}"
            active_set_keys = []
            pending_deletes: List[Dict[str, Any]] = []
            deleted = 0
            row_entries = 0
            field_delete_round_trips = 0

            def iter_member_deletes(members: Sequence[Any], delete_history: bool):
                nonlocal row_entries
                for member in members:
                    raw = decode_bytes(member)
                    if raw is None:
                        continue
                    row_key = raw.decode("utf-8")
                    if not row_key.endswith(project_suffix):
                        raise ValueError("tracked entity key has a different project suffix")
                    row_entries += 1
                    for field in fields:
                        yield {"kind": "hash_delete", "key": row_key, "field": field}
                    if not delete_history:
                        continue
                    entity_key_hex = row_key[: -len(project_suffix)]
                    for feature_name, numeric in history_features:
                        yield {
                            "kind": "feature_delete",
                            "key": self._history_key_from_hex(
                                config, view_name, entity_key_hex, feature_name
                            ),
                        }
                        if numeric:
                            yield {
                                "kind": "feature_delete",
                                "key": self._aggregate_key_from_hex(
                                    config, view_name, entity_key_hex, feature_name
                                ),
                            }

            # Small first pages keep empty and lightly populated tracking sets
            # cheap to enumerate. Larger continuation pages bound the response
            # and avoid materializing an entire set or all row keys at once.
            page_size = min(batch_size, 256)
            first_page_size = min(page_size, 16)
            scan_queue = ((key, b"") for key in chain((legacy_set_key,), shard_keys, latest_set_keys))
            tracking_read_round_trips = 0
            scan_limit = first_page_size
            while True:
                next_queue = []
                read_batch_size = min(
                    client.max_batch_commands, max(1, 4096 // scan_limit)
                )
                while scan_batch := list(islice(scan_queue, read_batch_size)):
                    answers = client.batch_execute(
                        [
                            {"kind": "set_scan", "key": key, "after": after, "limit": scan_limit}
                            for key, after in scan_batch
                        ]
                    )
                    tracking_read_round_trips += 1
                    for (set_key, after), answer in zip(scan_batch, answers):
                        members = answer.get("members") or []
                        if len(members) > scan_limit:
                            raise ValueError("set scan exceeded its requested page size")
                        if not members:
                            continue
                        last = decode_bytes(members[-1])
                        if not last or (after and last <= after):
                            raise ValueError("set scan did not advance its cursor")
                        if not after:
                            active_set_keys.append(set_key)
                        page_deletes = iter_member_deletes(members, not set_key.startswith(latest_prefix))
                        pending_deletes.extend(islice(page_deletes, batch_size - len(pending_deletes)))
                        while len(pending_deletes) == batch_size:
                            client.batch_write(pending_deletes)
                            deleted += batch_size
                            field_delete_round_trips += 1
                            pending_deletes.clear()
                            pending_deletes.extend(islice(page_deletes, batch_size))
                        if len(members) == scan_limit:
                            next_queue.append((set_key, last))
                if not next_queue:
                    break
                scan_queue = iter(next_queue)
                scan_limit = page_size

            if pending_deletes:
                client.batch_write(pending_deletes)
                deleted += len(pending_deletes)
                field_delete_round_trips += 1
                pending_deletes.clear()

            # Tracking sets are dropped LAST, only after every row they named
            # has lost this view's fields. If a chunk fails partway, remaining
            # sets still name their rows and a re-run finishes the cleanup.
            tracking_deletes = [
                {"kind": "common_delete", "key": set_key}
                for set_key in active_set_keys
            ]
            tracking_delete_round_trips = 0
            for start in range(0, len(tracking_deletes), batch_size):
                client.batch_write(tracking_deletes[start : start + batch_size])
                tracking_delete_round_trips += 1
            logger.info(
                "temporalstore: tore down view=%s row_entries=%d fields=%d in %d round "
                "trip(s) of at most %d",
                view_name,
                row_entries,
                deleted,
                field_delete_round_trips
                + tracking_read_round_trips
                + tracking_delete_round_trips,
                batch_size,
            )

    # -- the async serving path -----------------------------------------------
    #
    # WITHOUT THESE TWO, FEAST'S ASYNC SERVING DOES NOT WORK AT ALL. The base
    # class's `online_read_async` and `online_write_batch_async` raise
    # `NotImplementedError`, and `FeatureStore.get_online_features_async` calls
    # straight into them, so a store that implements only the four abstract
    # methods serves synchronously and fails outright on the async endpoint --
    # which is the one a serving deployment under concurrency reaches for.
    #
    # Reads share planning/decoding with the blocking path and use loop-owned
    # HTTP pools. Writes, customized blocking hooks, and legacy read routes
    # retain the worker path.

    # -- what this store TELLS Feast it can do ---------------------------------
    #
    # THIS PROPERTY IS LOAD-BEARING, AND ITS ABSENCE MADE THE TWO METHODS BELOW
    # DEAD CODE.
    #
    # `OnlineStore.async_supported` returns a bare `SupportedAsyncMethods()`,
    # whose `read` and `write` both default to False, and Feast GATES on it:
    # `feature_server` tests `store._get_provider().async_supported.online.read`
    # before taking the async read path and `.online.write` before the async
    # write path, reaching this store through
    # `PassthroughProvider.async_supported`. So a store that implements the async
    # methods without advertising them is never asked for them -- the two
    # implementations below, and the two tests covering them, were complete,
    # correct and unreachable. Declaring this is the whole fix.
    #
    # `test_the_advertisement_matches_what_the_class_implements` keeps the two
    # from drifting apart again IN EITHER DIRECTION: advertising support that is
    # not implemented sends Feast into a raising base method, and implementing
    # support that is not advertised is the inert state this property ends.
    @property
    def async_supported(self) -> SupportedAsyncMethods:
        return SupportedAsyncMethods(read=True, write=True)

    async def online_read_async(
        self,
        config: RepoConfig,
        table: FeatureView,
        entity_keys: List[EntityKeyProto],
        requested_features: Optional[List[str]] = None,
    ) -> List[Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]]:
        import asyncio

        method = self.online_read
        if getattr(method, "__func__", None) is not TemporalStoreCommandOnlineStore.online_read:
            return await asyncio.to_thread(method, config, table, entity_keys, requested_features)
        if not entity_keys:
            return []
        client = self._get_client(config)
        keys, fields, names, indices = self._prepare_online_read(config, table, entity_keys, requested_features)
        decode_batches = getattr(type(client), "_decode_online_projection_async", None)
        if decode_batches is None:
            decode_batches = getattr(type(client), "decode_hash_multi_get_async", None)
        if decode_batches is not None and (
            (getattr(type(client), "streams_large_async_projections", False) and len(keys) * len(fields) > 256)
            or self._projection_spans_batches(client, keys, fields, async_read=True)
        ):
            decoded = await decode_batches(
                client, keys, fields, lambda rows: self._decode_online_batch(rows, fields, names, binary=True),
            )
            if decoded is not None:
                if isinstance(indices, range) and len(indices) == len(decoded):
                    return decoded
                return await asyncio.to_thread(self._restore_online_row_order, decoded, indices)
        rows = await self._read_hash_rows_async(client, keys, fields)
        if self._read_response_needs_worker(rows, len(entity_keys) * len(names)):
            consume = (
                len(rows) > 2048 and type(rows) is _BinaryProjectionRows
                and type(client) is TemporalStoreClient
                and getattr(client.batch_hash_multi_get_async, "__func__", None)
                is TemporalStoreClient.batch_hash_multi_get_async
                and getattr(client.batch_hash_multi_get, "__func__", None)
                is TemporalStoreClient.batch_hash_multi_get
            )
            if consume:
                return await asyncio.to_thread(
                    self._decode_online_rows, rows, fields, names, indices, consume=True
                )
            return await asyncio.to_thread(self._decode_online_rows, rows, fields, names, indices)
        return self._decode_online_rows(rows, fields, names, indices)

    async def online_write_batch_async(
        self,
        config: RepoConfig,
        table: FeatureView,
        data: List[
            Tuple[EntityKeyProto, Dict[str, ValueProto], datetime, Optional[datetime]]
        ],
        progress: Optional[Callable[[int], Any]],
    ) -> None:
        import asyncio

        method = self.online_write_batch
        if not data and getattr(method, "__func__", None) is TemporalStoreCommandOnlineStore.online_write_batch:
            return
        return await asyncio.to_thread(method, config, table, data, progress)

    # -- precomputed feature-service rows ------------------------------------

    @staticmethod
    def _precomputed_field(feature_service_name: str) -> str:
        return _feature_field(
            f"__precomputed__{feature_service_name}", "vector"
        )

    @classmethod
    def _precomputed_hash_key(
        cls, config: RepoConfig, project: str, entity_key: EntityKeyProto
    ) -> str:
        return f"{cls._entity_key_hex(config, entity_key)}:{project}"

    def write_precomputed_vector(
        self,
        config: RepoConfig,
        feature_service_name: str,
        project: str,
        entity_key: EntityKeyProto,
        vector_bytes: bytes,
    ) -> None:
        """Write one precomputed FeatureService row without a synthetic timestamp."""
        client = self._get_client(config)
        field = self._precomputed_field(feature_service_name)
        key = self._precomputed_hash_key(config, project, entity_key)
        online_config = config.online_store
        assert isinstance(online_config, TemporalStoreCommandOnlineStoreConfig)
        ttl_ms = int(online_config.key_ttl_seconds) * 1000 if online_config.key_ttl_seconds else None
        write_wrapped = getattr(client, "write_wrapped_hash_field", None)
        if (
            write_wrapped is not None
            and type(vector_bytes) is bytes
            and len(vector_bytes) >= 4096
            and write_wrapped(key, field, _VECTOR_BYTES_FIELD, vector_bytes, ttl_ms)
        ):
            return
        encoded = (
            _bytes_field(_VECTOR_BYTES_FIELD, vector_bytes) if type(vector_bytes) is bytes
            else ValueProto(bytes_val=vector_bytes).SerializeToString()
        )
        if ttl_ms is not None:
            client.batch_hash_multi_set(
                [field],
                [(key, [encoded])],
                192 + 4 * (len(field) + len(key)) + len(encoded),
                ttl_ms,
            )
            return
        client.batch_hash_multi_set(
            [field],
            [(key, [encoded])],
            160 + 4 * (len(field) + len(key)) + len(encoded),
        )

    def read_precomputed_vectors(
        self,
        config: RepoConfig,
        feature_service_name: str,
        project: str,
        entity_keys: List[EntityKeyProto],
    ) -> List[Optional[bytes]]:
        """Read aligned precomputed rows through one compact shared projection."""
        if not entity_keys:
            return []
        if len(entity_keys) == 1:
            unique_keys = [self._precomputed_hash_key(config, project, entity_keys[0])]
            response_indexes = None
        else:
            unique_keys, response_indexes = self._plan_hash_reads(
                entity_keys, self._precomputed_hash_key, config, project
            )
        field = self._precomputed_field(feature_service_name)
        client = self._get_client(config)
        iter_rows = getattr(client, "iter_hash_multi_get", client.batch_hash_multi_get)
        fields = [field]
        max_vectors = config.online_store.max_vector_read_batch_commands
        if max_vectors is None or len(unique_keys) <= max_vectors:
            rows = iter_rows(unique_keys, fields)
        else:
            rows = chain.from_iterable(
                iter_rows(unique_keys[start:start + max_vectors], fields)
                for start in range(0, len(unique_keys), max_vectors)
            )
        decoded: List[Optional[bytes]] = []
        for row in rows:
            raw = row[0] if row else None
            if raw is not None and type(raw) is not bytes:
                raw = decode_bytes(raw)
            decoded.append(None if raw is None else _decode_precomputed_vector(raw))
        if response_indexes is None:
            if len(decoded) == len(unique_keys):
                return decoded
            response_indexes = range(len(unique_keys))
        return [decoded[index] for index in response_indexes]

    # -- vector retrieval, refused by name -------------------------------------

    def retrieve_online_documents(
        self,
        config: RepoConfig,
        table: FeatureView,
        requested_features: List[str],
        embedding: List[float],
        top_k: int,
        distance_metric: Optional[str] = None,
    ) -> List[Any]:
        raise NotImplementedError(_NO_VECTOR_SEARCH)

    def retrieve_online_documents_v2(
        self,
        config: RepoConfig,
        table: FeatureView,
        requested_features: List[str],
        embedding: Optional[List[float]],
        top_k: int,
        distance_metric: Optional[str] = None,
        query_string: Optional[str] = None,
        filters: Optional[Any] = None,
        include_feature_view_version_metadata: bool = False,
    ) -> List[Any]:
        raise NotImplementedError(_NO_VECTOR_SEARCH)

    # -- shutdown --------------------------------------------------------------

    def close(self) -> Optional[asyncio.Future[None]]:
        """Release connections synchronously or return the running loop's cleanup task."""
        client, self._client = self._client, None
        self._client_signature = None
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            if client is not None:
                client.close()
            return None
        if client is not None:
            return loop.create_task(client.aclose())
        finished = loop.create_future()
        finished.set_result(None)
        return finished

    async def aclose(self) -> None:
        """Release connections and await async pool shutdown on their owning loops."""
        client, self._client = self._client, None
        self._client_signature = None
        if client is not None:
            await client.aclose()
