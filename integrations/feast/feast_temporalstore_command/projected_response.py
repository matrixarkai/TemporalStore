# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 MatrixArkAI
"""Build Feast response columns directly from a compact field projection."""

from contextlib import contextmanager
from inspect import signature
from io import BytesIO
from time import time
from typing import Any, Iterable, Sequence

from google.protobuf.timestamp_pb2 import Timestamp
from feast.protos.feast.serving.ServingService_pb2 import FieldStatus, GetOnlineFeaturesResponse
from feast.protos.feast.types.Value_pb2 import Value as ValueProto

from ._wire import _varint
from .client import _BinaryProjectionRows, decode_bytes

_END_OF_PROJECTION = object()
_BATCHED_VALUE_ROWS = 256
_MAX_CACHED_TIMESTAMPS = 32
_VALUE_WIRE_BUDGET = 32 * 1024
_VALUE_DIRECT_PARSE_MIN_BYTES = 1024
_VALUE_FIELD_TAG = _varint(
    (GetOnlineFeaturesResponse.FeatureVector.DESCRIPTOR.fields_by_name["values"].number << 3) | 2
)


_EMPTY_VALUE_FIELD = _VALUE_FIELD_TAG + b"\x00"


def _append_empty_values(vector, count, fallback):
    if fallback is not None:
        vector.values.extend(fallback)
        return

    _merge_empty_values(vector.MergeFromString, count)


def _merge_empty_values(merge, count):
    # A zero-length embedded message is an explicit empty value in this column.
    entries_per_buffer = _VALUE_WIRE_BUDGET // len(_EMPTY_VALUE_FIELD)
    full, remainder = divmod(count, entries_per_buffer)
    if full:
        wire = _EMPTY_VALUE_FIELD * entries_per_buffer
        for _ in range(full):
            merge(wire)
    if remainder:
        merge(_EMPTY_VALUE_FIELD * remainder)


def _append_batched_values(vector, rows, position):
    # Parse repeated values together without allocating a Python message for
    # each cell. Large cells still use the in-place message parser.
    wire = bytearray()
    header_budget = len(_VALUE_FIELD_TAG) + 5
    max_batched_cell = min(_VALUE_DIRECT_PARSE_MIN_BYTES - 1, _VALUE_WIRE_BUDGET - header_budget)
    empty_field_length = len(_EMPTY_VALUE_FIELD)
    for row in rows:
        encoded = row[position] if row is not None else None
        if not encoded:
            if len(wire) + empty_field_length > _VALUE_WIRE_BUDGET:
                vector.MergeFromString(wire)
                wire.clear()
            wire.extend(_EMPTY_VALUE_FIELD)
            continue
        length = len(encoded)
        direct = length > max_batched_cell
        if direct or len(wire) + header_budget + length > _VALUE_WIRE_BUDGET:
            if wire:
                vector.MergeFromString(wire)
                wire.clear()
            if direct:
                vector.values.add().ParseFromString(encoded)
                continue
        wire.extend(_VALUE_FIELD_TAG)
        if length < 128:
            wire.append(length)
        else:
            wire.extend(_varint(length))
        wire.extend(encoded)
    if wire:
        vector.MergeFromString(wire)


_VALUE_FIELD = GetOnlineFeaturesResponse.FeatureVector.DESCRIPTOR.fields_by_name["values"].number
_VALUE_TAG = (_VALUE_FIELD << 3) | 2
_SMALL_VALUE_LIMIT = 128
_SMALL_VALUE_HEADERS = tuple(bytes((_VALUE_TAG, size)) for size in range(_SMALL_VALUE_LIMIT))
_COLUMN_WIRE_BYTES = 4096
# Protobuf Timestamp covers UTC years 0001 through 9999.
_TIMESTAMP_MIN_SECONDS = -62_135_596_800
_TIMESTAMP_MAX_SECONDS = 253_402_300_799


class _StreamedValues:
    __slots__ = ("values", "merge", "wire", "size", "next", "indexed")

    def __init__(self, vector, size):
        self.values = vector.values
        self.merge = vector.MergeFromString
        self.wire = bytearray()
        self.size = size
        self.next = 0
        self.indexed = False

    def flush(self):
        if self.wire:
            self.merge(self.wire)
            self.wire.clear()

    def make_indexed(self):
        if not self.indexed:
            self.finish()
            self.indexed = True

    def pad_to(self, destination):
        # Missing rows are emitted in bounded frames when a later value needs their slots.
        missing = destination - self.next
        if missing <= 0:
            return False
        header = _SMALL_VALUE_HEADERS[0]
        if missing == 1:
            self.wire.extend(header)
        else:
            while missing:
                room = (_COLUMN_WIRE_BYTES - len(self.wire)) // len(header)
                count = min(missing, max(1, room))
                self.wire.extend(header * count)
                missing -= count
                if len(self.wire) >= _COLUMN_WIRE_BYTES:
                    self.flush()
        self.next = destination
        return True

    def write(self, destination, encoded):
        # None leaves an earlier destination untouched, but an ordered empty slot still advances.
        if not self.indexed and (destination == self.next or self.pad_to(destination)):
            wire = self.wire
            length = len(encoded) if encoded else 0
            if length < _SMALL_VALUE_LIMIT:
                wire.extend(_SMALL_VALUE_HEADERS[length])
                if length:
                    wire.extend(encoded)
                if len(wire) >= _COLUMN_WIRE_BYTES:
                    self.flush()
            else:
                self.flush()
                self.values.add().ParseFromString(encoded)
            self.next += 1
        elif encoded is not None:
            self.make_indexed()
            self.values[destination].ParseFromString(encoded)

    def finish(self):
        if not self.indexed:
            self.pad_to(self.size)
        self.flush()


def _append_projected_values(vector, slots, position, *, pack_small):
    if pack_small:
        # A bounded column frame avoids allocating a Python protobuf wrapper per scalar.
        wire = BytesIO()
        write = wire.write
        used = 0
        seek = wire.seek
        merge = vector.MergeFromString
        for values in slots:
            encoded = values[position] if values is not None else None
            length = len(encoded) if encoded else 0
            if length >= _SMALL_VALUE_LIMIT:
                if used:
                    merge(wire.getbuffer()[:used])
                    seek(0)
                    used = 0
                vector.values.add().ParseFromString(encoded)
                continue
            write(_SMALL_VALUE_HEADERS[length])
            if length:
                write(encoded)
            used += length + 2
            if used >= _COLUMN_WIRE_BYTES:
                merge(wire.getbuffer()[:used])
                seek(0)
                used = 0
        if used:
            merge(wire.getbuffer()[:used])
        return
    append_value = vector.values.add
    for values in slots:
        value = append_value()
        if values is not None and (encoded := values[position]):
            value.ParseFromString(encoded)


try:
    from feast.metrics import track_feature_statuses as _track_feature_statuses

    _SUPPORTS_MAX_AGE = (
        hasattr(FieldStatus, "OUTSIDE_MAX_AGE")
        and "outside_max_age_count" in signature(_track_feature_statuses).parameters
    )
except (ImportError, TypeError, ValueError):
    _SUPPORTS_MAX_AGE = False


def populate_projected_response(
    rows: Iterable[Sequence[Any]], positions: Sequence[int], feature_names: Sequence[str],
    indexes: Iterable[Sequence[int]], response: Any, full_feature_names: bool,
    table: Any, output_len: int, include_feature_view_version_metadata: bool = False,
    *, stream_columns: bool = False,
) -> None:
    builder = _projected_response_builder(
        rows, positions, feature_names, indexes, response, full_feature_names, table,
        output_len, include_feature_view_version_metadata, stream_columns=stream_columns,
    )
    next(builder, None)


def _projected_response_builder(
    rows, positions, feature_names, indexes, response, full_feature_names, table,
    output_len, include_feature_view_version_metadata, *, stream_columns,
):
    projection = table.projection
    table_name = projection.name_to_use()
    clean_name = projection.name_alias or projection.name
    names = [f"{table_name}__{name}" if full_feature_names else name for name in feature_names]
    metadata = response.metadata
    versions = metadata.feature_view_metadata if include_feature_view_version_metadata else None

    ttl = getattr(table, "ttl", None) if _SUPPORTS_MAX_AGE else None
    ttl_seconds = int(ttl.total_seconds()) if ttl else 0
    cutoff = int(time()) - ttl_seconds if ttl_seconds > 0 else None
    null_timestamp = Timestamp()
    timestamp_slots = [null_timestamp] * output_len
    value_slots = bytearray(output_len) if stream_columns else [None] * output_len
    present_status = FieldStatus.PRESENT
    missing_status = FieldStatus.NOT_FOUND
    batch_values = output_len >= _BATCHED_VALUE_ROWS
    statuses = (bytearray((missing_status,)) if batch_values else [missing_status]) * output_len
    present_rows = 0
    destinations_by_row = iter(indexes)
    previous_stamp = None
    previous_timestamp = null_timestamp
    previous_status = present_status
    timestamp_cache = {}
    binary_rows = stream_columns or type(rows) is _BinaryProjectionRows
    projection_width = len(positions)
    max_position = max(positions)
    in_wire_order = all(position == index for index, position in enumerate(positions))
    use_wire_positions = False
    if not stream_columns and binary_rows and rows and (not in_wire_order or len(rows[0]) != projection_width):
        # One shared reply can contain fields for several feature views.
        # Reuse its rows when every requested wire position is available.
        use_wire_positions = min(map(len, rows)) > max_position
    stamp_position = positions[-1] if use_wire_positions else -1
    value_positions = positions if use_wire_positions else range(projection_width)
    last_feature = {name: index for index, name in enumerate(feature_names)}
    start_vectors = len(response.results)
    start_names = len(metadata.feature_names.val)
    start_versions = len(versions) if versions is not None else 0
    had_metadata = response.HasField("metadata")
    stamp_cache = {} if batch_values else None
    try:
        if stream_columns:
            columns = []
            streamed_values = []
            active_columns = []
            reordered_columns = None if in_wire_order else []
            for index, name in enumerate(feature_names):
                vector = response.results.add()
                # Ordered destinations append bounded frames; scatter writes use indexed slots.
                destination_values = _StreamedValues(vector, output_len)
                streamed_values.append(destination_values)
                columns.append(vector)
                if last_feature[name] == index:
                    active_columns.append((index, destination_values))
                    if reordered_columns is not None:
                        reordered_columns.append((positions[index], destination_values))
        source = iter(rows) if rows is not None else None
        while True:
            row = (yield) if source is None else next(source, _END_OF_PROJECTION)
            if row is _END_OF_PROJECTION:
                break
            stream_uses_positions = stream_columns and len(row) > max_position
            if use_wire_positions or stream_uses_positions or (
                in_wire_order and len(row) == projection_width
                and (binary_rows or all(value is None or isinstance(value, bytes) for value in row))
            ):
                values = row
            else:
                row_length = len(row)
                values = [None] * projection_width
                for index, position in enumerate(positions):
                    if position < row_length:
                        value = row[position]
                        if not binary_rows and value is not None and not isinstance(value, bytes):
                            value = decode_bytes(value)
                        values[index] = value
            timestamp = null_timestamp
            status = present_status
            stamp = values[positions[-1] if stream_uses_positions else stamp_position]
            if stamp:
                if isinstance(stamp, memoryview):
                    # A cached timestamp must not pin its full response batch.
                    stamp = bytes(stamp)
                if stamp != previous_stamp:
                    cacheable = type(stamp) is bytes
                    cached = timestamp_cache.get(stamp) if cacheable else None
                    if cached is None:
                        timestamp = Timestamp.FromString(stamp)
                        seconds, nanos = timestamp.seconds, timestamp.nanos
                        if not (_TIMESTAMP_MIN_SECONDS <= seconds <= _TIMESTAMP_MAX_SECONDS
                                and 0 <= nanos < 1_000_000_000):
                            # Preserve protobuf's validation error on malformed data.
                            timestamp.ToDatetime()
                        timestamp.DiscardUnknownFields()
                        remainder = nanos % 1000
                        if remainder:
                            timestamp.nanos = nanos - remainder
                        status = (
                            FieldStatus.OUTSIDE_MAX_AGE if cutoff is not None and timestamp.seconds < cutoff
                            else present_status
                        )
                        if cacheable and len(timestamp_cache) < 64:
                            timestamp_cache[stamp] = (timestamp, status)
                    else:
                        timestamp, status = cached
                    previous_stamp, previous_timestamp, previous_status = stamp, timestamp, status
                else:
                    timestamp = previous_timestamp
                    status = previous_status
            exists = stamp or (
                any(values[position] for position in positions) if use_wire_positions or stream_uses_positions else any(values)
            )
            if stream_columns:
                row_columns = (
                    reordered_columns if stream_uses_positions and reordered_columns is not None
                    else active_columns
                )
            for destination in next(destinations_by_row, ()):
                timestamp_slots[destination] = timestamp
                if exists:
                    if stream_columns:
                        overwrites = value_slots[destination]
                        for position, destination_values in row_columns:
                            encoded = values[position]
                            destination_values.write(destination, (encoded or b"") if encoded or overwrites else None)
                        value_slots[destination] = True
                    else:
                        value_slots[destination] = values
                    statuses[destination] = status
                    present_rows += 1
                else:
                    if statuses[destination] != missing_status:
                        statuses[destination] = status
        if next(destinations_by_row, None) is not None:
            raise IndexError("more destination groups than response rows")
        if stream_columns:
            for destination_values in streamed_values:
                destination_values.finish()

        outside_max_age_rows = statuses.count(FieldStatus.OUTSIDE_MAX_AGE) if cutoff is not None else 0
        has_values = present_rows != 0
        null_values = None
        if not stream_columns and not batch_values and (not has_values or len(last_feature) != len(feature_names)):
            null_values = [ValueProto()] * output_len
        missing_statuses = None
        if len(last_feature) != len(feature_names):
            missing_statuses = (bytes((missing_status,)) if batch_values else [missing_status]) * output_len
        # Amortize shared timestamp/status setup across wider projections.
        template = GetOnlineFeaturesResponse.FeatureVector(
            statuses=statuses, event_timestamps=timestamp_slots,
        ) if len(feature_names) >= 4 else None
        missing_template = None
        for feature_index, feature_name in enumerate(feature_names):
            vector = columns[feature_index] if stream_columns else response.results.add()
            active = last_feature[feature_name] == feature_index
            if template is not None:
                if active:
                    metadata_template = template
                else:
                    if missing_template is None:
                        missing_template = GetOnlineFeaturesResponse.FeatureVector(
                            statuses=missing_statuses, event_timestamps=timestamp_slots,
                        )
                    metadata_template = missing_template
                if stream_columns:
                    vector.MergeFrom(metadata_template)
                else:
                    vector.CopyFrom(metadata_template)
            if not stream_columns and active and has_values:
                _append_projected_values(
                    vector, value_slots, value_positions[feature_index], pack_small=output_len >= 64,
                )
            elif not stream_columns:
                _append_empty_values(vector, output_len, null_values)
            if template is None:
                vector.statuses.extend(statuses if active else missing_statuses)
                vector.event_timestamps.extend(timestamp_slots)
        metadata.feature_names.val.extend(names)
        if versions is not None and all(item.name != clean_name for item in versions):
            entry = versions.add()
            entry.name = clean_name
            entry.version = getattr(table, "current_version_number", 0) or 0
    except BaseException:
        del response.results[start_vectors:]
        del metadata.feature_names.val[start_names:]
        if versions is not None:
            del versions[start_versions:]
        if not had_metadata:
            response.ClearField("metadata")
        raise

    try:
        from feast.metrics import track_feature_statuses

        outside_max_age = outside_max_age_rows * len(last_feature)
        present = present_rows * len(last_feature) - outside_max_age
        not_found = len(feature_names) * output_len - present - outside_max_age
        if _SUPPORTS_MAX_AGE:
            track_feature_statuses(table.name, present, not_found, outside_max_age)
        else:
            track_feature_statuses(table.name, present, not_found)
    except Exception:
        pass


def populate_streamed_projections(rows, specs, layouts, response, full_names, include_versions):
    with streamed_projection_columns(specs, layouts, response, full_names, include_versions) as append:
        append(rows)


@contextmanager
def streamed_projection_columns(specs, layouts, response, full_names, include_versions):
    """Append ordered batches to the final columns and roll back if consumption fails."""
    builders = []
    metadata = response.metadata
    versions = metadata.feature_view_metadata if include_versions else None
    had_metadata = response.HasField("metadata")
    start_vectors = len(response.results)
    start_names = len(metadata.feature_names.val)
    start_versions = len(versions) if versions is not None else 0
    try:
        for (table, _, indexes, output_len), (names, positions) in zip(specs, layouts):
            builder = _projected_response_builder(
                None, positions, names, indexes, response, full_names, table, output_len,
                include_versions, stream_columns=True,
            )
            builders.append(builder)
            next(builder)
        def append(rows):
            for row in rows:
                for builder in builders:
                    builder.send(row)

        yield append
        for builder in builders:
            try:
                builder.send(_END_OF_PROJECTION)
            except StopIteration:
                pass
    except BaseException:
        for builder in reversed(builders):
            builder.close()
        del response.results[start_vectors:]
        del metadata.feature_names.val[start_names:]
        if versions is not None:
            del versions[start_versions:]
        if not had_metadata:
            response.ClearField("metadata")
        raise
