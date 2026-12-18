# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 MatrixArkAI
"""Build Feast response columns directly from a compact field projection."""

from inspect import signature
from time import time
from typing import Any, Iterable, Sequence

from google.protobuf.timestamp_pb2 import Timestamp
from feast.protos.feast.serving.ServingService_pb2 import FieldStatus, GetOnlineFeaturesResponse
from feast.protos.feast.types.Value_pb2 import Value as ValueProto

from .client import _BinaryProjectionRows, decode_bytes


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
    projection = table.projection
    table_name = projection.name_to_use()
    clean_name = projection.name_alias or projection.name
    names = [f"{table_name}__{name}" if full_feature_names else name for name in feature_names]
    metadata = response.metadata
    versions = metadata.feature_view_metadata if include_feature_view_version_metadata else None
    add_version = versions is not None and all(item.name != clean_name for item in versions)
    version = (getattr(table, "current_version_number", 0) or 0) if add_version else 0

    ttl = getattr(table, "ttl", None) if _SUPPORTS_MAX_AGE else None
    ttl_seconds = int(ttl.total_seconds()) if ttl else 0
    cutoff = int(time()) - ttl_seconds if ttl_seconds > 0 else None
    null_timestamp = Timestamp()
    timestamp_slots = [null_timestamp] * output_len
    value_slots = [None] * output_len
    present_status = FieldStatus.PRESENT
    missing_status = FieldStatus.NOT_FOUND
    statuses = [missing_status] * output_len
    present_rows = 0
    destinations_by_row = iter(indexes)
    previous_stamp = None
    previous_timestamp = null_timestamp
    previous_status = present_status
    binary_rows = stream_columns or type(rows) is _BinaryProjectionRows
    projection_width = len(positions)
    in_wire_order = all(position == index for index, position in enumerate(positions))
    use_wire_positions = False
    if not stream_columns and binary_rows and rows and (not in_wire_order or len(rows[0]) != projection_width):
        # One shared reply can contain fields for several feature views.
        # Reuse its rows when every requested wire position is available.
        use_wire_positions = min(map(len, rows)) > max(positions)
    stamp_position = positions[-1] if use_wire_positions else -1
    value_positions = positions if use_wire_positions else range(projection_width)
    last_feature = {name: index for index, name in enumerate(feature_names)}
    start_vectors = len(response.results)
    start_names = len(metadata.feature_names.val)
    start_versions = len(versions) if versions is not None else 0
    had_metadata = response.HasField("metadata")
    try:
        if stream_columns:
            empty_values = [ValueProto()] * output_len
            columns = []
            active_columns = []
            for index, name in enumerate(feature_names):
                vector = response.results.add()
                vector.values.extend(empty_values)
                columns.append(vector)
                if last_feature[name] == index:
                    active_columns.append((index, vector))
        for row in rows:
            if use_wire_positions or (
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
            stamp = values[stamp_position]
            if stamp:
                if stamp != previous_stamp:
                    timestamp = Timestamp.FromString(stamp)
                    # Keep datetime validation and microsecond normalization.
                    timestamp.ToDatetime()
                    timestamp.DiscardUnknownFields()
                    timestamp.nanos -= timestamp.nanos % 1000
                    previous_stamp, previous_timestamp = stamp, timestamp
                    previous_status = (
                        FieldStatus.OUTSIDE_MAX_AGE if cutoff is not None and timestamp.seconds < cutoff
                        else present_status
                    )
                else:
                    timestamp = previous_timestamp
                status = previous_status
            exists = stamp or (
                any(values[position] for position in positions) if use_wire_positions else any(values)
            )
            for destination in next(destinations_by_row, ()):
                timestamp_slots[destination] = timestamp
                if exists:
                    if stream_columns:
                        for index, vector in active_columns:
                            encoded = values[value_positions[index]]
                            if encoded or value_slots[destination]:
                                vector.values[destination].ParseFromString(encoded or b"")
                        value_slots[destination] = True
                    else:
                        value_slots[destination] = values
                    statuses[destination] = status
                    present_rows += 1
                elif statuses[destination] != missing_status:
                    statuses[destination] = status
        if next(destinations_by_row, None) is not None:
            raise IndexError("more destination groups than response rows")

        outside_max_age_rows = statuses.count(FieldStatus.OUTSIDE_MAX_AGE) if cutoff is not None else 0
        has_values = present_rows != 0
        null_values = [ValueProto()] * output_len if not has_values or len(last_feature) != len(feature_names) else None
        missing_statuses = [FieldStatus.NOT_FOUND] * output_len if len(last_feature) != len(feature_names) else None
        # Amortize shared timestamp/status setup across wider projections.
        template = GetOnlineFeaturesResponse.FeatureVector(
            statuses=statuses, event_timestamps=timestamp_slots,
        ) if not stream_columns and len(feature_names) >= 4 else None
        missing_template = None
        for feature_index, feature_name in enumerate(feature_names):
            vector = columns[feature_index] if stream_columns else response.results.add()
            active = last_feature[feature_name] == feature_index
            if template is not None:
                if active:
                    vector.CopyFrom(template)
                else:
                    if missing_template is None:
                        missing_template = GetOnlineFeaturesResponse.FeatureVector(
                            statuses=missing_statuses, event_timestamps=timestamp_slots,
                        )
                    vector.CopyFrom(missing_template)
            if not stream_columns and active and has_values:
                append_value = vector.values.add
                value_position = value_positions[feature_index]
                for values in value_slots:
                    value = append_value()
                    if values is not None and (encoded := values[value_position]):
                        value.ParseFromString(encoded)
            elif not stream_columns:
                vector.values.extend(null_values)
            if template is None:
                vector.statuses.extend(statuses if active else missing_statuses)
                vector.event_timestamps.extend(timestamp_slots)
        metadata.feature_names.val.extend(names)
        if add_version:
            entry = versions.add()
            entry.name = clean_name
            entry.version = version
    except Exception:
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
