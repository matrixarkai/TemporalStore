# SPDX-License-Identifier: Apache-2.0
"""Decode optional binary values without treating empty values as misses."""

from typing import Optional

from temporalstore.v1 import temporalstore_pb2 as pb


def decode_value(response: pb.CommandResponse) -> Optional[bytes]:
    if not response.HasField("value_present"):
        raise ValueError("response does not carry value presence")
    return response.value if response.value_present else None


def decode_values(response: pb.CommandResponse) -> list[Optional[bytes]]:
    if not response.HasField("values_present"):
        raise ValueError("response does not carry projection presence")
    bitmap = response.values_present
    values = response.values
    count = len(values)
    if len(bitmap) != (count + 7) // 8:
        raise ValueError("response has an invalid projection presence bitmap")
    if count == 1:
        return [values[0] if bitmap[0] & 1 else None]
    mask = (1 << count) - 1
    present = int.from_bytes(bitmap, "little") & mask
    if present == mask:
        return values[:]
    if not present:
        return [None] * count
    return [
        values[index] if bitmap[index // 8] & (1 << (index % 8)) else None
        for index in range(count)
    ]


def decode_hash_entries(response: pb.CommandResponse) -> list[tuple[str, bytes]]:
    if len(response.entry_names) != len(response.values):
        raise ValueError("response has a different number of field names and values")
    return list(zip(response.entry_names, response.values))


def decode_integer(response: pb.CommandResponse) -> int:
    if not response.HasField("integer"):
        raise ValueError("response does not carry a signed integer")
    return response.integer


def decode_bitmap_projection(raw, row_count, width):
    """Decode packed rows, retaining structured errors for routed retries."""
    projection = pb.BitmapHashProjectionResponse.FromString(raw)
    if not projection.status.ok:
        return pb.BatchExecuteResponse(status=projection.status)
    if len(projection.rows) != row_count:
        raise ValueError("datanode returned the wrong projection row count")
    errors = {}
    for error in projection.errors:
        if error.index >= row_count or error.index in errors or error.status.ok:
            raise ValueError("invalid bitmap projection row error")
        errors[error.index] = error.status

    rows = []
    all_present = (1 << width) - 1
    bitmap_bytes = (width + 7) // 8
    for row in projection.rows:
        mask = int.from_bytes(row.presence, "little")
        if len(row.presence) != bitmap_bytes or mask > all_present or mask.bit_count() != len(row.values):
            raise ValueError("invalid projection presence bitmap")
        if mask == all_present:
            rows.append(row.values[:])
            continue
        values = [None] * width
        for value in row.values:
            bit = mask & -mask
            values[bit.bit_length() - 1] = value
            mask ^= bit
        rows.append(values)

    if not errors:
        return rows
    response = pb.BatchExecuteResponse(status=projection.status)
    for index, (row, values) in enumerate(zip(projection.rows, rows, strict=True)):
        if index in errors:
            response.responses.add(status=errors[index])
        else:
            response.responses.add(
                status=pb.Status(ok=True),
                values=[value if value is not None else b"" for value in values],
                values_present=row.presence,
            )
    return response
