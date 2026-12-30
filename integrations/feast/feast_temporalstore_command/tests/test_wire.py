# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 MatrixArkAI
"""``feast_temporalstore_command._wire`` against bytes the schema's own encoder produced.

The hex bodies below were produced by the protobuf compiler's encoder from
``proto/temporalstore/v1/temporalstore.proto`` and are the same bytes the data node's Rust tests
pin (``hash_lane_wire.rs``). A field renumbered in the schema, or a field written at the wrong wire
type here, fails one of these before it reaches a node.

``wire_fixtures`` is a second, independent implementation used by the other offline tests; the
tests here also check that the two agree, so a mistake shared by an encoder and its fixture cannot
hide behind both being wrong the same way.
"""
from __future__ import annotations

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import wire_fixtures  # noqa: E402
from feast_temporalstore_command import _wire  # noqa: E402

try:
    import temporalstore_sdk  # noqa: F401

    TEMPORALSTORE_SDK_AVAILABLE = True
except Exception:  # pragma: no cover - exercised only where the packaged SDK is absent
    TEMPORALSTORE_SDK_AVAILABLE = False

GET_REQUEST = "0807120161120262621a0266311a026632"
SET_REQUEST = "080312026631120266321a0e0a05726f772d3112030001ff12001a070a05726f772d322000"
SET_REQUEST_NO_TTL = "0803120266311a060a016b120176"
TIMESTAMP_REQUEST = (
    "080912026631120266321a086576656e745f747320d2092a140a0272311080e2cfaa0618f403220301020322002a20"
    "0a0272321080ddfaffffffffffff0118ffffffffffffffffff01220178220100"
)
GET_RESPONSE = "0a06080112026f6b120d0a050a036162630a000a020a0012020a001a1708011213120b756e617661696c61626c651a04626f6f6d"
WRITE_OUTCOME = "0a06080112026f6b10291a130805120f12096261645f76616c75651a026e6f"
CONDITIONAL_OUTCOME = "0a06080112026f6b100a1803"

SET_ROWS = [("row-1", [b"\x00\x01\xff", b""]), ("row-2", [])]
TIMESTAMP_ROWS = [
    ("r1", 1_700_000_000, 500, [b"\x01\x02\x03", b""]),
    # Before the epoch, with a negative nanosecond: both are ten-byte sign-extended varints.
    ("r2", -86_400, -1, [b"x", b"\x00"]),
]


def encode_set_rows(rows):
    return [_wire.encode_set_row(key, values) for key, values in rows]


def encode_timestamp_rows(rows):
    return [_wire.encode_timestamp_row(*row) for row in rows]


class RequestEncodingTest(unittest.TestCase):
    def test_canonical_projection_span_rejects_overlong_and_truncated_lengths(self):
        for length in (0, 127, 128, 16383, 16384):
            value = bytes(length)
            for overlong in (False, True):
                prefix = bytearray(_wire._varint(length))
                if overlong:
                    prefix[-1] |= 128
                    prefix.append(0)
                body = b"\x1a" + prefix + value
                with self.subTest(length=length, overlong=overlong):
                    if overlong:
                        with self.assertRaises(_wire.WireError):
                            _wire._canonical_message_span(_wire._Reader(body), 26)
                    else:
                        offset, end = _wire._canonical_message_span(_wire._Reader(body), 26)
                        self.assertEqual(body[offset:end], value)
                    with self.assertRaises(_wire.WireError):
                        _wire._canonical_message_span(_wire._Reader(body[:-1]), 26)

    @unittest.skipUnless(TEMPORALSTORE_SDK_AVAILABLE, "temporalstore_sdk is not installed")
    def test_canonical_projection_decoder_preserves_values_and_falls_back(self):
        # protoc --encode=temporalstore.v1.HashBatchGetResponse, split around the
        # 1 MiB value so the offline test needs neither generated code nor a huge literal.
        value = b"v" * (1024 * 1024)
        raw = bytes.fromhex("0a06080112026f6b128e80400a000a020a000a8480400a808040") + value
        self.assertEqual(_wire.decode_canonical_get_rows(raw, 1), [[None, b"", value]])
        self.assertIsNone(_wire.decode_canonical_get_rows(raw, 2))
        self.assertIsNone(_wire.decode_canonical_get_rows(raw[:-1], 1))
        self.assertIsNone(_wire.decode_canonical_get_rows(raw + b"\x20\x01", 1))
        row_error = bytes.fromhex("1a0d120b1209726f775f6572726f72")
        self.assertIsNone(_wire.decode_canonical_get_rows(raw + row_error, 1))
        pb = temporalstore_sdk.commands
        boundary_values = [b"x" * length for length in (0, 1, 127, 128, 255, 16383, 16384)]
        response = pb.HashBatchGetResponse(status=pb.Status(ok=True, code="ok"))
        cells = response.rows.add().cells
        for boundary in boundary_values:
            cells.add(value=boundary)
        self.assertEqual(_wire.decode_canonical_get_rows(response.SerializeToString(), 1), [boundary_values])

    def test_borrowed_projection_keeps_public_values_as_bytes(self):
        expected = [[None, b"", b"s" * 511, b"l" * 512]]
        raw = wire_fixtures.get_response(expected)
        copied = _wire.decode_canonical_get_rows(raw, 1)
        borrowed = _wire.decode_canonical_get_rows(raw, 1, borrow_large=True)
        self.assertEqual(copied, expected)
        self.assertEqual(borrowed, expected)
        self.assertIs(type(copied[0][3]), bytes)
        self.assertIs(type(borrowed[0][2]), bytes)
        self.assertIs(type(borrowed[0][3]), memoryview)
        self.assertTrue(borrowed[0][3].readonly)
        self.assertIs(borrowed[0][3].obj, raw)
        self.assertIsNone(_wire.decode_canonical_get_rows(raw[:-1], 1, borrow_large=True))

    def test_a_read_request_is_the_schemas_encoding(self):
        body = _wire.encode_get_request(7, ["a", "bb"], ["f1", "f2"])
        self.assertEqual(body.hex(), GET_REQUEST)
        self.assertEqual(
            wire_fixtures.decode_get_request(body),
            {"shard_id": 7, "keys": ["a", "bb"], "fields": ["f1", "f2"]},
        )

    def test_a_write_request_is_the_schemas_encoding_with_and_without_a_ttl(self):
        # A ttl of 0 is written (the field is `optional`), a shard of 0 is not.
        body = _wire.encode_set_request(3, ["f1", "f2"], encode_set_rows(SET_ROWS), ttl_ms=0)
        self.assertEqual(body.hex(), SET_REQUEST)
        self.assertEqual(
            wire_fixtures.decode_set_request(body),
            {"shard_id": 3, "fields": ["f1", "f2"], "rows": SET_ROWS, "ttl_ms": 0},
        )
        body = _wire.encode_set_request(
            3, ["f1"], encode_set_rows([("k", [b"v"])]), ttl_ms=None
        )
        self.assertEqual(body.hex(), SET_REQUEST_NO_TTL)
        self.assertIsNone(wire_fixtures.decode_set_request(body)["ttl_ms"])

    def test_a_timestamp_request_is_the_schemas_encoding(self):
        body = _wire.encode_timestamp_request(
            9, ["f1", "f2"], "event_ts", encode_timestamp_rows(TIMESTAMP_ROWS), ttl_ms=1234
        )
        self.assertEqual(body.hex(), TIMESTAMP_REQUEST)
        decoded = wire_fixtures.decode_timestamp_request(body)
        self.assertEqual(decoded["rows"], TIMESTAMP_ROWS)
        self.assertEqual(decoded["timestamp_field"], "event_ts")
        self.assertEqual(decoded["ttl_ms"], 1234)

    def test_wide_batch_parts_match_the_row_encoders(self):
        values = [bytearray(b"x" * 4096), b""]
        set_rows = [("", []), ("entity", values)]
        timestamp_rows = [("", 0, 0, []), ("entity", -1, 2, values)]
        for ttl in (None, 0, 1000):
            self.assertEqual(
                _wire.encode_set_rows_request(3, ["f1", "f2"], iter(set_rows), ttl),
                _wire.encode_set_request(3, ["f1", "f2"], encode_set_rows(set_rows), ttl),
            )
            self.assertEqual(
                _wire.encode_timestamp_rows_request(3, ["f1", "f2"], "ts", iter(timestamp_rows), ttl),
                _wire.encode_timestamp_request(3, ["f1", "f2"], "ts", encode_timestamp_rows(timestamp_rows), ttl),
            )

    def test_the_default_shard_and_empty_text_are_left_off_the_wire(self):
        self.assertEqual(_wire.encode_get_request(0, [], []), b"")
        self.assertEqual(_wire.encode_set_row("", []), b"\x1a\x00")


class ResponseDecodingTest(unittest.TestCase):
    @unittest.skipUnless(TEMPORALSTORE_SDK_AVAILABLE, "temporalstore_sdk is not installed")
    def test_canonical_proxy_projection_preserves_nested_values_and_route_fallback(self):
        # protoc --encode=temporalstore.v1.ProxyStreamEvent, with the same bitmap as RPC.
        value = b"x" * (1024 * 1024)
        prefix = bytes.fromhex("0a06080112026f6b100722aa80400a06080112026f6b129e80400a06080112026f6b1a001a0769676e6f7265641a808040")
        raw = prefix + value + bytes.fromhex("a2010105b80105")
        self.assertEqual(_wire.decode_canonical_proxy_rows(raw, 1), [[b"", None, value]])
        self.assertIsNone(_wire.decode_canonical_proxy_rows(raw[:-1], 1))
        route_refresh = bytes.fromhex("2a057461626c65")
        self.assertIsNone(_wire.decode_canonical_proxy_rows(raw + route_refresh, 1))

    @unittest.skipUnless(TEMPORALSTORE_SDK_AVAILABLE, "temporalstore_sdk is not installed")
    def test_canonical_grpc_projection_preserves_bitmap_and_falls_back(self):
        # protoc --encode=temporalstore.v1.BatchExecuteResponse.
        value = b"x" * (1024 * 1024)
        prefix = bytes.fromhex("0a06080112026f6b129e80400a06080112026f6b1a001a0769676e6f7265641a808040")
        wire = prefix + value + bytes.fromhex("a2010105b801051807")
        self.assertEqual(_wire.decode_canonical_grpc_rows(wire, 1), [[b"", None, value]])
        self.assertIsNone(_wire.decode_canonical_grpc_rows(wire, 2))
        self.assertIsNone(_wire.decode_canonical_grpc_rows(wire[:-1], 1))
        acknowledged = bytes.fromhex("2001")
        self.assertIsNone(_wire.decode_canonical_grpc_rows(wire + acknowledged, 1))

    @unittest.skipUnless(TEMPORALSTORE_SDK_AVAILABLE, "temporalstore_sdk is not installed")
    def test_canonical_grpc_dense_bitmap_handles_empty_and_tail_bits(self):
        pb = temporalstore_sdk.commands
        status = pb.Status(ok=True, code="ok")
        values = [b"feature"] * 31 + [b"", b"last"]
        response = pb.BatchExecuteResponse(status=status)
        row = response.responses.add(status=status, result_kind=5, values=values)
        for tail in (b"\x01", b"\xff", b"\x00"):
            row.values_present = b"\xff" * 4 + tail
            expected = values if tail != b"\x00" else values[:-1] + [None]
            self.assertEqual(_wire.decode_canonical_grpc_rows(response.SerializeToString(), 1), [expected])

    def test_canonical_grpc_projection_borrows_only_present_large_values(self):
        values = [b"", b"x" * 1024, b"y" * (1024 * 1024), b"short"]
        batch = wire_fixtures.command_projection_response(values, b"\x0d", topology=0)
        proxy = wire_fixtures.proxy_projection_event(batch, topology=7)
        read_batch = lambda raw, count, *bounds: _wire.decode_canonical_grpc_rows(
            raw, count, *bounds, borrow_large=True,
        )
        for wire, decode in (
            (batch, read_batch),
            (proxy, lambda raw, count: _wire.decode_canonical_proxy_rows(raw, count, read_batch)),
        ):
            with self.subTest(wire_size=len(wire)):
                row, = decode(wire, 1)
                self.assertEqual(row, [b"", None, values[2], b"short"])
                self.assertIs(type(row[0]), bytes)
                self.assertIs(type(row[3]), bytes)
                self.assertIs(type(row[2]), memoryview)
                self.assertTrue(row[2].readonly)
                self.assertIs(row[2].obj, wire)
                self.assertIsNone(decode(wire[:-1], 1))
        ordinary, = _wire.decode_canonical_grpc_rows(batch, 1)
        self.assertIs(type(ordinary[2]), bytes)

    def test_canonical_wide_grpc_projection_preserves_empty_and_missing_cells(self):
        for width in (96, 97, 128):
            values = [str(i).encode() for i in range(width - 1)] + [b""]
            for last_present in (True, False):
                with self.subTest(width=width, last_present=last_present):
                    bitmap = bytearray(b"\xff" * ((width + 7) // 8))
                    expected = values
                    if not last_present:
                        bitmap[-1] &= ~(1 << ((width - 1) % 8))
                        expected = values[:-1] + [None]
                    wire = wire_fixtures.command_projection_response(values, bytes(bitmap), topology=7)
                    self.assertEqual(_wire.decode_canonical_grpc_rows(wire, 1), [expected])

    def test_a_read_response_keeps_missing_and_empty_cells_apart(self):
        decoded = _wire.decode_get_response(bytes.fromhex(GET_RESPONSE))
        self.assertEqual(decoded["status"], {"ok": True, "code": "ok", "message": ""})
        self.assertEqual(decoded["rows"], [[b"abc", None, b""], [None]])
        self.assertEqual(
            decoded["errors"],
            [{"index": 1, "status": {"ok": False, "code": "unavailable", "message": "boom"}}],
        )

    def test_write_outcomes_decode(self):
        write = _wire.decode_write_outcome(bytes.fromhex(WRITE_OUTCOME))
        self.assertEqual(write["applied"], 41)
        self.assertEqual(
            write["errors"],
            [{"index": 5, "status": {"ok": False, "code": "bad_value", "message": "no"}}],
        )
        conditional = _wire.decode_conditional_outcome(bytes.fromhex(CONDITIONAL_OUTCOME))
        self.assertEqual((conditional["applied"], conditional["skipped"]), (10, 3))
        self.assertEqual(conditional["errors"], [])

    def test_the_fixtures_build_exactly_the_bytes_the_schema_produced(self):
        bad = {"index": 5, "status": {"ok": False, "code": "bad_value", "message": "no"}}
        unavailable = {
            "index": 1, "status": {"ok": False, "code": "unavailable", "message": "boom"}
        }
        self.assertEqual(
            wire_fixtures.get_response([[b"abc", None, b""], [None]], [unavailable]).hex(),
            GET_RESPONSE,
        )
        self.assertEqual(wire_fixtures.write_outcome(41, [bad]).hex(), WRITE_OUTCOME)
        self.assertEqual(wire_fixtures.conditional_outcome(10, 3).hex(), CONDITIONAL_OUTCOME)

    def test_a_refusal_carries_its_code_and_reads_as_not_ok(self):
        for decode in (
            _wire.decode_get_response,
            _wire.decode_write_outcome,
            _wire.decode_conditional_outcome,
        ):
            with self.subTest(decode=decode.__name__):
                status = decode(wire_fixtures.refusal("shard_not_loaded", "moved"))["status"]
                self.assertEqual(
                    status, {"ok": False, "code": "shard_not_loaded", "message": "moved"}
                )

    def test_unknown_fields_are_skipped_in_every_wire_type(self):
        body = bytes.fromhex(WRITE_OUTCOME)
        # field 15 varint, 14 fixed64, 13 fixed32, 12 length-delimited
        body += b"\x78\x05" + b"\x71" + bytes(range(1, 9)) + b"\x6d" + bytes(range(1, 5))
        body += b"\x62\x02hi"
        self.assertEqual(_wire.decode_write_outcome(body)["applied"], 41)

    def test_a_malformed_body_is_a_wire_error_never_another_exception(self):
        good = bytes.fromhex(GET_RESPONSE)
        for cut in range(len(good)):
            try:
                _wire.decode_get_response(good[:cut])
            except _wire.WireError:
                pass
        bad_bodies = (
            b"\x0a\x7f" + b"x",  # a length that runs past the end
            b"\x08\x80",  # a varint with no terminator
            b"\x08" + b"\xff" * 10 + b"\x7f",  # a varint longer than ten bytes
            b"\x00",  # field number 0
            b"\x0f",  # wire type 7
            b"\x0a\x01\xff",  # a status whose inner bytes are not a message
            b"\x08\x01",  # field 1 (status) at the wrong wire type
        )
        for body in bad_bodies:
            with self.subTest(body=body.hex()):
                with self.assertRaises(_wire.WireError):
                    _wire.decode_get_response(body)

    def test_response_row_accepts_canonical_and_long_varint_tags(self):
        row = _wire._bytes_field(1, _wire._bytes_field(1, b"value"))
        canonical = _wire._bytes_field(2, row)
        extended = b"\x92\x00" + canonical[1:]
        self.assertEqual(_wire.decode_get_response(canonical + extended)["rows"], [[b"value"], [b"value"]])
        for truncated in (b"\x12", b"\x12\x7f" + row, b"\x92\x00"):
            with self.subTest(truncated=truncated), self.assertRaises(_wire.WireError):
                _wire.decode_get_response(truncated)

    def test_get_request_lengths_count_utf8_bytes(self):
        names = ["", "x" * 127, "é" * 64]
        expected = b"".join(_wire._text_field(number, name) for number in (2, 3) for name in names)
        self.assertEqual(_wire.encode_get_request(0, names, names), expected)

    def test_projection_cells_decode_across_two_byte_length_boundaries(self):
        field = _wire._bytes_field
        values = [b"x" * size for size in (125, 126, 127, 128, 129, 258, 4096, 16380, 16383, 16384)]
        row = b"".join(field(1, field(1, value)) for value in values)
        self.assertEqual(_wire.decode_get_response(field(2, row))["rows"], [values])
        for malformed in (b"\x0a\x80\x01", field(1, b"\x0a\x80\x01") + b"x"):
            with self.subTest(malformed=malformed), self.assertRaises(_wire.WireError):
                _wire.decode_get_response(field(2, malformed))

    def test_cell_framing_preserves_missing_empty_and_last_value(self):
        field = _wire._bytes_field
        large = b"x" * 4096
        repeated = field(1, b"first") + b"\x10\x01" + field(1, large)
        row = field(1, b"") + field(1, field(1, b"")) + field(1, repeated)
        self.assertEqual(_wire.decode_get_response(field(2, row))["rows"], [[None, b"", large]])
        with self.assertRaises(_wire.WireError):
            _wire.decode_get_response(field(2, b"\x0a\x05x"))


if __name__ == "__main__":
    unittest.main()
