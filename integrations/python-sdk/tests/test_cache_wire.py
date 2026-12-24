# SPDX-License-Identifier: Apache-2.0
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from unittest.mock import Mock

import grpc
import pytest
from temporalstore.v1 import temporalstore_pb2 as pb
from temporalstore.v1.temporalstore_pb2_grpc import (
    TemporalStoreServiceServicer, add_TemporalStoreServiceServicer_to_server,
)
from temporalstore_sdk import CommandClient, Shard, TableClient, TableTopology
from temporalstore_sdk.cache_load_wire import LoadBatch, copy_string_chunks, decode_load_batch
from temporalstore_sdk.cache_wire import (
    CacheInsert, WrappedHashField, encode_cache_batch, encode_cache_chunks, encode_proxy_wrapped_hash_write,
    encode_wrapped_hash_write,
)

@pytest.mark.parametrize("supported", [True, False])
@pytest.mark.parametrize("future", [True, False])
def test_retained_string_load_preserves_fencing_and_falls_back_once(supported, future):
    calls = []
    status = pb.Status(ok=True)

    class Receiver(TemporalStoreServiceServicer):
        def BatchReadStrings(self, request, context):
            calls.append(("retained", request.shard_id, request.load_version))
            if not supported:
                context.abort(grpc.StatusCode.UNIMPLEMENTED, "old server")
            return pb.RetainedStringBatchResponse(
                status=status,
                responses=[pb.RetainedStringResponse(
                    status=status, value=b"", value_present=True,
                    result_kind=pb.COMMAND_RESULT_KIND_BYTES,
                )],
            )

        def BatchExecuteChecked(self, request, context):
            calls.append(("legacy", request.shard_id, request.load_version))
            return pb.BatchExecuteResponse(
                status=status,
                responses=[pb.CommandResponse(
                    status=status, value=b"", value_present=True,
                    result_kind=pb.COMMAND_RESULT_KIND_BYTES,
                )],
            )

    with ExitStack() as stack:
        workers = stack.enter_context(ThreadPoolExecutor(max_workers=1))
        server = grpc.server(workers)
        add_TemporalStoreServiceServicer_to_server(Receiver(), server)
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        stack.callback(lambda: server.stop(0).wait())
        client = stack.enter_context(CommandClient(f"127.0.0.1:{port}"))
        commands = [pb.Command(string_get=pb.StringGet(key="stored-empty"))]
        for _ in range(2):
            if future:
                reply = client._start_batch(3, commands, load_version=17, borrowed_load=True).result()
            else:
                reply = client.batch_execute(3, commands, load_version=17, borrowed_load=True)
            assert reply.status.ok and len(reply.responses) == 1
            assert reply.responses[0].value_present and reply.responses[0].value == b""
    routes = ("retained", "retained") if supported else ("retained", "legacy", "legacy")
    assert calls == [(route, 3, 17) for route in routes]


def test_string_chunk_load_copies_only_present_values_of_the_expected_length():
    status = pb.Status(ok=True)
    parts = [
        pb.StringReadChunk(status=status),
        pb.StringReadChunk(row=pb.StringReadChunk.Row(status=status, value_present=True, value_bytes=3)),
        pb.StringReadChunk(data=b"abc"),
        pb.StringReadChunk(row=pb.StringReadChunk.Row(status=status, value_present=True, value_bytes=2)),
        pb.StringReadChunk(data=b"xy"),
        pb.StringReadChunk(row=pb.StringReadChunk.Row(status=status)),
    ]
    destinations = [bytearray(b"---") for _ in range(3)]
    frames = [part.SerializeToString() for part in parts]
    assert copy_string_chunks(iter(frames), list(map(memoryview, destinations))) == [True, False, False]
    assert destinations == [b"abc", b"---", b"---"]
    copies = [bytearray(b"---"), bytearray(b"--"), bytearray(b"---")]
    grouped = [[memoryview(value) for value in copies]]
    assert copy_string_chunks(iter(frames[:3]), grouped, grouped=True) == [True, False, True]
    assert copies == [b"abc", b"--", b"abc"]
    with pytest.raises(ValueError, match="trailing string read frame"):
        copy_string_chunks(iter(frames + frames[-1:]), list(map(memoryview, destinations)))
    with pytest.raises(ValueError, match="incomplete string read value"):
        copy_string_chunks(iter(frames[:2]), list(map(memoryview, destinations)))


def test_cache_chunk_boundaries_and_optional_metadata():
    value = memoryview(b"x" * (512 * 1024) + b"end")
    commands = [CacheInsert("key", value, 0), CacheInsert("empty", memoryview(b""), None)]
    frames = [pb.CacheUploadFrame.FromString(wire) for wire in encode_cache_chunks(7, commands, 0)]
    assert [frame.WhichOneof("part") for frame in frames] == [
        "route", "insert", "data", "data", "insert",
    ]
    assert frames[0].route.shard_id == 7
    assert frames[0].route.HasField("load_version") and frames[0].route.load_version == 0
    assert frames[1].insert.key == "key" and frames[1].insert.value_bytes == len(value)
    assert frames[1].insert.HasField("ttl_ms") and frames[1].insert.ttl_ms == 0
    assert len(frames[2].data) == 512 * 1024 and frames[3].data == b"end"
    assert frames[2].data + frames[3].data == value
    assert frames[4].insert.key == "empty" and frames[4].insert.value_bytes == 0
    assert not frames[4].insert.HasField("ttl_ms")


def test_borrowed_insert_matches_generated_request_with_mixed_commands():
    for key in ("", "kvcache/模型"):
        for ttl in (None, 0, 42):
            for load_version in (None, 0, (1 << 60) + 7):
                value = memoryview(bytearray(range(256)))
                ordinary = pb.Command(string_get=pb.StringGet(key=key))
                conditional = pb.StringSetConditional(
                    key=key, value=bytes(value), condition=pb.STRING_SET_CONDITION_IF_NOT_EXISTS,
                )
                if ttl is not None:
                    conditional.ttl_ms = ttl
                expected_message = pb.BatchExecuteRequest(
                    shard_id=73, commands=[ordinary, pb.Command(string_set_conditional=conditional)],
                )
                if load_version is not None:
                    expected_message.load_version = load_version
                assert encode_cache_batch(
                    73, [ordinary, CacheInsert(key, value, ttl)], load_version,
                ) == expected_message.SerializeToString()


def test_borrowed_tensor_round_trips_through_checked_table_grpc():
    value = memoryview(bytearray(bytes(range(256)) * 4096))
    observed = []

    class Receiver(TemporalStoreServiceServicer):
        def BatchExecuteChecked(self, request, context):
            observed.append(request)
            return pb.BatchExecuteResponse(
                status=pb.Status(ok=True),
                responses=[pb.CommandResponse(status=pb.Status(ok=True), count=1)],
            )

    with ExitStack() as stack:
        server = grpc.server(stack.enter_context(ThreadPoolExecutor(max_workers=1)),
                             options=[("grpc.max_receive_message_length", 40 * 1024 * 1024)])
        add_TemporalStoreServiceServicer_to_server(Receiver(), server)
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        stack.callback(lambda: server.stop(0).wait(3))
        metadata = Mock()
        metadata.table_topology.return_value = TableTopology(
            "kvcache", "model", 1, 73, 1, (Shard(73, None, (), 7, f"127.0.0.1:{port}"),),
        )
        table = stack.enter_context(TableClient(metadata, "kvcache", "model", timeout_seconds=3))
        result, = table.batch_execute([CacheInsert("tensor", value, 5_000)])
        assert result.status.ok and result.count == 1

    request, = observed
    assert request.shard_id == 73 and request.load_version == 7
    command, = request.commands
    insert = command.string_set_conditional
    assert insert.key == "tensor" and insert.value == value and insert.ttl_ms == 5_000
    assert insert.condition == pb.STRING_SET_CONDITION_IF_NOT_EXISTS
    assert not insert.return_old and not insert.keep_ttl



def test_load_decoder_retains_tonic_typed_bytes_including_empty_and_missing():
    status = pb.Status(ok=True)
    encoded = pb.BatchExecuteResponse(
        status=status,
        responses=[
            pb.CommandResponse(status=status, result_kind=pb.COMMAND_RESULT_KIND_BYTES,
                               value=b"tensor", value_present=True),
            pb.CommandResponse(status=status, result_kind=pb.COMMAND_RESULT_KIND_BYTES,
                               value_present=True),
            pb.CommandResponse(status=status, result_kind=pb.COMMAND_RESULT_KIND_BYTES,
                               value_present=False),
        ],
    ).SerializeToString()
    decoded = decode_load_batch(encoded)
    assert isinstance(decoded, LoadBatch)
    assert decoded.status.ok and all(reply.status.ok for reply in decoded.responses)
    assert [reply.value for reply in decoded.responses] == [b"tensor", b"", b""]
    assert [reply.value_present for reply in decoded.responses] == [True, True, False]
    assert all(reply.value.obj is encoded for reply in decoded.responses)


def test_load_decoder_keeps_generated_non_byte_replies():
    encoded = pb.BatchExecuteResponse(
        responses=[pb.CommandResponse(result_kind=pb.COMMAND_RESULT_KIND_INTEGER, count=5)],
    ).SerializeToString()
    decoded = decode_load_batch(encoded)
    assert isinstance(decoded, pb.BatchExecuteResponse)
    assert decoded.responses[0].count == 5


@pytest.mark.parametrize("ttl", [None, 0, 90000])
@pytest.mark.parametrize("size", [0, 1, 127, 128, 65536])
def test_wrapped_hash_write_matches_generated_protobuf(ttl, size):
    payload = b"x" * size
    key, field = "entity:雪", "vector:é"
    nested = pb.StringSet(value=payload).SerializeToString() if payload else b"\x12\x00"
    entries = [pb.HashEntry(field=field, value=nested)]
    if ttl is None:
        command = pb.Command(hash_multi_set=pb.HashMultiSet(key=key, entries=entries))
    else:
        command = pb.Command(hash_multi_set_with_ttl=pb.HashMultiSetWithTtl(
            key=key, entries=entries, ttl_ms=ttl,
        ))
    received = pb.BatchExecuteRequest.FromString(encode_wrapped_hash_write(3, key, field, 2, payload, ttl))
    assert received == pb.BatchExecuteRequest(shard_id=3, commands=[command])
    wrapped = WrappedHashField(key, field, 2, payload, ttl)
    checked = pb.BatchExecuteRequest.FromString(encode_cache_batch(3, [wrapped], 17))
    assert checked == pb.BatchExecuteRequest(shard_id=3, commands=[command], load_version=17)
    proxy = pb.ProxyStreamRequest.FromString(encode_proxy_wrapped_hash_write("feast", "vectors", wrapped))
    assert proxy == pb.ProxyStreamRequest(
        namespace_name="feast", table_name="vectors", batch_execute=pb.BatchExecuteRequest(commands=[command]),
    )
    acknowledged = pb.ProxyStreamRequest.FromString(
        encode_proxy_wrapped_hash_write("feast", "vectors", wrapped, acknowledge_only=True)
    )
    proxy.acknowledge_only = True
    assert acknowledged == proxy


@pytest.mark.parametrize("ack_supported", [True, False])
def test_wrapped_write_acknowledgement_preserves_the_checked_request(ack_supported):
    received = []

    class Receiver(TemporalStoreServiceServicer):
        def BatchExecuteForWrite(self, request, context):
            received.append(("ack", request))
            if not ack_supported:
                context.abort(grpc.StatusCode.UNIMPLEMENTED, "old server")
            return pb.BatchExecuteResponse(status=pb.Status(ok=True), acknowledged_count=1)

        def BatchExecuteChecked(self, request, context):
            received.append(("checked", request))
            return pb.BatchExecuteResponse(
                status=pb.Status(ok=True), responses=[pb.CommandResponse(status=pb.Status(ok=True))],
            )

    with ThreadPoolExecutor(max_workers=1) as workers:
        server = grpc.server(workers)
        add_TemporalStoreServiceServicer_to_server(Receiver(), server)
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        try:
            command = WrappedHashField("row", "vector", 2, b"data", 90)
            with CommandClient(f"127.0.0.1:{port}") as client:
                for _ in range(2):
                    reply = client.batch_execute(3, [command], load_version=17, acknowledge_only=True)
                    assert reply.status.ok
                    assert reply.HasField("acknowledged_count") == ack_supported
            methods = ["ack", "ack"] if ack_supported else ["ack", "checked", "checked"]
            assert [method for method, _ in received] == methods
            expected = pb.BatchExecuteRequest(shard_id=3, load_version=17, commands=[command.legacy_command()])
            assert all(request == expected for _, request in received)
        finally:
            server.stop(0).wait()


@pytest.mark.parametrize("reply", ["valid", "unsupported", "missing_status"])
def test_streamed_http_cache_upload_preserves_fencing_and_reports_transport_errors(monkeypatch, reply):
    from unittest.mock import MagicMock
    from temporalstore_sdk import cache_upload

    if not hasattr(pb, "CacheInlineHttpUpload"):
        pytest.skip("streamed cache upload bindings unavailable")
    connection = Mock()
    factory = Mock(return_value=connection)
    monkeypatch.setattr(cache_upload, "HTTPConnection", factory)
    response = MagicMock()
    response.__enter__.return_value = response
    response.status = 404 if reply == "unsupported" else 200
    expected = pb.BatchExecuteResponse(
        status=pb.Status(ok=True),
        responses=[pb.CommandResponse(status=pb.Status(ok=True), count=1)] * 2,
    )
    response.read.return_value = expected.SerializeToString() if reply == "valid" else b""
    connection.getresponse.return_value = response
    upload = cache_upload.StreamedHttpCacheUpload()
    commands = [CacheInsert("first", memoryview(b"payload"), 10), CacheInsert("empty", memoryview(b""), None)]
    try:
        if reply == "valid":
            assert upload.upload("127.0.0.1:7000", 5, 0, commands, 1.0) == expected
        else:
            with pytest.raises(grpc.RpcError) as error:
                upload.upload("127.0.0.1:7000", 5, 0, commands, 1.0)
            code = grpc.StatusCode.UNIMPLEMENTED if reply == "unsupported" else grpc.StatusCode.UNAVAILABLE
            assert error.value.code() == code
        connection.putrequest.assert_called_once_with(
            "POST", "/batch_insert_cache_protobuf", skip_accept_encoding=True,
        )
        wire = b"".join(call.args[0] for call in connection.send.call_args_list)
        sent = pb.CacheInlineHttpUpload.FromString(wire)
        assert sent.offer.route.shard_id == 5
        assert sent.offer.route.HasField("load_version") and sent.offer.route.load_version == 0
        assert [row.insert.key for row in sent.offer.rows] == ["first", "empty"]
        assert sent.offer.rows[0].insert.ttl_ms == 10
        assert list(sent.values) == [b"payload", b""]
    finally:
        upload.close()
