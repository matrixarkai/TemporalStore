# SPDX-License-Identifier: Apache-2.0
import asyncio
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import grpc
import pytest
from temporalstore.v1.temporalstore_pb2_grpc import ProxyServiceServicer, add_ProxyServiceServicer_to_server
from temporalstore_sdk.cache_wire import HashWrite, WrappedHashField
from temporalstore_sdk import HashRead, MetadataError, ProxyCommandClient, ProxyTableClient, commands as pb


class EchoProxy(ProxyServiceServicer):
    def ProxyExecuteStream(self, requests, context):
        for request in requests:
            assert request.namespace_name == "kvcache"
            if request.table_name == "denied":
                yield pb.ProxyStreamEvent(status=pb.Status(code="proxy_account_denied"))
                continue
            if request.HasField("execute"):
                yield pb.ProxyStreamEvent(execute=pb.ExecuteResponse(
                    status=pb.Status(ok=True),
                    response=pb.CommandResponse(value=request.execute.command.string_set.value),
                ))
                continue
            results = [
                pb.CommandResponse(status=pb.Status(ok=True), value=command.string_set.value)
                for command in request.batch_execute.commands
            ]
            results[0].status.CopyFrom(pb.Status(code="raft_write_not_started"))
            yield pb.ProxyStreamEvent(
                status=results[0].status, batch_execute=pb.BatchExecuteResponse(responses=results),
            )


class UnaryEchoProxy(EchoProxy):
    def __init__(self):
        self.unary_calls = 0
        self.stream_calls = 0

    def ProxyExecute(self, request, context):
        self.unary_calls += 1
        if request.table_name == "unavailable":
            context.abort(grpc.StatusCode.UNAVAILABLE, "injected transport failure")
        return next(super().ProxyExecuteStream((request,), context))

    def ProxyExecuteStream(self, requests, context):
        self.stream_calls += 1
        yield from super().ProxyExecuteStream(requests, context)


@pytest.mark.parametrize("reply_kind", ["ack", "full", "wrong_count"])
def test_proxy_write_acknowledgement_preserves_legacy_failures(reply_kind):
    class WriteProxy(ProxyServiceServicer):
        calls = 0

        def ProxyExecute(self, request, context):
            self.calls += 1
            assert request.acknowledge_only
            assert len(request.batch_execute.commands) == 2
            reply = pb.BatchExecuteResponse(status=pb.Status(ok=True))
            if reply_kind == "full":
                reply.responses.add(status=pb.Status(ok=True))
                reply.responses.add(status=pb.Status(code="raft_write_not_started"))
            else:
                reply.acknowledged_count = 2 if reply_kind == "ack" else 1
            return pb.ProxyStreamEvent(status=reply.status, batch_execute=reply)

    with ThreadPoolExecutor(max_workers=1) as workers:
        server = grpc.server(workers)
        service = WriteProxy()
        add_ProxyServiceServicer_to_server(service, server)
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        proxy = ProxyCommandClient(f"127.0.0.1:{port}")
        try:
            with ProxyTableClient(SimpleNamespace(), proxy, "feast", "features") as table:
                writes = [pb.Command(hash_delete=pb.HashDelete(key=key, field="f")) for key in ("a", "b")]
                if reply_kind == "wrong_count":
                    with pytest.raises(MetadataError, match="invalid proxy write acknowledgement"):
                        table.batch_write_failures(writes)
                else:
                    failures = table.batch_write_failures(writes)
                    assert [item.status.code for item in failures] == (
                        ["raft_write_not_started"] if reply_kind == "full" else []
                    )
            assert service.calls == 1
        finally:
            proxy.close()
            server.stop(0).wait()


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("conditional", [False, True])
def test_proxy_shares_hash_write_fields_and_falls_back_once(compact, conditional):
    fields = ("view:_ts", "view:score", "view:region", "view:count")
    values = [b"ts", b"7", b"west", b"2"]
    writes = [
        HashWrite(fields, (
            pb.HashBatchTimestampRow(key=key, timestamp_seconds=-3, timestamp_nanos=6, values=values)
            if conditional else pb.HashBatchSetRow(key=key, values=values)
        ), 0, fields[0] if conditional else None)
        for key in ("a", "b")
    ]

    class HashProxy(ProxyServiceServicer):
        compact_calls = 0
        expanded_calls = 0

        def ProxyBatchHashWrite(self, request, context):
            self.compact_calls += 1
            if not compact:
                context.abort(grpc.StatusCode.UNIMPLEMENTED, "old proxy")
            assert (request.namespace_name, request.table_name) == ("feast", "features")
            kind = "conditional" if conditional else "unconditional"
            assert request.WhichOneof("write") == kind
            write = getattr(request, kind)
            assert tuple(write.fields) == fields and write.HasField("ttl_ms") and write.ttl_ms == 0
            assert list(write.rows) == [command.row for command in writes]
            if conditional:
                assert write.timestamp_field == fields[0]
            else:
                assert write.acknowledge_only
            return self.reply()

        def ProxyExecute(self, request, context):
            self.expanded_calls += 1
            assert list(request.batch_execute.commands) == [command.legacy_command() for command in writes]
            assert request.acknowledge_only == (not conditional)
            return self.reply()

        @staticmethod
        def reply():
            batch = pb.BatchExecuteResponse(status=pb.Status(ok=True))
            if not conditional and compact:
                batch.acknowledged_count = 2
            else:
                for value in (1, 0):
                    batch.responses.add(status=pb.Status(ok=True), integer=value)
            return pb.ProxyStreamEvent(status=batch.status, batch_execute=batch)

    with ThreadPoolExecutor(max_workers=1) as workers:
        server = grpc.server(workers)
        service = HashProxy()
        add_ProxyServiceServicer_to_server(service, server)
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        proxy = ProxyCommandClient(f"127.0.0.1:{port}")
        try:
            with ProxyTableClient(SimpleNamespace(), proxy, "feast", "features") as table:
                for _ in range(2):
                    if conditional:
                        assert [row.integer for row in table.batch_execute(writes)] == [1, 0]
                    else:
                        assert table.batch_write_failures(writes) == []
            assert service.compact_calls == (2 if compact else 1)
            assert service.expanded_calls == (0 if compact else 2)
        finally:
            proxy.close()
            server.stop(0).wait()


@pytest.mark.parametrize("service_type", [EchoProxy, UnaryEchoProxy])
def test_proxy_table_client_preserves_binary_and_partial_outcomes(service_type):
    metadata = SimpleNamespace(table_topology=lambda *_: SimpleNamespace(
        table_id=51, version=2, shards=(),
    ))
    with ThreadPoolExecutor(max_workers=2) as workers:
        server = grpc.server(workers)
        service = service_type()
        add_ProxyServiceServicer_to_server(service, server)
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        proxy = ProxyCommandClient(f"127.0.0.1:{port}")
        try:
            with ProxyTableClient(metadata, proxy, "kvcache", "model") as table:
                first = pb.Command(string_set=pb.StringSet(key="a", value=b"\x00\xff"))
                second = pb.Command(string_set=pb.StringSet(key="b", value=b"\x80\x00"))
                assert table.table_identity() == (51, None)
                assert table.execute(first).response.value == b"\x00\xff"
                results = table.batch_execute([first, second], timeout_seconds=2)
                assert [result.value for result in results] == [b"\x00\xff", b"\x80\x00"]
                assert results[0].status.code == "raft_write_not_started"
                assert results[1].status.ok
            with ProxyTableClient(metadata, proxy, "kvcache", "denied") as denied:
                with pytest.raises(MetadataError, match="proxy_account_denied"):
                    denied.batch_execute([first])
            if isinstance(service, UnaryEchoProxy):
                with ProxyTableClient(metadata, proxy, "kvcache", "unavailable") as unavailable:
                    with pytest.raises(grpc.RpcError) as error:
                        unavailable.execute(first)
                    assert error.value.code() == grpc.StatusCode.UNAVAILABLE
                assert service.unary_calls == 4
                assert service.stream_calls == 0
        finally:
            proxy.close()
            server.stop(0).wait()


@pytest.mark.parametrize("mode", ["compact", "expanded", "stream"])
@pytest.mark.parametrize("async_read", [False, True, "wire"])
def test_proxy_hash_projection_preserves_order_and_caches_unimplemented(mode, async_read):
    class ProjectionProxy(ProxyServiceServicer):
        compact_calls = 0
        expanded_calls = 0
        stream_calls = 0

        def ProxyBatchHashMultiGet(self, request, context):
            self.compact_calls += 1
            if mode != "compact":
                context.abort(grpc.StatusCode.UNIMPLEMENTED, "older proxy")
            assert (request.namespace_name, request.table_name) == ("feast", "features")
            assert list(request.fields) == ["value", "absent"]
            return self.reply(request.keys)

        def ProxyExecute(self, request, context):
            self.expanded_calls += 1
            if mode == "stream":
                context.abort(grpc.StatusCode.UNIMPLEMENTED, "stream-only proxy")
            return self.expanded_reply(request)

        def ProxyExecuteStream(self, requests, context):
            for request in requests:
                self.stream_calls += 1
                yield self.expanded_reply(request)

        def expanded_reply(self, request):
            assert (request.namespace_name, request.table_name) == ("feast", "features")
            projections = [command.hash_multi_get for command in request.batch_execute.commands]
            assert all(list(projection.fields) == ["value", "absent"] for projection in projections)
            return self.reply(projection.key for projection in projections)

        @staticmethod
        def reply(keys):
            return pb.ProxyStreamEvent(batch_execute=pb.BatchExecuteResponse(responses=[
                pb.CommandResponse(status=pb.Status(ok=True), values=[key.encode(), b""],
                                   values_present=b"\x01")
                for key in keys
            ]))

    with ThreadPoolExecutor(max_workers=2) as workers:
        server = grpc.server(workers)
        service = ProjectionProxy()
        add_ProxyServiceServicer_to_server(service, server)
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        proxy = ProxyCommandClient(f"127.0.0.1:{port}")
        try:
            with ProxyTableClient(SimpleNamespace(), proxy, "feast", "features") as table:
                reads = [HashRead(key, ("value", "absent")) for key in ("b", "a", "b")]
                for _ in range(2):
                    if async_read == "wire":
                        rows = asyncio.run(table.batch_project_wire_async(reads, lambda *_: None))
                    else:
                        rows = asyncio.run(table.batch_project_async(reads)) if async_read else table.batch_execute(reads)
                    assert [list(row.values) for row in rows] == [[b"b", b""], [b"a", b""], [b"b", b""]]
                    assert all(row.values_present == b"\x01" for row in rows)
            assert service.compact_calls == (2 if mode == "compact" else 1)
            assert service.expanded_calls == {"compact": 0, "expanded": 2, "stream": 1}[mode]
            assert service.stream_calls == (2 if mode == "stream" else 0)
        finally:
            proxy.close()
            server.stop(0).wait()


def test_wrapped_hash_write_falls_back_to_legacy_proxy_stream_once():
    class StreamOnlyProxy(ProxyServiceServicer):
        writes = 0

        def ProxyExecuteStream(self, requests, context):
            for request in requests:
                assert (request.namespace_name, request.table_name) == ("feast", "vectors")
                command, = request.batch_execute.commands
                assert command.hash_multi_set.key == "row"
                entry, = command.hash_multi_set.entries
                assert entry.field == "vector"
                assert pb.StringSet.FromString(entry.value).value == b"data"
                self.writes += 1
                yield pb.ProxyStreamEvent(batch_execute=pb.BatchExecuteResponse(
                    responses=[pb.CommandResponse(status=pb.Status(ok=True))],
                ))

    with ThreadPoolExecutor(max_workers=2) as workers:
        server = grpc.server(workers)
        service = StreamOnlyProxy()
        add_ProxyServiceServicer_to_server(service, server)
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        proxy = ProxyCommandClient(f"127.0.0.1:{port}")
        try:
            with ProxyTableClient(SimpleNamespace(), proxy, "feast", "vectors") as table:
                command = WrappedHashField("row", "vector", 2, b"data", None)
                assert table.batch_execute([command])[0].status.ok
                assert service.writes == 1
                assert not proxy._use_unary
        finally:
            proxy.close()
            server.stop(0).wait()
