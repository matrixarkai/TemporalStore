# SPDX-License-Identifier: Apache-2.0
"""Negotiated cache uploads with a bounded history of confirmed keys."""

from collections import OrderedDict
from queue import SimpleQueue
from threading import Lock

from temporalstore.v1 import temporalstore_pb2 as pb

from .cache_wire import CacheInsert, _length_field, _varint


class NegotiatedCacheUpload:
    _CHUNK_BYTES = 512 * 1024
    _HISTORY_SIZE = 4096

    def __init__(self, channel):
        service = pb.DESCRIPTOR.services_by_name["TemporalStoreService"]
        if "NegotiateCacheUpload" not in service.methods_by_name:
            raise ValueError("negotiated cache upload protobuf bindings are missing")
        self._rpc = channel.stream_stream(
            f"/{service.full_name}/NegotiateCacheUpload",
            response_deserializer=pb.CacheUploadResponse.FromString,
        )
        self._history = OrderedDict()
        self._lock = Lock()

    def plan(self, shard_id, load_version, commands):
        if load_version is None or not 1 < len(commands) <= 256:
            return None
        if not all(isinstance(command, CacheInsert) for command in commands):
            return None
        keys = tuple((shard_id, load_version, command.key) for command in commands)
        if len(set(keys)) != len(keys):
            return None
        sizes = tuple(command.value.nbytes for command in commands)
        total = sum(sizes)
        if total < 8 * 1024 * 1024:
            return None
        with self._lock:
            inline = tuple(key not in self._history for key in keys)
        send_bytes = sum(size for size, send in zip(sizes, inline, strict=True) if send)
        return keys, inline, send_bytes <= total // 2

    def remember(self, keys, result):
        if not result.status.ok or len(result.responses) != len(keys):
            return
        with self._lock:
            for key, row in zip(keys, result.responses, strict=True):
                if row.status.ok:
                    self._history[key] = None
                    self._history.move_to_end(key)
            while len(self._history) > self._HISTORY_SIZE:
                self._history.popitem(last=False)

    def upload(self, shard_id, load_version, commands, inline, timeout):
        route = pb.CacheUploadFrame.Route(shard_id=shard_id, load_version=load_version)
        offer = pb.CacheUploadRequest.Offer(route=route)
        for command, send in zip(commands, inline, strict=True):
            row = offer.rows.add(inline_value=send)
            row.insert.key = command.key
            row.insert.value_bytes = command.value.nbytes
            if command.ttl_ms is not None:
                row.insert.ttl_ms = command.ttl_ms
        requests = SimpleQueue()
        supplied = {i for i, send in enumerate(inline) if send}

        def fragments(positions):
            for i in positions:
                value = commands[i].value.cast("B")
                index_field = b"\x08" + _varint(i) if i else b""
                for start in range(0, value.nbytes, self._CHUNK_BYTES):
                    data = value[start:start + self._CHUNK_BYTES]
                    data_field = _length_field(2, data.nbytes)
                    size = len(index_field) + len(data_field) + data.nbytes
                    yield b"".join((_length_field(2, size), index_field, data_field, data))

        def frames():
            yield pb.CacheUploadRequest(offer=offer).SerializeToString()
            yield from fragments(i for i, send in enumerate(inline) if send)
            while (positions := requests.get()) is not None:
                yield from fragments(positions)

        call = self._rpc(frames(), timeout=timeout)
        try:
            for response in call:
                part = response.WhichOneof("part")
                if part == "result":
                    if next(call, None) is not None:
                        raise RuntimeError("extra response after negotiated cache upload result")
                    return response.result
                if part != "need_values":
                    raise RuntimeError("invalid negotiated cache upload response")
                positions = tuple(response.need_values.row_indexes)
                if (not positions or tuple(sorted(set(positions))) != positions
                        or positions[-1] >= len(commands)
                        or any(i in supplied or not commands[i].value.nbytes for i in positions)):
                    raise RuntimeError("invalid negotiated cache upload payload request")
                supplied.update(positions)
                requests.put(positions)
            raise RuntimeError("missing negotiated cache upload result")
        finally:
            requests.put(None)
            call.cancel()
