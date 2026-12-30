# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 MatrixArkAI
"""HTTP command client for a TemporalStore data node.

The data node serves shared-field hash read/write routes and atomic timestamp-conditioned hash
writes as protobuf (``POST /batch_hash_multi_get_protobuf``, ``/batch_hash_multi_set_protobuf``,
``/batch_hash_timestamp_set_protobuf`` and ``/batch_hash_timestamp_set_interleaved_protobuf``),
plus JSON ``POST /execute``, ``POST /batch_execute`` and ``POST /batch_write`` routes for every
other command. They take a shard id and one or more command documents; ``Command`` is a
serde-tagged enum whose ``kind`` is the snake_case variant name.

Two asymmetries in that wire format are load-bearing for anyone measuring it,
so they are stated here rather than discovered later:

* **The hash routes carry values as bytes.** A protobuf ``bytes`` field avoids base64 expansion for
  long feature values; the generic command routes still carry them in the JSON byte encoding.
* **JSON compatibility payloads use the established byte encodings.**
  :func:`decode_bytes` accepts base64 strings and the older decimal-array
  response shape, so clients can read responses from every node version.
"""

from __future__ import annotations

import base64
import binascii
import http.client
import json
from itertools import chain
import threading
from typing import Any, Dict, Iterator, List, Optional, Protocol, Sequence, Tuple, Union

from . import _wire


class _SizedHttpBody(Protocol):
    def __len__(self) -> int: ...
    def __iter__(self) -> Iterator[bytes]: ...


_PROTOBUF = "application/x-protobuf"
_HASH_GET_ROUTE = "/batch_hash_multi_get_protobuf"
_HASH_SET_ROUTE = "/batch_hash_multi_set_protobuf"
_HASH_TIMESTAMP_ROUTE = "/batch_hash_timestamp_set_protobuf"
_HASH_TIMESTAMP_INTERLEAVED_ROUTE = "/batch_hash_timestamp_set_interleaved_protobuf"

__all__ = [
    "TemporalStoreCommandError",
    "TemporalStoreClient",
    "decode_bytes",
    "encode_bytes",
]

_READ_ONLY_COMMAND_KINDS = frozenset({
    "common_exists", "string_get", "string_len", "hash_get", "hash_multi_get", "set_members", "set_scan",
    "feature_query", "feature_query_filtered", "feature_agg_query",
    "feature_proto_agg_query", "sequence_query", "window_reduce_rank",
})
_CLOSED_CONNECTION_ERRORS = (
    BrokenPipeError, ConnectionResetError, ConnectionAbortedError,
    http.client.RemoteDisconnected, http.client.CannotSendRequest,
    http.client.ResponseNotReady, http.client.IncompleteRead,
)


class TemporalStoreCommandError(RuntimeError):
    """A command reached the node and the node refused it.

    Carries the refusal's ``code`` so a caller can tell a bad request from a
    shard that is not loaded, instead of matching on message text.
    """

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


def encode_bytes(value: bytes) -> str:
    """Encode a payload for the JSON-compatible command routes."""
    return base64.b64encode(value).decode("ascii")


def decode_bytes(value: Union[None, str, Sequence[int]]) -> Optional[bytes]:
    """Decode either payload shape the command surface may answer with.

    ``None`` is a real answer -- a field that is absent from a hash -- and is
    passed through rather than turned into empty bytes, because Feast
    distinguishes "no value" from "a value that is zero bytes long".
    """
    if value is None:
        return None
    if isinstance(value, str):
        return binascii.a2b_base64(value) if type(value) is str else base64.b64decode(value)
    return bytes(value)


def _required_binary(value: Any) -> bytes:
    if type(value) is bytes:
        return value
    decoded = decode_bytes(value)
    if decoded is None:
        raise TypeError("required byte payload is null")
    return decoded


def _history_base64_is_smaller(value: bytes) -> bool:
    size = len(value)
    if size == 3 or size >= 5:
        return True
    if size == 2 or size == 4:
        # Base64 wins when decimal bytes need at least two extra digits.
        extra_digits = 0
        for byte in value:
            extra_digits += (byte >= 10) + (byte >= 100)
            if extra_digits >= 2:
                return True
    return False


def _json_command(command: Dict[str, Any], history_base64_json: bool = False) -> Dict[str, Any]:
    """Return one command in the established JSON byte encoding."""
    encoded = dict(command)
    kind = encoded.get("kind")
    if kind in {"hash_multi_set", "hash_multi_set_with_ttl", "hash_multi_set_if_timestamp_older"}:
        encoded["entries"] = [
            (name, encode_bytes(_required_binary(value)))
            for name, value in encoded.get("entries", [])
        ]
    elif kind in {"string_set", "string_set_ex", "string_set_conditional", "hash_set"}:
        encoded["value"] = encode_bytes(_required_binary(encoded["value"]))
    elif kind in {"set_add", "set_remove", "zset_add", "zset_score", "zset_remove"}:
        encoded["member"] = encode_bytes(_required_binary(encoded["member"]))
    elif kind == "set_add_many":
        encoded["members"] = [encode_bytes(_required_binary(member)) for member in encoded["members"]]
    elif kind == "set_scan":
        encoded["after"] = encode_bytes(_required_binary(encoded["after"]))
    elif kind in {"feature_append", "feature_append_with_ttl", "feature_append_with_policy", "feature_replace"}:
        points = []
        for point in encoded.get("points", []):
            value = _required_binary(point["value"])
            encoded_value = (
                encode_bytes(value) if history_base64_json and _history_base64_is_smaller(value)
                else list(value)
            )
            points.append({**point, "value": encoded_value})
        encoded["points"] = points
    return encoded


class _BinaryProjectionRows(list):
    """Projection rows decoded to bytes or None by the transport."""

    __slots__ = ()


class TemporalStoreClient:
    """A keep-alive HTTP client for one TemporalStore data node.

    One connection is held per thread. Feast's serving path is synchronous and
    usually single-threaded per request, so a per-thread connection avoids both
    a lock on the hot path and a fresh TCP handshake per read -- a handshake
    costs more than the read it would carry.
    """

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 17102,
        shard_id: int = 1,
        timeout_seconds: float = 10.0,
        max_batch_commands: int = 512,
        max_batch_request_bytes: int = 4 * 1024 * 1024,
        max_write_batch_commands: Optional[int] = None,
        max_async_read_batches: int = 1,
        *,
        history_base64_json: bool = False,
        max_async_read_batch_commands: Optional[int] = None,
    ) -> None:
        write_batch_commands = (
            max_batch_commands
            if max_write_batch_commands is None
            else max_write_batch_commands
        )
        if (
            max_batch_commands < 1
            or write_batch_commands < 1
            or max_batch_request_bytes < 1
        ):
            raise ValueError("batch limits must be positive")
        if (isinstance(max_async_read_batches, bool)
                or not isinstance(max_async_read_batches, int)
                or not 1 <= max_async_read_batches <= 32):
            raise ValueError("async read batch concurrency must be between 1 and 32")
        self.host = host
        self.port = port
        self.shard_id = shard_id
        self.timeout_seconds = timeout_seconds
        self.max_batch_commands = max_batch_commands
        self.max_write_batch_commands = write_batch_commands
        self.max_batch_request_bytes = max_batch_request_bytes
        if (max_async_read_batch_commands is not None
                and (type(max_async_read_batch_commands) is not int or max_async_read_batch_commands < 1)):
            raise ValueError("async read batch command limit must be a positive integer")
        self.max_async_read_batches = max_async_read_batches
        self.max_async_read_batch_commands = max_async_read_batch_commands
        self._history_base64_json = history_base64_json
        self._local = threading.local()
        # EVERY connection this client ever opened, not just this thread's.
        # `threading.local` is the right place to KEEP a connection and the
        # wrong place to find one from another thread, so `close()` could only
        # ever release the socket belonging to whoever happened to call it.
        # Worker-backed methods may open sockets on executor threads, so the
        # caller closing the store need not be the thread holding the
        # connections. This registry is what
        # makes `close()` mean closed.
        self._all_connections: List[http.client.HTTPConnection] = []
        self._registry_lock = threading.Lock()
        self._async_lock = threading.Lock()
        self._async_read_transport = None
        self._async_read_available: Optional[bool] = None
        self._batch_write_supported: Optional[bool] = None
        # Each route is probed once. `None` means not yet tried, `False` means the node answered
        # 404 before applying anything and the caller falls back to the JSON command routes.
        self._shared_field_read_supported: Optional[bool] = None
        self._shared_field_write_supported: Optional[bool] = None
        self._shared_field_ttl_write_supported: Optional[bool] = None
        self._conditional_shared_field_write_supported: Optional[bool] = None
        self._conditional_shared_field_ttl_write_supported: Optional[bool] = None
        self._interleaved_conditional_write_supported: Optional[bool] = None

    def timestamp_prefetch_preferred(self, rows=None) -> bool:
        """Use recent stale counts and a bounded sample of the current batch."""
        if getattr(self._local, "prefer_timestamp_prefetch", False):
            return True
        if (not getattr(self._local, "wide_prefetch_candidate", False)
                or rows is None or len(rows) < 8):
            return False
        wide_rows = 0
        for index in range(4):
            values = rows[index * len(rows) // 4][1]
            wide_rows += sum(value.ByteSize() for value in values.values()) >= 4096
        return wide_rows >= 3

    def observe_timestamp_dedup(self, total_rows: int, skipped_rows: int) -> None:
        """Keep a routing hint, never cached timestamps or feature values."""
        if total_rows <= 0 or skipped_rows < 0 or skipped_rows > total_rows:
            return
        self._local.wide_prefetch_candidate = total_rows >= 8 and skipped_rows * 2 >= total_rows
        if total_rows >= 8 and skipped_rows * 4 >= total_rows * 3:
            self._local.prefer_timestamp_prefetch = True
        elif skipped_rows * 4 <= total_rows:
            self._local.prefer_timestamp_prefetch = False

    # -- connection handling -------------------------------------------------

    def _connection(self) -> http.client.HTTPConnection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = http.client.HTTPConnection(
                self.host, self.port, timeout=self.timeout_seconds
            )
            self._local.conn = conn
            # The lock is taken only when a thread opens its FIRST connection,
            # never on the hot path.
            with self._registry_lock:
                self._all_connections.append(conn)
        return conn

    def _forget(self, conn: http.client.HTTPConnection) -> None:
        with self._registry_lock:
            try:
                self._all_connections.remove(conn)
            except ValueError:
                pass

    def _drop_connection(self) -> None:
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
            self._forget(conn)
            self._local.conn = None

    def close(self) -> None:
        """Close blocking connections and initiate async pool shutdown.

        Idempotent, and safe to call from a thread that never issued a request.
        Clearing the thread-local registry makes the next call open a fresh
        connection. Known read-only requests also reconnect once when a pooled
        socket closes; writes are never automatically resent.
        Await aclose() instead when async shutdown must complete before returning.
        """
        with self._registry_lock:
            connections = list(self._all_connections)
            self._all_connections.clear()
        for conn in connections:
            try:
                conn.close()
            except Exception:
                pass
        self._local = threading.local()

        with self._async_lock:
            transport, self._async_read_transport = self._async_read_transport, None
        if transport is not None:
            transport.close()

    async def aclose(self) -> None:
        """Release blocking connections and await all loop-owned read pools."""
        with self._async_lock:
            transport = self._async_read_transport
        self.close()
        if transport is not None:
            await transport.aclose()

    def _get_async_read_transport(self):
        from .async_transport import AsyncReadTransport

        with self._async_lock:
            if self._async_read_available is None:
                self._async_read_available = AsyncReadTransport.available()
            if not self._async_read_available:
                return None
            if self._async_read_transport is None:
                self._async_read_transport = AsyncReadTransport(
                    self.host, self.port, self.timeout_seconds,
                    max_pending_bytes=max(64 * 1024 * 1024, self.max_batch_request_bytes),
                )
            return self._async_read_transport

    def _request_encoded(
        self, path: str, body: Union[bytes, bytearray, _wire.ChunkedProtobufBody], content_type: str = "application/json"
    ) -> bytes:
        headers = {"Content-Type": content_type, "Content-Length": str(len(body))}
        # A timeout can happen after the server applied a write but before its
        # response arrives. Do not resend an ambiguous request: FeatureAppend
        # and other commands are not generally idempotent.
        conn = self._connection()
        try:
            conn.request("POST", path, body=body, headers=headers)
            response = conn.getresponse()
            raw = response.read() if response.status == 200 else response.read(2048)
        except (http.client.HTTPException, OSError):
            self._drop_connection()
            raise
        if response.status != 200:
            self._drop_connection()
            raise TemporalStoreCommandError(
                f"http_{response.status}", raw.decode("utf-8", "replace")[:512]
            )
        return raw

    def _request_read_encoded(
        self, path: str, body: Union[bytes, bytearray], content_type: str = "application/json"
    ) -> bytes:
        try:
            return self._request_encoded(path, body, content_type)
        except _CLOSED_CONNECTION_ERRORS:
            self._drop_connection()
        # Leave the handler before retrying so IncompleteRead releases its partial body.
        return self._request_encoded(path, body, content_type)

    def _post_encoded(self, path: str, body: Union[bytes, bytearray]) -> Dict[str, Any]:
        return json.loads(self._request_encoded(path, body))

    def _post_read_encoded(self, path: str, body: Union[bytes, bytearray]) -> Dict[str, Any]:
        try:
            return self._post_encoded(path, body)
        except _CLOSED_CONNECTION_ERRORS:
            self._drop_connection()
        return self._post_encoded(path, body)

    def _post(self, path: str, document: Dict[str, Any]) -> Dict[str, Any]:
        body = json.dumps(document, separators=(",", ":")).encode("utf-8")
        if path == "/execute" and document.get("command", {}).get("kind") in _READ_ONLY_COMMAND_KINDS:
            return self._post_read_encoded(path, body)
        return self._post_encoded(path, body)

    # -- commands ------------------------------------------------------------

    @staticmethod
    def _unwrap(execute_response: Dict[str, Any]) -> Dict[str, Any]:
        status = execute_response.get("status") or {}
        if not status.get("ok", False):
            raise TemporalStoreCommandError(
                status.get("code", "unknown"), status.get("message", "")
            )
        return execute_response.get("response") or {}

    def execute(self, command: Dict[str, Any]) -> Dict[str, Any]:
        """Run one command and return its ``CommandResponse`` document."""
        return self._unwrap(
            self._post("/execute", {"shard_id": self.shard_id, "command": command})
        )

    def batch_execute(self, commands: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Run commands in bounded, ordered batches.

        Returns one ``CommandResponse`` per command, positionally aligned with
        ``commands``. An empty list is answered without a round trip: the node
        would accept it, but a caller that batched nothing wants nothing.
        """
        if not commands:
            return []
        results: List[Dict[str, Any]] = []
        for responses in self._iter_batch_responses(commands):
            results.extend(responses)
        return results

    def _iter_batch_responses(self, commands: List[Dict[str, Any]]) -> Iterator[List[Dict[str, Any]]]:
        for chunk, body in self._encoded_batches(commands, self.max_batch_commands):
            yield self._batch_once_json(chunk, body)

    def batch_feature_aggregates(self, commands: List[Dict[str, Any]]) -> List[int]:
        """Decode aggregate values without retaining prior response batches."""
        execute = self.batch_execute
        batches = (
            self._iter_batch_responses(commands)
            if getattr(execute, "__func__", None) is TemporalStoreClient.batch_execute
            else (execute(commands),)
        )
        values = []
        for responses in batches:
            for response in responses:
                if response.get("kind") != "aggregate":
                    raise ValueError("unexpected feature aggregate response")
                values.append(int(response["value"]))
            del responses
        return values

    _projection_rows_type = list

    def batch_hash_multi_get(
        self, keys: List[str], fields: List[str]
    ) -> List[List[Any]]:
        """Read one field projection from many hashes with shared wire metadata.

        Feature serving asks for the same fields from every entity. Sending
        that projection once avoids repeating every field name in every
        command. A node without the shared-field route falls back once to
        established command batches.
        """
        if self._projection_rows_type is not list:
            return self._projection_rows_type(self._iter_shared_hash_reads(keys, fields))
        if not keys or self._shared_field_read_supported is False:
            return list(self._iter_shared_hash_reads(keys, fields))

        binary = False

        def mark_binary():
            nonlocal binary
            binary = True

        rows = _BinaryProjectionRows(self._iter_shared_hash_reads(keys, fields, mark_binary=mark_binary))
        return rows if binary else list(rows)

    def iter_hash_multi_get(self, keys: List[str], fields: List[str]) -> Iterator[List[Any]]:
        """Yield validated rows in request order, retaining one decoded batch."""
        if getattr(self.batch_hash_multi_get, "__func__", None) is not TemporalStoreClient.batch_hash_multi_get:
            yield from self.batch_hash_multi_get(keys, fields)
        else:
            yield from self._iter_shared_hash_reads(keys, fields)

    def _iter_shared_hash_reads(
        self, keys: List[str], fields: List[str], *, mark_binary=None,
    ) -> Iterator[List[Any]]:
        if not keys:
            return
        if self._shared_field_read_supported is not False:
            yielded = False
            try:
                for chunk, body in self._shared_field_read_batches(keys, fields):
                    raw = self._request_read_encoded(_HASH_GET_ROUTE, body, _PROTOBUF)
                    rows = self._decode_hash_read_response(raw, len(chunk))
                    del raw
                    yielded = True
                    yield from rows
                    del rows
            except TemporalStoreCommandError as error:
                if error.code != "http_404" or yielded:
                    raise
                self._shared_field_read_supported = False
            except _wire.WireError as error:
                raise TemporalStoreCommandError(
                    "invalid_binary_response", str(error)
                ) from error
            else:
                self._shared_field_read_supported = True
                if mark_binary is not None:
                    mark_binary()
                return

        yield from (
            response.get("values") or []
            for response in self.batch_execute(
                [
                    {"kind": "hash_multi_get", "key": key, "fields": fields}
                    for key in keys
                ]
            )
        )

    async def batch_hash_multi_get_async(self, keys: List[str], fields: List[str]) -> List[List[Any]]:
        """Read shared projections without occupying one worker per socket."""
        import asyncio
        from .async_transport import AsyncReadClosedError, AsyncReadHttpError, AsyncReadLimitError

        if not keys:
            return []
        if self._shared_field_read_supported is False:
            return await asyncio.to_thread(self.batch_hash_multi_get, keys, fields)
        transport = self._get_async_read_transport()
        if transport is None:
            return await asyncio.to_thread(self.batch_hash_multi_get, keys, fields)
        results: List[List[Any]] = []
        progress = [False]
        try:
            async for decoded in self._read_hash_batches_async(
                transport, _HASH_GET_ROUTE, self._shared_field_read_batches(keys, fields),
                self._shared_field_read_supported is True, progress,
            ):
                results.extend(decoded)
        except AsyncReadHttpError as error:
            if error.status != 404 or progress[0]:
                raise TemporalStoreCommandError(f"http_{error.status}", str(error)) from error
            self._shared_field_read_supported = False
        except AsyncReadLimitError as error:
            raise TemporalStoreCommandError("async_read_overloaded", str(error)) from error
        except AsyncReadClosedError as error:
            raise TemporalStoreCommandError("client_closed", str(error)) from error
        except _wire.WireError as error:
            raise TemporalStoreCommandError("invalid_binary_response", str(error)) from error
        else:
            self._shared_field_read_supported = True
            return _BinaryProjectionRows(results)
        return await asyncio.to_thread(self.batch_hash_multi_get, keys, fields)

    async def _read_hash_batches_async(self, transport, path, batches,
                                      known_supported, progress):
        import asyncio
        from collections import deque
        from itertools import chain

        async def read_batch(chunk, body):
            raw = await transport.read(path, body)
            if len(raw) > 1024 * 1024:
                decoded = await asyncio.to_thread(self._decode_hash_read_response, raw, len(chunk))
            else:
                decoded = self._decode_hash_read_response(raw, len(chunk))
            # A later batch can finish before the first. Its success also forbids fallback.
            progress[0] = True
            return decoded

        batches = iter(batches)
        if not known_supported:
            first = next(batches, None)
            if first is None:
                return
            yield await read_batch(*first)
        if self.max_async_read_batches == 1:
            for chunk, body in batches:
                yield await read_batch(chunk, body)
            return
        first = next(batches, None)
        if first is None:
            return
        second = next(batches, None)
        if second is None:
            yield await read_batch(*first)
            return
        batches = iter(chain((first, second), batches))
        first = second = None
        pending = deque()
        pending_bytes = 0
        waiting = None
        try:
            while True:
                while len(pending) < self.max_async_read_batches:
                    if waiting is None:
                        waiting = next(batches, None)
                    if waiting is None:
                        break
                    size = len(waiting[1])
                    if pending and pending_bytes + size > self.max_batch_request_bytes:
                        break
                    pending.append((asyncio.create_task(read_batch(*waiting)), size))
                    pending_bytes += size
                    waiting = None
                if not pending:
                    break
                task, size = pending.popleft()
                rows = await task
                pending_bytes -= size
                yield rows
        finally:
            for task, _size in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*(task for task, _size in pending), return_exceptions=True)

    @staticmethod
    def _decode_hash_read_response(raw: bytes, expected_count: int) -> List[List[Any]]:
        envelope = _wire.decode_get_response(raw)
        status = envelope["status"]
        if not status["ok"]:
            raise TemporalStoreCommandError(
                status["code"] or "unknown", status["message"]
            )
        rows = envelope["rows"]
        if len(rows) != expected_count:
            raise TemporalStoreCommandError(
                "batch_length_mismatch",
                f"sent {expected_count} reads, got {len(rows)} rows",
            )
        errors = envelope["errors"]
        if errors:
            first = errors[0]
            item_status = first["status"]
            raise TemporalStoreCommandError(
                item_status["code"] or "unknown",
                f"read {first['index']}: {item_status['message']}",
            )
        return rows

    def _bounded_body(self, build, encoded_upper_bound: int) -> Optional[bytes]:
        """Encode a whole request in one piece when the producer already bounded it.

        ``None`` means the caller must chunk: the bound alone exceeds the request limit, or the
        body turned out larger than the limit.
        """
        if encoded_upper_bound > self.max_batch_request_bytes:
            return None
        body = build()
        return body if len(body) <= self.max_batch_request_bytes else None

    def _chunked_bodies(self, items, prefix: bytes, suffix: bytes, encode_item, max_items: int):
        """Split rows into bodies that respect the row and request-size limits.

        A body owns one buffer. Add the suffix before yielding it, then begin
        the next body with a new buffer so callers can retain completed batches.
        """
        chunk: List[Any] = []
        body = bytearray(prefix)
        for item in items:
            encoded = encode_item(item)
            contiguous = isinstance(encoded, bytes)
            length = len(encoded) if contiguous else sum(map(len, encoded))
            if chunk and (
                len(chunk) >= max_items or len(body) + length + len(suffix) > self.max_batch_request_bytes
            ):
                body.extend(suffix)
                yield chunk, body
                chunk = []
                body = bytearray(prefix)
            chunk.append(item)
            if contiguous:
                body.extend(encoded)
            else:
                for part in encoded:
                    body.extend(part)
        if chunk:
            body.extend(suffix)
            yield chunk, body

    def _shared_field_read_batches(
        self, keys: List[str], fields: List[str]
    ) -> Iterator[Tuple[List[str], Union[bytes, bytearray]]]:
        if len(keys) <= self.max_batch_commands:
            encoded_upper_bound = (
                128
                + 4 * sum(map(len, keys))
                + 5 * len(keys)
                + 4 * sum(map(len, fields))
                + 5 * len(fields)
            )
            body = self._bounded_body(
                lambda: _wire.encode_get_request(self.shard_id, keys, fields),
                encoded_upper_bound,
            )
            if body is not None:
                yield keys, body
                return
        prefix = _wire.encode_get_request(self.shard_id, (), ())
        suffix = _wire.encode_get_request(0, (), fields)
        max_commands = self.max_batch_commands
        if type(max_commands) is int and 0 < max_commands < len(keys):
            # One tag, up to ten length bytes, and at most four bytes per character.
            available = self.max_batch_request_bytes - len(prefix) - len(suffix)
            max_key_chars = (available // max_commands - 11) // 4
            if all(type(key) is str and len(key) <= max_key_chars for key in keys):
                for offset in range(0, len(keys), max_commands):
                    chunk = keys[offset:offset + max_commands]
                    yield chunk, b"".join(chain((prefix,), map(_wire.encode_get_key, chunk), (suffix,)))
                return
        # A read key always yields one contiguous field. Accumulate it directly
        # and slice the original keys only when a request boundary is reached.
        encode_key = _wire.encode_get_key
        suffix_size = len(suffix)
        start = 0
        body = bytearray(prefix)
        for index, key in enumerate(keys):
            encoded = encode_key(key)
            if index > start and (
                index - start >= max_commands
                or len(body) + len(encoded) + suffix_size > self.max_batch_request_bytes
            ):
                body.extend(suffix)
                yield keys[start:index], body
                start = index
                body = bytearray(prefix)
            body.extend(encoded)
        if start < len(keys):
            body.extend(suffix)
            yield keys[start:], body

    def batch_hash_multi_set(
        self,
        fields: List[str],
        rows: List[Tuple[str, List[bytes]]],
        request_upper_bound: Optional[int] = None,
        ttl_ms: Optional[int] = None,
    ) -> None:
        """Write one field projection to many hashes with shared wire metadata.

        Nodes without the shared-field route fall back once to the regular write
        batch. A transport failure after any chunk is never retried:
        the server may already have applied that chunk.
        The request size hint lets a row producer reuse size work it already
        performed and encode a bounded single chunk directly.
        """
        if not rows:
            return
        capability = (
            self._shared_field_ttl_write_supported
            if ttl_ms is not None
            else self._shared_field_write_supported
        )
        if capability is not False:
            applied_any = False
            try:
                for chunk, body in self._shared_field_write_batches(
                    fields, rows, request_upper_bound, ttl_ms
                ):
                    raw = self._request_encoded(_HASH_SET_ROUTE, body, _PROTOBUF)
                    self._check_write_count(_wire.decode_write_outcome(raw), len(chunk))
                    applied_any = True
            except TemporalStoreCommandError as error:
                fallback_codes = {"http_404", "compact_ttl_write_unavailable"}
                if error.code not in fallback_codes or applied_any:
                    raise
                if ttl_ms is not None:
                    self._shared_field_ttl_write_supported = False
                else:
                    self._shared_field_write_supported = False
            except _wire.WireError as error:
                raise TemporalStoreCommandError(
                    "invalid_binary_response", str(error)
                ) from error
            else:
                if ttl_ms is not None:
                    self._shared_field_ttl_write_supported = True
                else:
                    self._shared_field_write_supported = True
                return

        kind = "hash_multi_set_with_ttl" if ttl_ms is not None else "hash_multi_set"
        commands = [
            {
                "kind": kind,
                "key": key,
                "entries": list(zip(fields, values)),
                **({"ttl_ms": ttl_ms} if ttl_ms is not None else {}),
            }
            for key, values in rows
        ]
        self.batch_write(commands)

    def batch_hash_timestamp_set(
        self,
        fields: List[str],
        timestamp_field: str,
        rows: List[Tuple[str, int, int, List[bytes]]],
        request_upper_bound: Optional[int] = None,
        ttl_ms: Optional[int] = None,
    ) -> Optional[Tuple[int, int]]:
        """Write timestamp-conditioned rows through the atomic batch route."""
        return self._batch_hash_timestamp_set(
            fields, timestamp_field, rows, request_upper_bound, ttl_ms, False
        )

    def batch_hash_timestamp_set_interleaved(
        self,
        fields: List[str],
        timestamp_field: str,
        rows: List[Tuple[str, int, int, List[bytes]]],
        request_upper_bound: Optional[int] = None,
        ttl_ms: Optional[int] = None,
    ) -> Optional[Tuple[int, int]]:
        """Keep rows atomic, allow readers between groups, and await durability.

        A failed call may have applied a prefix. Only an unattempted route-level
        404 permits fallback; an application error or unknown result does not.
        """
        return self._batch_hash_timestamp_set(
            fields, timestamp_field, rows, request_upper_bound, ttl_ms, True
        )

    def _batch_hash_timestamp_set(
        self,
        fields: List[str],
        timestamp_field: str,
        rows: List[Tuple[str, int, int, List[bytes]]],
        request_upper_bound: Optional[int] = None,
        ttl_ms: Optional[int] = None,
        interleaved: bool = False,
    ) -> Optional[Tuple[int, int]]:
        """Atomically write rows whose stored timestamp is older.

        ``None`` means the node does not expose the route and no row was
        attempted. Once any chunk receives a response, later failures are
        surfaced because retrying could overwrite rows twice.
        The request size hint enables direct encoding when the producer has
        already bounded the complete request.
        """
        if not rows:
            return (0, 0)
        if interleaved and self._interleaved_conditional_write_supported is False:
            interleaved = False
        capability = (
            self._interleaved_conditional_write_supported
            if interleaved
            else (
                self._conditional_shared_field_ttl_write_supported
                if ttl_ms is not None
                else self._conditional_shared_field_write_supported
            )
        )
        if capability is False:
            return None

        processed_any = False
        applied = 0
        skipped = 0
        try:
            for chunk, body in self._shared_timestamp_write_batches(
                fields, timestamp_field, rows, request_upper_bound, ttl_ms
            ):
                path = (
                    _HASH_TIMESTAMP_INTERLEAVED_ROUTE
                    if interleaved
                    else _HASH_TIMESTAMP_ROUTE
                )
                raw = self._request_encoded(path, body, _PROTOBUF)
                processed_any = True
                envelope = _wire.decode_conditional_outcome(raw)
                status = envelope.get("status") or {}
                if not status.get("ok", False):
                    raise TemporalStoreCommandError(
                        status.get("code", "unknown"), status.get("message", "")
                    )
                errors = envelope.get("errors") or []
                if errors:
                    first = errors[0]
                    item_status = first.get("status") or {}
                    raise TemporalStoreCommandError(
                        item_status.get("code", "unknown"),
                        f"write {first.get('index', '?')}: "
                        f"{item_status.get('message', '')}",
                    )
                chunk_applied = int(envelope.get("applied", 0))
                chunk_skipped = int(envelope.get("skipped", 0))
                if chunk_applied + chunk_skipped != len(chunk):
                    raise TemporalStoreCommandError(
                        "batch_length_mismatch",
                        f"sent {len(chunk)} writes, got "
                        f"{chunk_applied + chunk_skipped} results",
                    )
                applied += chunk_applied
                skipped += chunk_skipped
        except TemporalStoreCommandError as error:
            if error.code != "http_404" or processed_any:
                raise
            if interleaved:
                self._interleaved_conditional_write_supported = False
                return self._batch_hash_timestamp_set(
                    fields, timestamp_field, rows, request_upper_bound, ttl_ms, False
                )
            if ttl_ms is None:
                self._conditional_shared_field_write_supported = False
            else:
                self._conditional_shared_field_ttl_write_supported = False
            return None
        except _wire.WireError as error:
            raise TemporalStoreCommandError(
                "invalid_binary_response", str(error)
            ) from error

        if interleaved:
            self._interleaved_conditional_write_supported = True
        elif ttl_ms is None:
            self._conditional_shared_field_write_supported = True
        else:
            self._conditional_shared_field_ttl_write_supported = True
        return applied, skipped

    def _shared_timestamp_write_batches(
        self,
        fields: List[str],
        timestamp_field: str,
        rows: List[Tuple[str, int, int, List[bytes]]],
        request_upper_bound: Optional[int] = None,
        ttl_ms: Optional[int] = None,
    ) -> Iterator[Tuple[List[Tuple[str, int, int, List[bytes]]], Union[bytes, bytearray]]]:
        wide_rows = request_upper_bound is not None and request_upper_bound > 512 * len(rows) * max(1, len(fields))
        if (
            request_upper_bound is not None
            and len(rows) <= self.max_write_batch_commands
        ):
            body = self._bounded_body(
                lambda: _wire.encode_timestamp_rows_request(self.shard_id, fields, timestamp_field, rows, ttl_ms)
                if wide_rows
                else _wire.encode_timestamp_request(
                    self.shard_id, fields, timestamp_field,
                    (_wire.encode_timestamp_row(*row) for row in rows), ttl_ms,
                ),
                request_upper_bound,
            )
            if body is not None:
                yield rows, body
                return
        encode_row = _wire._timestamp_row_parts if wide_rows else _wire.encode_timestamp_row
        yield from self._chunked_bodies(
            rows,
            _wire.encode_timestamp_request(self.shard_id, fields, timestamp_field, (), ttl_ms),
            b"",
            lambda row: encode_row(*row),
            self.max_write_batch_commands,
        )

    def _shared_field_write_batches(
        self,
        fields: List[str],
        rows: List[Tuple[str, List[bytes]]],
        request_upper_bound: Optional[int] = None,
        ttl_ms: Optional[int] = None,
    ) -> Iterator[Tuple[List[Tuple[str, List[bytes]]], Union[bytes, bytearray]]]:
        wide_rows = request_upper_bound is not None and request_upper_bound > 512 * len(rows) * max(1, len(fields))
        if (
            request_upper_bound is not None
            and len(rows) <= self.max_write_batch_commands
        ):
            body = self._bounded_body(
                lambda: _wire.encode_set_rows_request(self.shard_id, fields, rows, ttl_ms)
                if wide_rows
                else _wire.encode_set_request(
                    self.shard_id, fields, (_wire.encode_set_row(*row) for row in rows), ttl_ms,
                ),
                request_upper_bound,
            )
            if body is not None:
                yield rows, body
                return
        encode_row = _wire._set_row_parts if wide_rows else _wire.encode_set_row
        yield from self._chunked_bodies(
            rows,
            _wire.encode_set_request(self.shard_id, fields, ()),
            _wire.encode_set_request(0, (), (), ttl_ms) if ttl_ms is not None else b"",
            lambda row: encode_row(*row),
            self.max_write_batch_commands,
        )

    def _encoded_batches(
        self, commands: List[Dict[str, Any]], max_commands: int
    ) -> Iterator[Tuple[List[Dict[str, Any]], bytearray]]:
        chunk: List[Dict[str, Any]] = []
        prefix = (
            b'{"shard_id":'
            + str(self.shard_id).encode("ascii")
            + b',"commands":['
        )
        body = bytearray(prefix)
        encode = json.JSONEncoder(separators=(",", ":")).encode
        for command in commands:
            # Keep the exact encoding used for the request. Long feature values
            # dominate the body; encoding them again while building the envelope
            # doubles client CPU and temporary memory for no change on the wire.
            encoded = encode(_json_command(command, self._history_base64_json)).encode("utf-8")
            if chunk and (
                len(chunk) >= max_commands
                or len(body) + 1 + len(encoded) + 2
                > self.max_batch_request_bytes
            ):
                body.extend(b"]}")
                yield chunk, body
                chunk = []
                body = bytearray(prefix)
            if chunk:
                body.extend(b",")
            chunk.append(command)
            body.extend(encoded)
        if chunk:
            body.extend(b"]}")
            yield chunk, body

    def _batch_once_json(
        self,
        commands: List[Dict[str, Any]],
        body: Union[bytes, bytearray],
    ) -> List[Dict[str, Any]]:
        post = self._post_read_encoded if commands and all(
            command.get("kind") in _READ_ONLY_COMMAND_KINDS for command in commands
        ) else self._post_encoded
        envelope = post("/batch_execute", body)
        return self._decode_batch_envelope(envelope, commands)

    def _decode_batch_envelope(
        self, envelope: Dict[str, Any], commands: List[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        status = envelope.get("status") or {}
        if not status.get("ok", False):
            raise TemporalStoreCommandError(
                status.get("code", "unknown"), status.get("message", "")
            )
        responses = envelope.get("responses") or []
        if len(responses) != len(commands):
            # The batch is positional. A short answer silently shifts every
            # value onto the wrong entity, which reads as stale features rather
            # than as an error, so it is refused here instead.
            raise TemporalStoreCommandError(
                "batch_length_mismatch",
                f"sent {len(commands)} commands, got {len(responses)} responses",
            )
        return [self._unwrap(item) for item in responses]

    def batch_write(self, commands: List[Dict[str, Any]]) -> None:
        """Run write commands with a compact success count and sparse failures.

        A node without the write-only endpoint answers 404 before applying anything;
        that response is safe to fall back from to the regular batch endpoint. Other
        transport errors remain ambiguous and are never retried.
        """
        if not commands:
            return
        max_commands = self.max_write_batch_commands
        if self._batch_write_supported is False:
            max_commands = min(max_commands, self.max_batch_commands)
        for chunk, body in self._encoded_batches(
            commands, max_commands
        ):
            if self._batch_write_supported is not False:
                try:
                    envelope = self._post_encoded("/batch_write", body)
                except TemporalStoreCommandError as error:
                    if error.code != "http_404":
                        raise
                    self._batch_write_supported = False
                else:
                    self._batch_write_supported = True
                    self._check_write_envelope(envelope, chunk)
                    continue

            # Both endpoints accept the same JSON and use the same byte limit.
            if len(chunk) <= self.max_batch_commands:
                self._batch_once_json(chunk, body)
            else:
                for fallback_chunk, fallback_body in self._encoded_batches(
                    chunk, self.max_batch_commands
                ):
                    self._batch_once_json(fallback_chunk, fallback_body)

    def _check_write_envelope(
        self, envelope: Dict[str, Any], commands: List[Dict[str, Any]]
    ) -> None:
        self._check_write_count(envelope, len(commands))

    def _check_write_count(
        self, envelope: Dict[str, Any], expected_count: int
    ) -> None:
        status = envelope.get("status") or {}
        if not status.get("ok", False):
            raise TemporalStoreCommandError(
                status.get("code", "unknown"), status.get("message", "")
            )
        errors = envelope.get("errors") or []
        applied = int(envelope.get("applied", 0))
        if applied + len(errors) != expected_count:
            raise TemporalStoreCommandError(
                "batch_length_mismatch",
                f"sent {expected_count} writes, got {applied} successes and "
                f"{len(errors)} errors",
            )
        if errors:
            first = errors[0]
            item_status = first.get("status") or {}
            raise TemporalStoreCommandError(
                item_status.get("code", "unknown"),
                f"command {first.get('index', '?')}: "
                f"{item_status.get('message', '')}",
            )

    def health(self) -> bool:
        try:
            conn = self._connection()
            conn.request("GET", "/health")
            response = conn.getresponse()
            response.read()
            return response.status == 200
        except (http.client.HTTPException, OSError):
            self._drop_connection()
            return False
