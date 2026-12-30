# SPDX-License-Identifier: Apache-2.0
"""Optional Rust transport for direct, unencrypted cache read streams."""

import ctypes as c
import os
from itertools import chain
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
from threading import Lock
from time import monotonic

from temporalstore.v1 import temporalstore_pb2 as pb


class _Output(c.Structure):
    _fields_ = [("address", c.c_void_p), ("length", c.c_size_t)]


@lru_cache(maxsize=4)
def _library(path):
    try:
        lib = c.CDLL(path)
        lib.native_read_open.argtypes = [c.c_char_p, c.c_uint32, c.c_uint32, c.c_uint64]
        lib.native_read_open.restype = c.c_void_p
        lib.native_read_grouped.argtypes = [
            c.c_void_p, c.c_char_p, c.c_size_t, c.POINTER(_Output), c.c_size_t,
            c.c_uint64, c.POINTER(c.c_uint8), c.POINTER(c.c_size_t), c.c_size_t,
        ]
        lib.native_read_grouped.restype = c.c_int
        lib.native_read_close.argtypes = [c.c_void_p]
        lib.native_read_close.restype = None
        return lib
    except (AttributeError, OSError):
        return None


@lru_cache(maxsize=4)
def _routing_bucket_function(path):
    if not path or not os.path.isabs(path):
        return None
    lib = _library(path)
    function = getattr(lib, "temporalstore_routing_bucket", None)
    if function is not None:
        function.argtypes = [c.c_char_p, c.c_size_t]
        function.restype = c.c_uint32
    return function


def native_routing_path():
    path = os.environ.get("TEMPORALSTORE_NATIVE_CACHE_READER")
    return path if _routing_bucket_function(path) is not None else None


def routing_bucket(path, key):
    """Use the optional routing symbol from the configured native bridge."""
    function = _routing_bucket_function(path)
    if function is None:
        return None
    encoded = key.encode("utf-8")
    return function(encoded, len(encoded))


_NATIVE_READ_WORKERS = ThreadPoolExecutor(max_workers=8, thread_name_prefix="temporalstore-native-read")


def read_window(window, read_shard, *, parallel):
    if not parallel or len(window) == 1:
        return [read_shard(shard, rows) for shard, rows in window]
    futures = []
    try:
        for shard, rows in window:
            futures.append(_NATIVE_READ_WORKERS.submit(read_shard, shard, rows))
        return [future.result() for future in futures]
    finally:
        # A caller may reuse its buffers as soon as this call returns or raises.
        for future in futures:
            if not future.cancel():
                future.exception()


class NativeCacheRead:
    @classmethod
    def create(cls, target, credentials):
        path = os.environ.get("TEMPORALSTORE_NATIVE_CACHE_READER")
        if not path or credentials is not None or not os.path.isabs(path):
            return None
        lib = _library(path)
        return cls(lib, target) if lib is not None else None

    def __init__(self, lib, target):
        self._lib = lib
        self._target = target.encode()
        large_window = os.getenv("TEMPORALSTORE_NATIVE_CACHE_READ_LARGE_WINDOW") == "1"
        self._window = (16 if large_window else 4) << 20
        self._lock = Lock()
        self._handle = None
        self._closed = False

    def read(self, shard_id, commands, destinations, load_version, deadline, *, grouped=False):
        if grouped:
            widths = (c.c_size_t * len(destinations))(*(len(group) for group in destinations))
            destinations = list(chain.from_iterable(destinations))
        else:
            widths = (c.c_size_t * len(destinations))(*([1] * len(destinations)))
        # Keep exported buffers alive and pinned across the ctypes call.
        if any(not view.c_contiguous or view.itemsize != 1 for view in destinations):
            return None
        pins = [c.c_char.from_buffer(view) if view.nbytes else None for view in destinations]
        outputs = (_Output * len(pins))(*(
            _Output(c.addressof(pin) if pin is not None else 0, view.nbytes)
            for pin, view in zip(pins, destinations)
        ))
        request = pb.BatchExecuteRequest(shard_id=shard_id, commands=commands)
        if load_version is not None:
            request.load_version = load_version
        wire = request.SerializeToString()
        hits = (c.c_uint8 * len(outputs))()
        remaining = deadline - monotonic()
        if remaining <= 0 or not self._lock.acquire(timeout=remaining):
            return None
        try:
            if self._closed:
                return None
            if self._handle is None:
                remaining_ms = int((deadline - monotonic()) * 1000)
                if remaining_ms <= 0:
                    return None
                self._handle = self._lib.native_read_open(
                    self._target, self._window, 256 << 10, remaining_ms,
                )
                if not self._handle:
                    return None
            remaining_ms = int((deadline - monotonic()) * 1000)
            if remaining_ms <= 0:
                return None
            if self._lib.native_read_grouped(
                self._handle, wire, len(wire), outputs, len(outputs), remaining_ms, hits, widths, len(widths),
            ):
                return [bool(hit) for hit in hits]
            self._lib.native_read_close(self._handle)
            self._handle = None
            return None
        finally:
            self._lock.release()

    def close(self):
        with self._lock:
            self._closed = True
            if self._handle:
                self._lib.native_read_close(self._handle)
                self._handle = None
