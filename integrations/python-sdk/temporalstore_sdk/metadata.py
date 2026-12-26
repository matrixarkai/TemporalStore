# SPDX-License-Identifier: Apache-2.0
"""Namespace and table topology from the TemporalStore metaserver."""

from dataclasses import dataclass, field
from http.client import HTTPConnection, HTTPSConnection
import json
from time import monotonic
from typing import Callable, Optional
from urllib.parse import urlsplit


import grpc
from temporalstore.v1 import temporalstore_pb2 as pb

from .client import command_channel
from .native_cache_read import native_routing_path, routing_bucket


def _crc_entry(byte: int) -> int:
    crc = byte
    for _ in range(8):
        crc = (crc >> 1) ^ (0x95AC9329AC4BC9B5 if crc & 1 else 0)
    return crc


_CRC_TABLE = tuple(_crc_entry(byte) for byte in range(256))


def _crc64(key: str) -> int:
    crc = 0
    for byte in key.encode("utf-8"):
        crc = _CRC_TABLE[(crc ^ byte) & 255] ^ (crc >> 8)
    return crc


def _bucket_for_key(key: str) -> int:
    return _crc64(key) >> 34


class MetadataError(RuntimeError):
    def __init__(self, code: str, message: str):
        super().__init__(f"{code}: {message}")
        self.code = code


class RaftPrimaryUnavailable(MetadataError):
    """A table has elected no primary yet, and no command was sent."""

    def __init__(self, shard_id: int):
        super().__init__("no_grpc_primary", f"shard {shard_id} has no elected gRPC primary")


@dataclass(frozen=True)
class Shard:
    shard_id: int
    primary: Optional[str]
    replicas: tuple[str, ...]
    load_version: int
    primary_grpc: Optional[str] = None
    replica_grpc: tuple[str, ...] = ()
    uses_raft_route: bool = False


@dataclass(frozen=True)
class TableTopology:
    namespace: str
    name: str
    version: int
    first_shard_id: int
    shard_count: int
    shards: tuple[Shard, ...]
    table_id: Optional[int] = None
    _encoded_groups: bool = field(init=False, repr=False, compare=False)
    _native_routing_path: str | None = field(default=None, init=False, repr=False, compare=False)

    def __post_init__(self):
        if self.shard_count > 1:
            object.__setattr__(self, "_native_routing_path", native_routing_path())
        first = self.shards[0].shard_id if self.shards else 0
        object.__setattr__(self, "_encoded_groups", (
            self.table_id is not None and self.table_id > 0 and first >> 40 == self.table_id
            and ((first >> 24) & 0xffff) == 0
            and len(self.shards) == self.shard_count
            and all(shard.shard_id == first + (index << 24) for index, shard in enumerate(self.shards))
        ))

    def shard_for_key(self, key: str) -> Shard:
        if self.shard_count <= 0:
            raise MetadataError("invalid_topology", "table has no shards")
        position = 0
        if self.shard_count != 1:
            native = routing_bucket(self._native_routing_path, key) if self._native_routing_path else None
            bucket = _bucket_for_key(key) if native is None else native
            position = bucket % self.shard_count
        if self._encoded_groups:
            return self.shards[position]
        shard_id = self.first_shard_id + position
        if position >= len(self.shards) or self.shards[position].shard_id != shard_id:
            raise MetadataError("invalid_topology", f"table is missing shard {shard_id}")
        return self.shards[position]


class MetadataClient:
    """Resolve tables from one HTTP endpoint or a comma-separated list of gRPC peers."""

    def __init__(
        self,
        url: str,
        *,
        credential_provider: Optional[Callable[[], Optional[str]]] = None,
        timeout_seconds: float = 5.0,
        require_grpc: bool = False,
    ):
        targets = [target.strip() for target in url.split(",")]
        endpoints = [urlsplit(target if "://" in target else f"grpc://{target}") for target in targets]
        for endpoint in endpoints:
            if (require_grpc or len(endpoints) > 1) and endpoint.scheme not in ("grpc", "grpcs"):
                raise ValueError("expected a grpc:// or grpcs:// metaserver URL")
            if (endpoint.scheme not in ("grpc", "grpcs", "http", "https") or not endpoint.hostname
                    or endpoint.path not in ("", "/") or endpoint.username is not None
                    or endpoint.query or endpoint.fragment):
                raise ValueError("expected a metaserver base URL")
        endpoint = endpoints[0]
        self._connect = HTTPSConnection if endpoint.scheme == "https" else HTTPConnection
        self._host = endpoint.hostname
        self._port = endpoint.port
        self._timeout = timeout_seconds
        self._credentials = credential_provider
        self._channels = []
        self._peer_rpcs = []
        self._preferred_peer = 0
        if endpoint.scheme in ("grpc", "grpcs"):
            for peer in endpoints:
                credentials = grpc.ssl_channel_credentials() if peer.scheme == "grpcs" else None
                channel = command_channel(peer.netloc, credentials)
                self._channels.append(channel)
                self._peer_rpcs.append(channel.unary_unary(
                    "/temporalstore.v1.MetadataService/GetTableTopology",
                    request_serializer=pb.MetadataTableTopologyRequest.SerializeToString,
                    response_deserializer=pb.MetadataTableTopologyResponse.FromString,
                ))


    def table_topology(
        self,
        namespace: str,
        table: str,
        *,
        previous: Optional[TableTopology] = None,
        location: str = "",
        timeout_seconds: float | None = None,
    ) -> TableTopology:
        if not namespace or not table:
            raise ValueError("namespace and table are required")
        if previous is not None and (namespace, table) != (previous.namespace, previous.name):
            raise ValueError("previous topology is for a different table")
        timeout = self._timeout if timeout_seconds is None else min(self._timeout, timeout_seconds)
        if self._peer_rpcs:
            return self._table_topology_grpc(namespace, table, previous, location, timeout)
        request = {
            "namespace": namespace, "table_name": table, "client_location": location,
            "old_topology_version": previous.version if previous else 0,
        }
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        token = self._credentials() if self._credentials is not None else None
        if token:
            headers["Authorization"] = f"Bearer {token}"
        connection = self._connect(self._host, self._port, timeout=timeout)
        try:
            connection.request("POST", "/tables/topology", json.dumps(request), headers)
            response = connection.getresponse()
            if response.status != 200:
                raise MetadataError(f"http_{response.status}", response.reason)
            body = json.load(response)
        finally:
            connection.close()
        status = body["status"]
        if not status["ok"]:
            raise MetadataError(status["code"], status["message"])
        if body["unchanged"] and previous is not None:
            return previous
        info = body["table"]
        if not info or (info["namespace"], info["table_name"]) != (namespace, table):
            raise MetadataError("invalid_topology", "metaserver returned a different table")
        return TableTopology(
            namespace, table, info["topology_version"], info["first_shard_id"], info["shard_count"],
            tuple(
                self._decode_shard(row)
                for row in sorted(body["shards"], key=lambda item: item["shard_id"])
            ),
            table_id=info.get("table_id"),
        )

    def _table_topology_grpc(self, namespace, table, previous, location, timeout) -> TableTopology:
        token = self._credentials() if self._credentials is not None else None
        metadata = (("authorization", f"Bearer {token}"),) if token else None
        request = pb.MetadataTableTopologyRequest(
            namespace_name=namespace, table_name=table, client_location=location,
            old_topology_version=previous.version if previous else 0,
        )
        try:
            response = self._request_topology(request, timeout, metadata)
        except grpc.RpcError as error:
            raise MetadataError(error.code().name.lower(), error.details()) from error
        if not response.status.ok:
            raise MetadataError(response.status.code or "invalid_topology", response.status.message)
        if response.unchanged and previous is not None:
            return previous
        if response.shard_count == 0:
            raise MetadataError("invalid_topology", "metaserver returned a table without shards")
        return TableTopology(
            namespace, table, response.topology_version, response.first_shard_id,
            response.shard_count, tuple(
                Shard(
                    route.shard_id,
                    route.primary_addr if route.HasField("primary_addr") else None,
                    tuple(route.replica_addrs),
                    route.load_version,
                    route.primary_grpc if route.HasField("primary_grpc") else None,
                    tuple(route.replica_grpc),
                    route.uses_raft_route,
                )
                for route in sorted(response.shards, key=lambda item: item.shard_id)
            ),
            table_id=response.table_id or None,
        )

    def _request_topology(self, request, timeout, metadata):
        if len(self._peer_rpcs) == 1:
            return self._peer_rpcs[0](request, timeout=timeout, metadata=metadata)
        preferred = self._preferred_peer
        order = [preferred, *(index for index in range(len(self._peer_rpcs)) if index != preferred)]
        deadline = monotonic() + timeout
        for position, index in enumerate(order):
            remaining = max(0, deadline - monotonic())
            try:
                response = self._peer_rpcs[index](
                    request, timeout=remaining / (len(order) - position), metadata=metadata,
                )
            except grpc.RpcError as error:
                if position == len(order) - 1 or error.code() not in (
                    grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED,
                ):
                    raise
                continue
            if response.status.code not in ("leader_unavailable", "meta_not_ready"):
                self._preferred_peer = index
                return response
            if position == len(order) - 1:
                return response

    def close(self) -> None:
        for channel in self._channels:
            channel.close()

    @staticmethod
    def _decode_shard(row) -> Shard:
        raft_route = row.get("raft_route")
        if raft_route is None:
            endpoint = row.get("primary_endpoint") or {}
            primary = row["primary"]
            version = row.get("load_version", 0)
        else:
            endpoint = raft_route.get("endpoint") or {}
            primary = endpoint.get("server_addr")
            version = raft_route["load_version"]
        return Shard(
            row["shard_id"], primary, tuple(row["replicas"]), version, endpoint.get("grpc_addr"),
            tuple(endpoint["grpc_addr"] for endpoint in row.get("replica_endpoints", ())
                  if endpoint.get("grpc_addr")),
            uses_raft_route=raft_route is not None,
        )
