#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Serve repeatable Feast HTTP vector-search cases with a local vector store."""

import argparse
import json
from pathlib import Path

import pandas as pd
import uvicorn
from feast import Entity, FeatureStore, FeatureView, Field, FileSource
from feast.feature_server import get_app
from feast.types import Array, Float32, String
from feast.value_type import ValueType
from feast.vector_store_utils import feature_view_to_vs_id


class FixedEmbedding:
    def embed(self, texts):
        return [[1.0, 0.0, 0.0] for _ in texts]

    async def aembed(self, texts):
        return self.embed(texts)

def write_config(root: Path, backend: str) -> None:
    if backend == "milvus":
        # Feast's v2 searches use L2 by default when no metric is supplied.
        backend_config = f"""  type: milvus
  path: {root / "vectors.db"}
  embedding_dim: 3
  metric_type: L2"""
    else:
        backend_config = f"""  type: qdrant
  path: {root / "vectors"}"""
    root.joinpath("feature_store.yaml").write_text(f"""
project: gateway_vector
provider: local
registry: registry.db
entity_key_serialization_version: 3
online_store:
{backend_config}
  vector_enabled: true
""")

def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="New directory for the fixture and cases.json")
    parser.add_argument("--port", type=int, default=25023)
    parser.add_argument("--backend", choices=("qdrant", "milvus"), default="qdrant")
    args = parser.parse_args()
    root = args.directory.resolve()
    root.mkdir(parents=True, exist_ok=False)

    write_config(root, args.backend)
    data = pd.DataFrame({
        "doc_id": list(range(64)),
        "text": [f"document {i}" for i in range(64)],
        "vector": [[1.0, i / 64, 0.1] for i in range(64)],
        "event_timestamp": [pd.Timestamp("2026-01-15T04:00:00Z")] * 64,
    })
    source_path = root / "documents.parquet"
    data.to_parquet(source_path)
    source = FileSource(path=str(source_path), timestamp_field="event_timestamp")
    entity = Entity(name="document", join_keys=["doc_id"], value_type=ValueType.INT64)
    view = FeatureView(name="documents", entities=[entity], source=source, schema=[
        Field(name="text", dtype=String),
        Field(name="vector", dtype=Array(Float32), vector_index=True, vector_length=3),
    ])
    store = FeatureStore(repo_path=str(root), embedding_provider=FixedEmbedding())
    store.apply([entity, view])
    store.write_to_online_store("documents", data)
    hits = store.retrieve_online_documents_v2(
        features=["documents:text"], query=[1.0, 0.0, 0.0], top_k=10,
    ).to_dict()
    if hits.get("text") != [f"document {i}" for i in range(10)]:
        raise RuntimeError(f"Vector fixture returned unexpected matches: {hits.get('text')}")
    vector_id = feature_view_to_vs_id(store.project, view.name)
    root.joinpath("cases.json").write_text(json.dumps([
        {"method": "GET", "path": "/v1/vector_stores", "status": 200, "match_body": True},
        {"method": "GET", "path": f"/v1/vector_stores/{vector_id}", "status": 200,
         "route": "/v1/vector_stores/{vector_store_id}", "match_body": True},
        {"method": "POST", "path": "/search", "status": 200, "match_body": True,
         "json": {"features": ["documents:text"], "api_version": 2, "query": [1.0, 0.0, 0.0], "top_k": 10}},
        {"method": "POST", "path": f"/v1/vector_stores/{vector_id}/search", "status": 200,
         "route": "/v1/vector_stores/{vector_store_id}/search", "match_body": True,
         "json": {"query": "documents", "max_num_results": 10}},
    ]))
    uvicorn.run(get_app(store), host="127.0.0.1", port=args.port)


if __name__ == "__main__":
    main()
