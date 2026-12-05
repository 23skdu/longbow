# Longbow API Reference

## Overview

Longbow exposes a dual-interface protocol layer combining high-throughput **Apache Arrow Flight (gRPC/HTTP2)** with first-class **REST v1** (`/api/v1/*`) and **GraphQL** (`/api/v1/graphql`) HTTP endpoints:

- **Arrow Flight API** - Primary zero-copy gRPC protocol for ingestion (`DoPut`), search (`DoGet`), and control operations (`DoAction`, `DoExchange`)
- **REST v1 & GraphQL HTTP API** - JSON/HTTP endpoints for CRUD, all search modalities, federations, OpenAPI (`/api/v1/openapi.json`), and GraphQL (`/api/v1/graphql`)
- **Prometheus Metrics** - HTTP metrics endpoint on `LONGBOW_METRICS_ADDR` (falls back to `:6000`)

### Protocol Ports

| Port | Service | Protocol |
|------|---------|----------|
| 3000 | Data Server | gRPC/Arrow Flight |
| 3001 | Meta Server | gRPC/Arrow Flight |
| 6000 | HTTP / Metrics (bare binary default) | HTTP/Prometheus, REST v1, GraphQL |
| 9090 | HTTP / Metrics (helm / docker-compose) | HTTP/Prometheus, REST v1, GraphQL |

### Data vs Meta Server

- **Data Plane (Port 3000)**: Optimized for raw throughput and local node operations. Handles ingestion, bulk scans, and local search.
- **Meta/Query Plane (Port 3001)**: Optimized for coordination and global visibility. Handles global search, advanced analytics, management, and CDC/discovery.

> **Note:** `DoPut` (Ingestion) is **DISABLED** on the Meta/Query port to prevent control-plane saturation. All data ingestion MUST target Port 3000.

## Sequence Diagram

```mermaid
sequenceDiagram
    participant Client
    participant DataServer as Data Server (3000)
    participant MetaServer as Meta Server (3001)

    Client->>DataServer: DoPut (Ingest)
    DataServer-->>Client: PutResult (backpressure if WAL > 80%)

    Client->>DataServer: DoGet (Local Search)
    DataServer-->>Client: RecordBatch Stream

    Client->>MetaServer: DoGet (Global Search)
    MetaServer-->>Client: RecordBatch Stream

    Client->>MetaServer: DoAction (Admin/Graph)
    MetaServer-->>Client: Result Stream

    Client->>DataServer: DoExchange (Sync/Mesh)
    DataServer-->>Client: Bidirectional Stream
```

## Arrow Flight Protocol

Longbow implements the Apache Arrow Flight protocol version 18.

### Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `DoPut` | RPC | Ingest vector data |
| `DoGet` | RPC | Execute vector search or bulk retrieval |
| `DoAction` | RPC | Administrative and graph operations |
| `DoExchange` | RPC | Streaming bidirectional communication |
| `ListFlights` | RPC | List available datasets |
| `GetFlightInfo` | RPC | Schema and metadata for a dataset path |

### Protocol Buffers

```protobuf
service FlightService {
    rpc DoPut(stream PutResult) returns (PutResult) {}
    rpc DoGet(Ticket) returns (stream RecordBatch) {}
    rpc DoAction(Action) returns (stream Result) {}
    rpc DoExchange(stream PutResult) returns (stream RecordBatch) {}
    rpc ListFlights(Criteria) returns (stream FlightInfo) {}
}

message Ticket {
    bytes data = 1;  // JSON-encoded ticket data
}

message Action {
    string type = 1;
    bytes body = 2;
}

message ArrowRecordBatch {
    bytes data = 1;  // IPC-serialized Arrow RecordBatch
}
```

### Ticket Format

```json
{
  "dataset": "dataset_name",
  "operation": "search|ingest|delete",
  "k": 10,
  "filter": "optional filter expression"
}
```

### ListFlights Filtering

Clients can filter results by providing a JSON-serialized `TicketQuery` in the `expression` field.

Supported Filters:

- `name`: Match by dataset name (operator: `contains`).
- `rows`: Match by row count (operators: `==`, `>`, `<=`).

### DoExchange Modes

- **VectorSearch**: High-performance bidirectional search.
- **sync**: Delta synchronization using WAL sequence numbers.
- **merkle_node**: Merkle tree navigation for data consistency checks.

## Data Plane

All data plane operations target **Port 3000**.

### DoPut - Ingestion

Stream Arrow RecordBatches to ingest data into a dataset.

- **Behavior**: Auto-creates dataset if missing. Supports batched writes, WAL logging, and async indexing.
- **Backpressure**: Signals `slow_down` metadata if WAL queue > 80%.

**Request:**

```protobuf
message ArrowRecordBatch {
    bytes data = 1;  // IPC-serialized Arrow RecordBatch
}
```

**Python Example:**

```python
import pyarrow.flight as pf

client = pf.connect("longbow-server:3000")

table = pa.table({
    "id": [1, 2, 3],
    "vector": [[0.1, 0.2], [0.3, 0.4], [0.5, 0.6]]
})

writer, reader = client.do_put(
    pf.descriptor("dataset_name"),
    table.schema
)
writer.write_table(table)
writer.close()
reader.done()
```

**CLI:**

```bash
python3 scripts/ops_test.py put --dataset my_dataset --rows 1000
```

### DoGet - Local Search / Bulk Retrieval

**Local Search (single-node vector/hybrid search):**

```python
import pyarrow.flight as pf
import numpy as np

client = pf.connect("longbow-server:3000")

query = np.array([0.15, 0.25], dtype=np.float32)
ticket = pf.Ticket(json.dumps({
    "dataset": "my_dataset",
    "k": 10
}))

reader = client.do_get(ticket, query)
results = reader.read_all()
```

**Bulk Retrieval (stream all records):**

- **Input**: Ticket containing JSON `{"name": "dataset_name", "filters": [...]}`.
- **Output**: Stream of Arrow RecordBatches.

```bash
python3 scripts/ops_test.py get --dataset my_dataset
```

### DoExchange - Bidirectional Stream

Used for synchronization and advanced bidirectional protocols (verification echo/fetch, delta sync, Merkle tree navigation).

```bash
python3 scripts/ops_test.py exchange
```

## Control Plane

All control plane operations target **Port 3001**.

### DoGet - Global Search

Performs distributed Vector, Hybrid, ByID, Recommend, Geo-Spatial, Temporal, Range, or Federated search across the local node or entire cluster mesh.

**Input Tickets (`{"<ticket_type>": {...}}`):**

```json
{
  "search": {
    "dataset": "name",
    "vector": [0.1, 0.2],
    "text_query": "optional",
    "alpha": 0.5,
    "graph_alpha": 0.5,
    "graph_depth": 2,
    "filters": [{"field": "category", "operator": "==", "value": "tech"}],
    "raw_hybrid": false,
    "enable_learned_index": false,
    "k": 10
  }
}
```

Other supported `DoGet` ticket payloads:

- **Search by ID**: `{"search_by_id": {"dataset": "name", "id": "42", "k": 10}}`
- **Distance Range Search**: `{"range_search": {"dataset": "name", "vector": [0.1, 0.2], "threshold": 0.5, "max_results": 100}}`
- **Geo-Spatial Search**: `{"geo_search": {"dataset": "name", "search_type": "radius", "center": {"lat": 40.71, "lon": -74.0}, "radius_km": 10.0, "k": 10}}`
- **Temporal Search**: `{"temporal_search": {"dataset": "name", "search_type": "as_of", "timestamp": 1700050000000000000, "k": 10}}`
- **Vector-Graph Recommend**: `{"recommend": {"dataset": "name", "seed_ids": ["1", "2"], "k": 10, "alpha": 0.5, "max_hops": 2, "decay": 0.5}}`
- **Federated Cross-Collection**: `{"federated_search": {"collections": ["ds_a", "ds_b"], "tags": ["prod"], "vector": [0.1, 0.2], "k": 10, "rrf_k": 60}}`

**Output:** Arrow RecordBatch stream with search result columns (such as `id` and `score`/`distance`).

```bash
# CLI search across core and specialized modes
longbow-cli search -dataset my_dataset -mode dense -vector 0.1,0.2 -k 5
longbow-cli search -dataset my_dataset -mode hybrid -vector 0.1,0.2 -text "apple" -alpha 0.5
longbow-cli range-search -dataset my_dataset -vector 0.1,0.2 -threshold 0.5 -k 100
longbow-cli federated-search -collections ds_a,ds_b -vector 0.1,0.2 -k 10 -rrf-k 60
longbow-cli text-search -dataset my_dataset -query 'apple AND "juice"' -facets category
longbow-cli multimodal-search -dataset media_ds -modality text -text "apple fruit"
```

### DoAction - Administrative Operations

#### Cluster & Mesh

| Action | Parameters | Description | CLI Command |
|--------|------------|-------------|-------------|
| `cluster-status` | - | Get node identity and member list | `ops_test.py status` |
| `MeshIdentity` | - | Get local node identity | (Internal) |
| `MeshStatus` | - | Get mesh membership list | (Internal) |
| `DiscoveryStatus` | - | Get peer discovery diagnostics | (Internal) |

#### Dataset Operations

| Action | Parameters | Description | CLI Command |
|--------|------------|-------------|-------------|
| `create_dataset` | schema | Create new dataset | (SDK) |
| `delete-dataset` | `{"dataset": "name"}` | Permanently delete dataset | (Used in `validate` or `scripts/cleanup.py`) |
| `delete` | `{"dataset": "ds", "id": "123"}` | Soft-delete by Primary ID | `ops_test.py delete --dataset <name> --ids 1,2` |
| `delete-vector` | `{"dataset": "ds", "vector_id": 123}` | Soft-delete by Internal ID | (Internal) |
| `Compact` | name | Force compaction | (SDK) |
| `ForceSnapshot` | - | Force database snapshot to disk | `ops_test.py snapshot` |
| `check_readiness` | `{"dataset": "ds"}` | Check if index is ready | (SDK) |
| `wait-for-indexing` | `{"dataset": "ds"}` | Block until indexing completes | (SDK) |

#### Soft Deletions & Tombstones

Longbow uses a **Tombstone** mechanism for efficient deletions without blocking high-speed indexing:

1. **Logical Deletion**: When an ID is deleted, a bit is set in the batch's bitset.
2. **Search Exclusion**: The search engine automatically skips any record marked with a tombstone.
3. **Primary ID Support**: `delete` action by Primary ID (string/int64) uses the PrimaryIndex for O(1) location lookup.
4. **Internal ID Support**: `delete-vector` action by Internal ID (uint32) is useful for graph and edge operations.

#### Namespace Management

| Action | Parameters | Description | CLI Command |
|--------|------------|-------------|-------------|
| `CreateNamespace` | `{"name": "ns"}` | Create a new namespace | `ops_test.py namespaces` |
| `DeleteNamespace` | `{"name": "ns"}` | Delete an entire namespace | `ops_test.py namespaces` |
| `ListNamespaces` | (empty) | List all namespaces | `ops_test.py namespaces` |
| `GetTotalNamespaceCount` | - | Count total namespaces | `ops_test.py namespaces` |
| `GetNamespaceDatasetCount` | - | Count datasets in a namespace | `ops_test.py namespaces` |

The control-plane Flight `CreateNamespace` action accepts only `name` and does
not attach ACLs. REST `POST /api/v1/namespaces` and data-plane Flight
`CreateNamespace` also accept `admin_key_ids`, `writer_key_ids`,
`reader_key_ids`, `public_permissions`, and `ephemeral`. `ephemeral: true`
creates a runtime-only namespace/ACL; omitted or `false` stores the ACL in the
configured RBAC secrets provider. See [RBAC documentation](rbac.md) for the
`LONGBOW_STARTUP_NAMESPACE_POLICIES` / `--startup-namespace-policies` JSON array
that provisions namespaces before the listeners start.

**Examples:**

```python
# Create namespace
action = pf.Action("CreateNamespace", b'{"name": "my_namespace"}')
client.do_action(action)

# List namespaces
action = pf.Action("ListNamespaces", b"")
for result in client.do_action(action):
    print(result)
```

#### Graph & Relationship API

| Action | Parameters | Description | CLI Command |
|--------|------------|-------------|-------------|
| `add-edge` | `{"dataset": "ds", "subject": 1, "predicate": "related", "object": 2, "weight": 1.0}` | Add semantic edge (Subject->Predicate->Object) | `ops_test.py add-edge ...` |
| `traverse-graph` | `{"dataset": "ds", "start": 1, "max_hops": 3, "incoming": false, "weighted": false}` | Traverse graph from start node | `ops_test.py traverse ...` |
| `calculate-pagerank` | `{"dataset": "ds", "damping_factor": 0.85, "max_iterations": 20, "tolerance": 1e-4}` | Compute importance scores for nodes | `ops_test.py pagerank ...` |
| `detect-communities` | `{"dataset": "ds", "max_iterations": 10}` | Group nodes into clusters based on topology | `ops_test.py communities ...` |
| `GetGraphStats` | `{"dataset": "ds"}` | Get graph statistics (nodes, edges) | `ops_test.py graph-stats ...` |

> **Field names are part of the contract.** These handlers parse their bodies
> with a hand-rolled scanner, so unknown keys are skipped silently rather than
> rejected: sending `source_id` instead of `subject` leaves the field at its
> zero value (edge 0->0), and `max_depth` instead of `max_hops` falls back to
> the default depth. The Python SDK (`longbowclientsdk`) is the reference for
> the exact payload.

#### Search Actions

| Action | Parameters | Description | CLI / SDK |
|--------|------------|-------------|-----------|
| `VectorSearch` | JSON with `dataset`, `vector`, `k`, optional `filters` | Unary vector search (alternative to DoGet) | `client.search(...)` |
| `VectorSearchByID` | `{"dataset": "...", "id": "...", "k": 10}` | Find similar vectors to a given ID | `longbow-cli search -mode by-id` / `client.search_by_id()` |
| `RangeSearch` | `{"dataset": "...", "vector": [...], "threshold": 0.5, "max_results": 100}` | Distance-threshold range search | `longbow-cli range-search` / `client.range_search()` |
| `FederatedSearch` | `{"collections": [...], "tags": [...], "vector": [...], "k": 10, "rrf_k": 60}` | Multi-collection / tag-routed RRF search | `longbow-cli federated-search` / `client.federated_search()` |
| `RegisterFederatedCollection` / `ListFederatedCollections` | `{"name": "...", "tags": [...]}` | Register or inspect federated router collections | `client.register_federated_collection()` / `list_federated_collections()` |
| `GeoSearch` | `{"dataset": "...", "search_type": "radius / box / hybrid", ...}` | Geospatial radius, bounding-box, or hybrid search | `longbow-cli geo-search` / `client.geo_search()` |
| `TemporalSearch` / `TemporalRangeSearch` / `TemporalVersionHistory` / `TemporalAggregation` | `{"dataset": "...", "search_type": "as_of / range / sliding_window / sliding_window_time", ...}` | Time-travel & versioned queries | `longbow-cli temporal-search` / `client.temporal_search()` |
| `AdvancedTextSearch` / `SearchFacets` / `SearchAnalytics` / `TuneBM25` | `{"dataset": "...", "query": "...", "facet_fields": [...], "fuzzy_max_dist": 1}` | Boolean AST, phrase, fuzzy `~N`, snippets, facets, BM25 tuning | `longbow-cli text-search` / `client.advanced_text_search()` |
| `MultiModalSearch` | `{"dataset": "...", "modality": "text / image / audio", "text_query": "..."}` | Cross-modal text/image/audio retrieval | `longbow-cli multimodal-search` / `client.multimodal_search()` |
| `Rerank` / `RewriteQuery` / `ExplainSearch` / `DebugSearchPath` | Strategy, query, candidate hits, max hops | Reranking, synonym/HyDE query rewriting, HNSW/score explanation | `longbow-cli rerank`, `rewrite-query`, `explain-search` |

**Examples:**

```python
# Get dataset details
action = pf.Action("get_dataset", b"dataset_name")
for result in client.do_action(action):
    print(result)

# Add edge
action = pf.Action("add-edge", json.dumps({
    "dataset": "ds",
    "subject": 1,
    "predicate": "related",
    "object": 2,
    "weight": 1.0
}).encode())
client.do_action(action)

# Graph traversal
action = pf.Action("traverse-graph", json.dumps({
    "dataset": "ds",
    "start": 1,
    "max_hops": 3
}).encode())
for result in client.do_action(action):
    print(result)
```

### Backpressure Monitoring

The Data Server (`DoPut`) monitors the Write-Ahead Log (WAL) queue depth. If the queue exceeds **80% capacity**, the server applies backpressure:

1. Server logs a `wal_pressure` warning.
2. `DoPut` responses include metadata: `{"status": "slow_down", "reason": "wal_pressure"}`.

Clients (including the Python SDK) monitor this metadata and should implement backoff or throttling to avoid overloading the persistence layer.

## Prometheus Metrics

Longbow serves `/metrics` from the HTTP listener bound to `LONGBOW_METRICS_ADDR`. When that variable is unset the bare binary falls back to `:6000` — the metrics listener reads the environment variable directly and does **not** use `cfg.MetricsAddr`, whose `envconfig` default of `0.0.0.0:9090` is only logged at startup and validated by `ValidateConfig`. The Helm chart and `docker-compose.yml` both set `LONGBOW_METRICS_ADDR=0.0.0.0:9090` explicitly, which is where the familiar 9090 comes from.

The same listener also serves `/health`, `/ready`, `/progress`, `/diagnostics` and the `/debug/pprof/` endpoints. `/health` and `/metrics` are unauthenticated for liveness and scraping, and `/ready` is unauthenticated but returns `503` until startup completes. `/progress`, `/diagnostics`, and `/debug/pprof/*` require an unscoped global admin key; namespace-scoped credentials are rejected. `/diagnostics` returns a JSON blob that includes a `max_memory_bytes` field; that is an HTTP response field, not a Prometheus series.

### Key Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `longbow_flight_ops_total` | Counter | Total Flight operations |
| `longbow_flight_duration_seconds` | Histogram | Operation latency |
| `longbow_search_latency_seconds` | Histogram | Search latency |
| `longbow_ingestion_records_total` | Counter | Ingested records |
| `longbow_arena_memory_bytes` | Gauge | Bytes currently held in arena pools, by size class |
| `longbow_arrow_memory_used_bytes` | Gauge | Bytes used by the Arrow allocators |
| `longbow_store_active_datasets` | Gauge | Number of datasets |
| `longbow_gpu_memory_bytes` | Gauge | GPU memory usage |
| `longbow_gc_pause_duration_seconds` | Histogram | GC pause times |

### Example Prometheus Queries

```promql
# Search latency percentiles
histogram_quantile(0.99, rate(longbow_search_latency_seconds_bucket[5m]))

# Operations per second
rate(longbow_flight_ops_total[1m])

# Total bytes held in memory: arena pools + Arrow allocators.
# There is no longbow_max_memory_bytes series to divide by. LONGBOW_MAX_MEMORY
# is a config value, and the only place it surfaces is the max_memory_bytes
# field of the /diagnostics JSON response, so a ratio has to be built in the
# scrape config or a recording rule rather than read off /metrics.
sum(longbow_arena_memory_bytes) + sum(longbow_arrow_memory_used_bytes)
```

## CLI Testing Tools

### `scripts/ops_test.py`

The primary functional CLI tool. Use this for:

- Manual testing of all features.
- CI/CD integration smoke tests (`validate` subcommand).
- Debugging specific operations.

```bash
# Run full smoke test suite
python3 scripts/ops_test.py validate

# Inspect cluster membership
python3 scripts/ops_test.py status

# Upload 1000 rows to 'my_dataset'
python3 scripts/ops_test.py put --dataset my_dataset --rows 1000

# Download 'my_dataset'
python3 scripts/ops_test.py get --dataset my_dataset

# Vector Search
python3 scripts/ops_test.py search --dataset my_dataset --k 5

# Hybrid Search
python3 scripts/ops_test.py search --dataset my_dataset --text-query "apple" --alpha 0.5

# Delete records
python3 scripts/ops_test.py delete --dataset my_dataset --ids 1,2

# Namespace management
python3 scripts/ops_test.py namespaces

# Graph operations
python3 scripts/ops_test.py add-edge ...
python3 scripts/ops_test.py traverse ...
python3 scripts/ops_test.py pagerank ...
python3 scripts/ops_test.py communities ...
python3 scripts/ops_test.py graph-stats ...

# Snapshot
python3 scripts/ops_test.py snapshot
```

### `scripts/perf_test.py`

The high-concurrency benchmarking tool. Use this for:

- Throughput/Latency testing.
- Load testing (Soak tests).
- Measuring ingestion speed.

```bash
# Run standard benchmark (10k rows, 128 dim)
python3 scripts/perf_test.py --rows 10000 --dim 128

# Run Hybrid Search benchmark
python3 scripts/perf_test.py --hybrid --search
```

## Client Libraries

### Python SDK (`longbow`)

```bash
pip install longbowclientsdk
```

**Version**: 0.1.9 | **Requires**: Python 3.9+ | **PEP 561 typed**

#### Quick Start

```python
from longbow import LongbowClient
import pandas as pd

# Context manager (recommended - auto-connects and closes)
with LongbowClient(uri="grpc://localhost:3000") as client:
    # Insert data
    df = pd.DataFrame({
        "id": ["1", "2"],
        "vector": [[0.1, 0.2], [0.3, 0.4]],
    })
    client.insert("my_dataset", df)

    # Search
    results = client.search("my_dataset", vector=[0.1, 0.2], k=5)
    print(results)  # Returns pandas.DataFrame
```

#### Constructor

```python
LongbowClient(
    uri: str = "grpc://localhost:3000",       # Data plane endpoint
    meta_uri: str = None,                       # Control plane endpoint (defaults to uri)
    api_key: str = None,                        # Bearer token for auth
    headers: dict = None,                       # Additional gRPC headers
)
```

#### Data Operations

| Method | Signature | Returns | Description |
|--------|-----------|---------|-------------|
| `insert` | `(dataset, data, batch_size=10000, timeout=180.0)` | `None` | Ingest Pandas DataFrame, list of dicts, or Arrow Table |
| `search` | `(dataset, vector, k=10, filters=None, projection=None, **kwargs)` | `DataFrame` | K-NN vector search with optional filtering |
| `geo_search` | `(dataset, center=None, radius_km=None, box=None, search_type="radius", k=10, filters=None)` | `DataFrame` | Geospatial radius/box/hybrid search |
| `search_by_id` | `(dataset, id, k=10)` | `dict` | Find similar vectors by primary ID |
| `recommend` | `(dataset, seed_ids, k=10, alpha=0.5, max_hops=2, decay=0.5)` | `DataFrame` | Hybrid vector-graph recommendation |
| `download_arrow` | `(dataset, filter=None)` | `pa.Table` | Zero-copy full dataset download |
| `download_stream` | `(dataset, filter=None)` | `Iterator[RecordBatch]` | Memory-efficient streaming download |

#### Management Operations

| Method | Signature | Returns | Description |
|--------|-----------|---------|-------------|
| `create_namespace` | `(name, dims=128, data_type="float32", force=False, **hnsw_config)` | `None` | Create namespace with HNSW config |
| `create_dataset` | `(name, dimensions, vector_type="float32", turboquant_bits=4, geo_enabled=False, disk_enabled=False, metric="cosine")` | `None` | Create dataset with full feature config |
| `delete_namespace` | `(dataset)` | `None` | Delete entire namespace |
| `drop_dataset` | `(dataset)` | `None` | Drop dataset permanently |
| `delete` | `(dataset, ids=None)` | `None` | Delete by IDs or entire namespace |
| `list_namespaces` | `()` | `List[str]` | List all namespaces |
| `list_datasets_in_namespace` | `(namespace="default")` | `List[str]` | List datasets in namespace |
| `get_info` | `(dataset)` | `dict` | Get schema, record count, byte size |
| `get_flight_info_metadata` | `(dataset)` | `dict` | Get schema and endpoint distribution |
| `snapshot` | `()` | `None` | Force database snapshot to disk |

#### Graph Operations

| Method | Signature | Returns | Description |
|--------|-----------|---------|-------------|
| `add_edge` | `(dataset, subject, predicate, object, weight=1.0)` | `None` | Add directed edge (SPOW) |
| `traverse` | `(dataset, start, max_hops=2, incoming=False, decay=0.0, weighted=True)` | `List[dict]` | BFS graph traversal |
| `get_graph_stats` | `(dataset)` | `dict` | Nodes, edges, degree metrics |
| `calculate_pagerank` | `(dataset, damping_factor=0.85, max_iterations=20, tolerance=1e-4)` | `Dict[str, float]` | PageRank centrality scores |
| `detect_communities` | `(dataset, max_iterations=10)` | `dict` | Label propagation clustering |
| `graph_rag_expand` | `(dataset, node_ids)` | `Dict[int, List[int]]` | Distributed neighbor expansion |

#### Temporal Operations

| Method | Signature | Returns | Description |
|--------|-----------|---------|-------------|
| `temporal_search` | `(search_type, timestamp=None, start_time=None, end_time=None, window_size=None, duration=None, k=10, dataset=None)` | `List[dict]` | As-of, range, or sliding window search |
| `temporal_version_history` | `(vector_id, dataset=None)` | `List[dict]` | Version history for a vector |
| `temporal_aggregation` | `(aggregation_type, start_time, end_time, interval=None, dataset=None)` | `dict` | Count/min/max/mean over time buckets |

#### Complex Vector Support

The SDK natively handles complex vectors (complex64/complex128) for signal processing and physics simulations:

```python
import numpy as np

# NumPy complex arrays are auto-flattened to interleaved [re, im, re, im...]
query = np.array([1+2j, 3+4j], dtype=np.complex64)
results = client.search("my_dataset", vector=query, k=5)

# Python lists of complex numbers also work
results = client.search("my_dataset", vector=[1+2j, 3+4j], k=5)
```

#### Search Parameters

The `search()` method accepts these `**kwargs`:

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `alpha` | `float` | `None` | Hybrid blend weight (1.0 = pure vector, 0.0 = pure graph) |
| `text_query` | `str` | `None` | BM25 keyword query for hybrid search |
| `include_vectors` | `bool` | `None` | Return original vectors in results |
| `ef_search_pid` | `bool` | `False` | Enable PID-tuned search depth |

#### Exceptions

```python
from longbow.exceptions import (
    LongbowError,              # Base exception
    LongbowConnectionError,    # Connection failures
    LongbowAuthenticationError,# Auth failures
    LongbowQueryError,         # Query/server errors
    LongbowNotFoundError,      # Dataset/namespace not found
)
```

#### Models (Pydantic)

```python
from longbow.models import Vector, SearchResult, IndexStats, NamespaceInfo

# Vector(id=1, values=[0.1, 0.2], metadata={}, timestamp=None)
# SearchResult(id=1, score=0.95, values=None, metadata=None)
# IndexStats(name="ds", dimension=128, count=1000, ...)
# NamespaceInfo(name="ns", status="active", vector_count=1000, ...)
```

#### Context Manager & Cleanup

```python
# Recommended: context manager auto-connects and cleans up
with LongbowClient() as client:
    client.insert("ds", data)
    results = client.search("ds", vector, k=5)

# Manual lifecycle
client = LongbowClient(uri="grpc://localhost:3000")
client.connect()
try:
    client.insert("ds", data)
finally:
    client.close()
```

#### Authentication, RBAC & OIDC Federation

See [docs/rbac.md](rbac.md) for the complete RBAC role/permission matrix (`admin`, `tenant-admin`, `writer`, `ingest-only`, `reader`), dataset isolation, row-level security (RLS), and OIDC federation architecture.

```python
from longbow import (
    LongbowClient,
    LongbowAuthenticationError,
    LongbowAuthorizationError,
)

# API key or OIDC JWT with optional default namespace header
client = LongbowClient(
    uri="grpc://secure-server:3000",
    api_key="your-api-key-here",  # or oidc_token="<provider-jwt>"
    namespace="team-a",
)

# Exchange a short-lived OIDC JWT for a scoped Longbow session API key
session = client.exchange_oidc_token(oidc_token="<provider-jwt>", ttl_seconds=3600)

# AWS IRSA / Google Cloud IAM OIDC convenience wrappers
client.authenticate_with_aws_oidc(ttl_seconds=900)
client.authenticate_with_google_oidc(audience="longbow", ttl_seconds=900)

# Typed auth error handling
try:
    client.search("team-a/docs", [0.1, 0.2, 0.3], k=5)
except LongbowAuthorizationError as e:
    print(f"403 Permission denied on {e.operation}: {e} (hint: {e.hint})")
except LongbowAuthenticationError as e:
    print(f"401 Authentication failed on {e.operation}: {e} (hint: {e.hint})")
```

#### Features

- **Complex Vectors**: Native complex64/complex128 support with automatic interleaving
- **Zero-Copy Downloads**: `download_arrow()` returns Arrow Tables without serialization
- **Streaming**: `download_stream()` for memory-efficient large dataset retrieval
- **Geospatial Search**: Radius, bounding box, and hybrid geo-vector search
- **Graph RAG**: Full graph traversal, PageRank, community detection, and distributed expansion
- **Temporal Versioning**: As-of, range, and sliding window queries over versioned vectors
- **Autonomous efSearch**: PID-tuned search depth for automatic recall optimization
- **Hybrid Search**: Vector + BM25 keyword + metadata filtering in a single query
- **Multi-Modal, Reranking & Provenance**: `ingest_media`, `multimodal_search`, `rerank`, `rewrite_query`, `explain_search`, `get_provenance`, and `format_search_explanation`
- **REST/GraphQL & Managed Cloud**: `rest_search`, `graphql`, `cloud_create_cluster`, `cloud_list_clusters`, `cloud_scale_cluster`, `cloud_add_replica_region`, `cloud_promote_region`, and `cloud_get_sla`
- **RBAC, OIDC & Backup Controls**: `create_api_key`, `rotate_api_key`, `revoke_api_key`, `list_api_keys`, `set_rls_policy`, `get_audit_log`, `list_oidc_providers`, `add_oidc_provider`, `add_aws_oidc_provider`, `add_google_oidc_provider`, `remove_oidc_provider`, `exchange_oidc_token`, `authenticate_with_aws_oidc`, `authenticate_with_google_oidc`, `trigger_backup`, and `restore_backup`
- **PEP 561 Typed**: `py.typed` marker for IDE autocomplete and type checking

#### Extended Flight Actions (`DoAction`) & HTTP Endpoints

| Category | Arrow Flight Actions (`DoAction`) | HTTP Endpoints / CLI |
| :--- | :--- | :--- |
| **Managed Cloud & Multi-Region** | `CreateCloudCluster`, `GetCloudCluster`, `ListCloudClusters`, `ScaleCloudCluster`, `AddReplicaRegion`, `ReplicateClusterMutation`, `PromoteClusterRegion`, `GetCloudSLAReport`, `DeleteCloudCluster` | `GET/POST /api/v1/cloud/clusters`, `POST /api/v1/cloud/clusters/{id}/{scale,regions,replicate,promote}`, `GET /api/v1/cloud/clusters/{id}/sla`, `longbow-cli cloud-*` |
| **REST v1 & GraphQL** | `GraphQLQuery` (`rangeSearch`, `federatedSearch`, `textSearch`, `geoSearch`, `temporalSearch`, `multimodalSearch`, `recommend`, `explainSearch`, `provenance`, `searchAnalytics`, `materializedViews`, `schemaRegistry`, `clusterTopology`, `streamConnectors`, `backups`, `rewriteQuery`) | `GET /api/v1/health`, `GET /api/v1/openapi.json`, `POST/GET /api/v1/graphql`, `GET/POST/DELETE /api/v1/namespaces`, `/api/v1/datasets/{name}/{vectors,search,search/by-id,hybrid,text-search,geo-search,temporal-search,multimodal-search,multimodal-ingest,range-search,recommend,aggregations,bm25,facets,explain,provenance,schema,schema/migrate}`, `POST /api/v1/search/federated`, `GET /api/v1/search/analytics`, `GET/POST /api/v1/federated/collections` |
| **RBAC, RLS, OIDC & Audit** | `CreateAPIKey`, `RotateAPIKey`, `RevokeAPIKey`, `ListAPIKeys`, `SetRLSPolicy`, `GetAuditLog`, `ListOIDCProviders`, `AddOIDCProvider`, `RemoveOIDCProvider`, `ExchangeOIDCToken`, `GetCryptoPosture`, `RotateEncryptionKey` | `GET/POST/DELETE /api/v1/rbac/keys`, `POST /api/v1/rbac/rls`, `GET /api/v1/rbac/audit`, `GET /api/v1/admin/crypto`, `POST /api/v1/admin/crypto/rotate`, `GET/POST/DELETE /api/v1/oidc/providers`, `POST /api/v1/oidc/token`, `longbow-cli create-api-key`, `rotate-api-key`, `revoke-api-key`, `list-api-keys`, `set-rls-policy`, `audit-log`, `cert-gen`, `oidc-list-providers`, `oidc-add-provider`, `oidc-remove-provider`, `oidc-exchange` |
| **Backup & PITR** | `TriggerBackup`, `RestoreBackup`, `VerifyBackup`, `ListBackups` | `GET/POST /api/v1/backups`, `POST /api/v1/backups/{restore,verify}`, `longbow-cli backup`, `restore`, `list-backups`, `verify-backup`; remote S3/GCS backups require encryption at rest and report encryption attestation |
| **Streaming CDC** | `CreateStreamConnector`, `StopStreamConnector`, `ListStreamConnectors`, `GetStreamStats`, `RegisterStreamSchema`, `IngestStreamEvent` | `GET/POST/DELETE /api/v1/streams/connectors`, `POST /api/v1/streams/{ingest,schemas}`, `longbow-cli stream-{create,stop,list,stats,ingest}` |
| **Multi-Modal** | `MultiModalIngest`, `MultiModalIngestParquet`, `MultiModalSearch` | `POST /api/v1/datasets/{name}/multimodal-{ingest,search}`, `longbow-cli multimodal-{ingest,search}`, `client.ingest_media(...)`, `client.ingest_media_parquet(...)`, `client.multimodal_search(...)` |
| **Rerank & Rewrite** | `Rerank`, `RewriteQuery`, `EvaluateReranker` | `POST /api/v1/rerank`, `POST /api/v1/rerank/evaluate`, `POST /api/v1/rewrite-query`, `longbow-cli rerank`, `rewrite-query`, `eval-reranker`, `client.rerank(...)`, `client.rewrite_query(...)`, `client.evaluate_reranker(...)` |
| **Usage & Billing** | `GetTenantUsage`, `SetTenantQuota`, `ExportBillingReport` | `GET/POST /api/v1/usage`, `GET /api/v1/usage/export?format=csv`, `GET /api/v1/admin/usage`, `longbow-cli usage`, `set-quota`, `export-billing` |
| **Elastic Sharding** | `GetAutoScaleConfig`, `SetAutoScaleConfig`, `TriggerShardSplit`, `TriggerShardMerge`, `TriggerRebalance`, `GetClusterTopology` | `GET /api/v1/sharding/topology`, `GET/POST /api/v1/sharding/autoscale`, `POST /api/v1/sharding/{split,merge,rebalance}`, `longbow-cli shard-{topology,split,merge,rebalance}`, `autoscale-config` |
| **Schema Registry** | `RegisterSchema`, `ValidateSchema`, `GetSchemaRegistry`, `MigrateSchema` | `GET/POST /api/v1/datasets/{name}/schema`, `POST /api/v1/datasets/{name}/schema/migrate`, `longbow-cli {register,get,validate,migrate}-schema` |
| **Materialized Views** | `CreateMaterializedView`, `RefreshMaterializedView`, `QueryMaterializedView`, `ListMaterializedViews` | `GET/POST /api/v1/views`, `POST /api/v1/views/{query,refresh}`, `longbow-cli {create,refresh,query,list}-view` |
| **Advanced Text** | `AdvancedTextSearch`, `SearchFacets`, `SearchAnalytics`, `TuneBM25` | `POST /api/v1/datasets/{name}/{text-search,facets,bm25}`, `GET /api/v1/search/analytics`, `longbow-cli text-search`, `tune-bm25`, `search-facets`, `search-analytics` |
| **Explainability** | `ExplainSearch`, `DebugSearchPath`, `RecordProvenance`, `GetProvenance` | `POST /api/v1/datasets/{name}/explain`, `GET/POST /api/v1/datasets/{name}/provenance`, `longbow-cli explain-search`, `{record,get}-provenance`, `client.explain_search(...)`, `client.plot_search_explanation(...)` |
| **Edge / WASM Sync** | — | `POST /api/v1/search` (JSON & `application/grpc-web+json`), `POST /api/v1/edge/sync` |

#### REST v1 Search Endpoints

| Endpoint | Method | Search Modality |
| :--- | :--- | :--- |
| `/api/v1/datasets/{name}/search` | `POST` | Dense ANN / Filtered / `filter_expr` AST |
| `/api/v1/datasets/{name}/search/by-id` | `POST` | Vector Search by ID (`ByID`) |
| `/api/v1/datasets/{name}/hybrid` | `POST` | Hybrid Dense + BM25 RRF + Optional GraphRAG (`raw_hybrid`) |
| `/api/v1/datasets/{name}/text-search` | `POST` | Advanced Full-Text (Boolean AST, phrase, fuzzy `~N`, snippets, facets) |
| `/api/v1/datasets/{name}/geo-search` | `POST` | Geospatial (`radius`, `box`, `hybrid`) |
| `/api/v1/datasets/{name}/temporal-search` | `POST` | Temporal (`as_of`, `range`, `sliding_window`, `sliding_window_time`) |
| `/api/v1/datasets/{name}/multimodal-search` | `POST` | Cross-modal (`text`, `image`, `audio`) |
| `/api/v1/datasets/{name}/range-search` | `POST` | Distance-threshold Range Search |
| `/api/v1/datasets/{name}/recommend` | `POST` | Hybrid Vector-Graph Recommendations |
| `/api/v1/search/federated` | `POST` | Federated Cross-Collection Search (RRF) |
| `/api/v1/federated/collections` | `GET` / `POST` | List or Register Federated Collection Tags |

### Go

```go
import "github.com/23skdu/longbow/longbowclientsdk"

client, _ := longbow.Dial("localhost:3000")

// Create dataset
client.CreateDataset("my_dataset", 128)

// Add vectors
ids := []int64{1, 2, 3}
vectors := [][]float32{{0.1, 0.2}, {0.3, 0.4}, {0.5, 0.6}}
client.AddRecords("my_dataset", ids, vectors)

// Search
results := client.Search("my_dataset", []float32{0.15, 0.25}, 10)
```

## Environment Variables

Configuration is loaded with `envconfig.Process("LONGBOW", &globalCfg)`, so every field of the `Config` struct is read from a `LONGBOW_`-prefixed environment variable.

| Variable | Default | Description |
|----------|---------|-------------|
| `LONGBOW_LISTEN_ADDR` | `0.0.0.0:3000` | gRPC/Flight server |
| `LONGBOW_META_ADDR` | `0.0.0.0:3001` | Meta server |
| `LONGBOW_METRICS_ADDR` | `0.0.0.0:9090` | Prometheus metrics (config default; the bare binary's listener falls back to `:6000` when unset) |
| `LONGBOW_DATA_PATH` | `./data` | Data directory |
| `LONGBOW_MAX_MEMORY` | `1073741824` | Max memory (bytes) |
| `LONGBOW_PQ_INGEST` | `0` | Enable PQ compression during ingest (1=enabled) |
| `LONGBOW_GPU_ENABLED` | `false` | Enable GPU acceleration |
| `LONGBOW_LOW_MEM` | `0` | Enable low memory mode for 512MB devices |
