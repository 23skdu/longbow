# Longbow Systems Architecture

Longbow is a distributed, high-performance vector engine designed for low-latency retrieval and high-throughput ingestion. It leverages a hybrid storage engine, modern hardware optimizations, and a resilient distributed mesh.

---

## 1. System Overview

Longbow follows a "Dynamo-style" decentralized architecture where nodes coordinate via a gossip protocol and data is partitioned using consistent hashing.

### High-Level Architecture Diagram

```mermaid
graph TB
    subgraph Client["Client Applications"]
        Python["Python SDK"]
        Go["Go SDK"]
        Flight["Arrow Flight (gRPC)"]
    end

    subgraph Longbow["Longbow Cluster"]
        subgraph Node1["Node 1"]
            FlightSrv["Flight Server:3000"]
            Admission["Admission Controller"]
            VectorStore1["Vector Store"]
            HNSW1["HNSW Index"]
            WAL1["WAL"]
        end

        subgraph NodeN["Node N"]
            FlightSrvN["Flight Server:3000"]
            AdmissionN["Admission Controller"]
            VectorStoreN["Vector Store"]
            HNSW_N["HNSW Index"]
            WALN["WAL"]
        end

        subgraph Mesh["Distributed Mesh"]
            Gossip["Gossip Protocol"]
            Ring["Consistent Hash Ring"]
            LoadBalancer["Load Balancer (Round-Robin)"]
        end

        subgraph Storage["Shared Storage"]
            Snapshots["Parquet Snapshots"]
            WALLog["WAL Logs"]
        end
    end

    Python --> Flight
    Go --> Flight
    Flight --> LoadBalancer
    LoadBalancer --> FlightSrv
    FlightSrv --> Admission
    Admission --> VectorStore1
    VectorStore1 --> HNSW1
    HNSW1 --> WAL1
    VectorStore1 --> Ring
    Ring <--> Gossip
    Gossip <--> MetaSrvN
    WAL1 --> WALLog
    WALLog --> Snapshots
```

### Storage Layer Hierarchy

```mermaid
graph TD
    subgraph Ingestion["Ingestion Path"]
        Put["DoPut (Arrow Flight)"]
    end

    subgraph Durability["Durability Layer"]
        WAL["Write-Ahead Log (Group Commit)"]
    end

    subgraph Memory["Off-Heap Memory"]
        Arena["SlabArena (1MB Slabs)"]
        Pool["SlabPool (NUMA-Aware)"]
    end

    subgraph Index["In-Memory Index"]
        Arrow["Arrow RecordBatches"]
        HNSW["HNSW Graph (COW)"]
        Primary["PrimaryIndex (Lock-Free)"]
    end

    subgraph Persistence["Persistence Layer"]
        Parquet["Parquet Snapshots"]
        Remote["S3 / GCS"]
    end

    Put --> WAL
    WAL --> Arena
    Arena --> Arrow
    Arrow --> HNSW
    HNSW --> Parquet
    Parquet --> Remote
    Pool -.->|Munmap Reclaim| Arena
```

---

## 2. Distributed Mesh

### 2.1 Consistent Hashing & Data Partitioning

Data is partitioned across nodes using a consistent hash ring, ensuring minimal data movement when nodes join or leave the cluster.

```mermaid
graph LR
    subgraph Cluster["Consistent Hash Ring"]
        NodeA["Node A (0-90)"]
        NodeB["Node B (91-180)"]
        NodeC["Node C (181-270)"]
        NodeD["Node D (271-360)"]
    end

    subgraph Data["Ingested Vectors"]
        V1["V1 (Hash: 45)"]
        V2["V2 (Hash: 120)"]
        V3["V3 (Hash: 300)"]
    end

    V1 --> NodeA
    V2 --> NodeB
    V3 --> NodeD
    
    NodeA <-->|Gossip| NodeB
    NodeB <-->|Gossip| NodeC
    NodeC <-->|Gossip| NodeD
    NodeD <-->|Gossip| NodeA
```

### 2.2 Auto-Sharding & Migration

When a dataset exceeds the `ShardThreshold` (default `10000`), the system triggers a background migration.

```mermaid
graph TD
    subgraph Mono["Monolithic State"]
        IndexM["ArrowHNSW"]
    end

    subgraph Sharded["Sharded State"]
        IndexS["ShardedHNSW"]
        S1["Shard 1"]
        S2["Shard 2"]
        SN["Shard N"]
    end

    subgraph Migration["Migration Logic"]
        Shadow[Shadow Search]
        Batch[Batch Transfer]
        Release[Chunk Release]
    end

    IndexM --> Shadow
    Shadow --> IndexS
    IndexS --> S1 & S2 & SN
    
    IndexM --> Batch
    Batch --> S1 & S2 & SN
    
    Batch --> Release
    Release --> IndexM
```

- **Shadow Search**: Queries are executed against both the monolithic index and the new shards during migration, with results merged by distance.
- **Incremental Release**: Memory is reclaimed from the monolithic index chunk-by-chunk as soon as they are successfully migrated to shards.

### 2.3 Load-Aware Routing

Nodes broadcast `LoadHints` (CPU, memory, queue depth) via the gossip protocol.

- **Dynamic Weighting**: Clients use these hints to steer traffic away from hot nodes.
- **Admission Control**: Each node monitors its own health and rejects requests if memory pressure or CPU load exceeds safety thresholds.

### 2.4 gRPC Retry Protocol (`pkg/retry`)

Implements **Exponential Backoff with Jitter** for transient failure recovery. It identifies retryable codes (`Unavailable`, `DeadlineExceeded`, etc.) and ensures that total request time never exceeds the parent context deadline.

### 2.5 Fault Tolerance

- **Gossip Protocol**: Rapidly detects node failures and updates the hash ring.
- **WAL Replication**: (Optional) Logs can be streamed to replicas for high availability.

---

## 3. Storage & Durability

### 3.1 Write-Ahead Log (WAL)

- **Mechanism**: Every `DoPut` is synchronously written to a batched WAL before being acknowledged. The system employs a `BufferedWAL` utilizing a high-throughput **group commit** algorithm via a list of `syncWaiter` primitives.
- **Zero-Allocation**: A double-buffering strategy over a pooled `PatchableBuffer` (`internal/storage/patchable_buffer.go`) ensures that mutations can be aggressively formatted and pushed to disk without incurring Go runtime allocations or GC pressure. `swapBufferLocked` swaps the active buffer for a fresh one from the pool, hands the sealed buffer to the flusher, and recycles it on return.
- **Performance**: High-throughput asynchronous persistence using platform-specific backends (`io_uring` on Linux, `O_DIRECT` equivalents on macOS).
- **Recovery**: On startup, Longbow replays the WAL to reconstruct the in-memory HNSW index and Arrow buffers flawlessly.

### 3.2 High Availability & Replication (v0.2.1+)

- **Quorum-based Replication**: When running in a cluster (via Gossip), Longbow performs **synchronous WAL replication** to peer nodes.
- **Durability Guarantee**: A write is only acknowledged to the client after it has been persisted locally AND replicated to a quorum ($N/2 + 1$) of nodes.
- **Failover**: If a primary node fails, follower nodes have a consistent copy of the WAL up to the last acknowledged write, enabling rapid failover with zero data loss.
- **Observability**: Monitor replication health via `longbow_wal_replication_latency_seconds`.

### 3.3 Snapshots (Parquet & Arrow)

- **Format**: Data is periodically flushed to Apache Parquet files, providing a columnar, compressed representation of the dataset.
- **Cloud-Native**: Snapshots can be offloaded to **S3-compatible storage** and **Google Cloud Storage (GCS)** for long-term retention and cross-region recovery.

### 3.4 Off-Heap Management (SlabPool)

To bypass Go's Garbage Collector (GC) overhead during large-scale ingestion, Longbow manages its own memory:

- **SlabArena**: Allocates memory in 1MB contiguous slabs.
- **SlabPool**: A global pool of slabs that can be reclaimed using `Munmap` to return memory to the OS, preventing virtual memory fragmentation.
- **NUMA-Aware Allocation**: Memory is allocated on the same NUMA node as the processing thread to minimize cross-socket latency.

### 3.5 Atomic COW Publication

Longbow uses a Copy-On-Write (COW) strategy for the primary index structure (`GraphData`).

```mermaid
graph LR
    subgraph Readers["Search Threads"]
        R1[Search 1]
        R2[Search 2]
    end

    subgraph State["Global State"]
        Ptr["Atomic Pointer (GraphData)"]
    end

    subgraph Versions["Graph Versions"]
        V1["V1 (Stable)"]
        V2["V2 (In-Progress)"]
    end

    R1 --> V1
    R2 --> V1
    Ptr --> V1
    
    subgraph Writer["Ingest Worker"]
        W1[Insert Node]
    end

    W1 -.->|Clone| V1
    W1 --> V2
    W1 -.->|CAS| Ptr
    Ptr -.->|New State| V2
```

### 3.6 RCU ChunkedLocationStore

`ChunkedLocationStore` maps every `VectorID` to a `Location` (batch + row offset). Prior to v0.2.0, it held a global `sync.RWMutex` that serialized all ingestion writes.

The v0.2.x rewrite uses two complementary techniques:

- **Lock-free reads**: The chunk slice is published via `atomic.Pointer`. Readers load the pointer and iterate without acquiring any lock.
- **Sharded reverse index**: The reverse index is split into 64 independent shards.
- **Atomic ID reservation**: `Append` and `BatchAppend` use `atomic.Uint32.Add` to atomically claim a contiguous range of IDs.

### 3.7 Platform-Specific Async I/O (DiskWriterUring)

Longbow achieves high-throughput persistence through native asynchronous I/O bindings:

- **Linux (io_uring)**: Utilizes a submission/completion ring architecture for zero-syscall overhead during bulk writes.
- **macOS (Direct I/O)**: Employs `F_NOCACHE` to bypass the system page cache and a dedicated background worker pool for non-blocking I/O.
- **Windows (IOCP)**: (Experimental) Leverages I/O Completion Ports for scalable async operations.

### 3.8 Remote Persistence (S3 & GCS)

Longbow supports reading and writing directly to cloud storage for both ingestion and exports.

#### Supported URIs

- **S3**: `s3://bucket-name/path/to/file.parquet`
- **GCS**: `gs://bucket-name/path/to/file.parquet`

#### Ingestion via CLI

```bash
# Import from S3
longbow-cli import -dataset my-collection -input s3://my-bucket/data.parquet

# Import from GCS
longbow-cli import -dataset my-collection -input gs://my-bucket/data.parquet
```

#### Export to Cloud

```bash
# Export to GCS
longbow-cli export -dataset my-collection -file gs://my-bucket/exports/today.arrow
```

#### Remote Backup Encryption

S3/GCS backup and snapshot objects require an approved encryption mode. Longbow
seals objects client-side with `LONGBOW_ENCRYPTION_AT_REST=true` (`LBE1` or
64 KiB chunked streaming `LBE2` with `ML-KEM`/HPKE wrapping) or uses
provider-managed SSE-KMS (S3, including Bucket Keys, captured `VersionId`, and
IRSA/EKS Pod Identity/STS `AssumeRole` credentials) / CMEK (GCS).
`verify-backup` reports `encryption_mode`, `key_id`, `aad_version`,
`object_version`, `envelope_version`, `kem_id`, `kdf_id`, `digest_algorithm`,
and `ML-DSA` signature verification from the snapshot manifest; legacy
plaintext remote objects are rejected by default. See
[Encryption & Post-Quantum Cryptography](encryption.md) for wire formats and
migration helpers (`MigrateRemoteObjectToEncrypted` / `ReencryptRemoteObject`).

### 3.9 Tiered Storage Configuration

The remote backends are configured **programmatically, not by environment variable**. There is no env-var path for tiered storage: neither `internal/storage/s3_remote.go` nor `internal/storage/gcs_backend.go` reads `os.Getenv`, and the server has no `STORAGE_REMOTE_TYPE`, `S3_BUCKET`, `S3_ENDPOINT`, `GCS_BUCKET`, or `GOOGLE_APPLICATION_CREDENTIALS` binding.

Construct the backend directly and pass it to the snapshot/remote-storage layer:

- **S3** -- `NewS3RemoteStorage(ctx, region, bucket, endpoint, accessKey, secretKey)` (`internal/storage/s3_remote.go:28`). An empty `region` defaults to `us-east-1`. Supplying `endpoint` switches the client to path-style addressing, which is what MinIO and other S3-compatible services require. Credentials fall back to the AWS SDK default chain when `accessKey`/`secretKey` are empty, so the usual `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / instance-role environment is honoured by the SDK rather than by Longbow.
- **GCS** -- `NewGCSBackend(ctx, cfg *GCSBackendConfig)` (`internal/storage/gcs_backend.go:33`) with `Bucket` (required), `Prefix`, `CredentialsFile`, and `ProjectID`. `NewGCSRemoteStorage(ctx, bucketName, opts...)` (`internal/storage/gcs_remote.go:23`) is the lighter `RemoteStorage` variant.

The Helm chart sets `LONGBOW_S3_ENABLED`, `LONGBOW_S3_BUCKET`, `LONGBOW_S3_REGION`, and `LONGBOW_S3_ENDPOINT` (`helm/longbow/templates/deployment.yaml`). Those reach the container but no Go code reads them, so they have no effect on a stock build -- treat them as reserved for an embedding application that constructs the backend itself.

---

## 4. Ingest Pipeline

Longbow features a high-concurrency ingestion pipeline optimized for zero-copy data flow from gRPC streams to off-heap storage.

### 4.1 Parallel Ingestion Flow

The ingestion process utilizes a producer-consumer model with a reorder buffer to maintain strict sequence order while allowing parallel decoding.

```mermaid
sequenceDiagram
    participant Client as Client (SDK)
    participant Flight as Flight Server (DoPut)
    participant Buffer as Reorder Buffer
    participant Reader as ParallelRecordReader
    participant WAL as Write-Ahead Log
    participant Arena as SlabArena (Off-Heap)
    participant Store as Vector Store
    participant Queue as Index Queue (Lock-Free Ring)
    participant Index as Vector Index (COW)

    Client->>Flight: Stream Arrow RecordBatches
    Flight->>Reader: Dispatch Chunks to Workers
    par Parallel Decoding
        Reader->>Reader: Decode IPC (Worker 1)
        Reader->>Reader: Decode IPC (Worker N)
    end
    Reader->>Buffer: Store Decoded Batches
    Buffer->>WAL: Log Mutation (Ordered)
    Buffer->>Arena: Allocate Row Slabs
    Arena->>Store: Append to RecordBatches
    Store->>Queue: Enqueue Job (Lock-Free)
    Queue->>Index: Parallel Ingest & TurboQuant (Lock-Free Workspace Ring)
    Index->>Index: Update Graph/Index (COW Publication)
    Index-->>Client: Acknowledge (ID Range)
```

- **ParallelRecordReader**: Distributes Arrow IPC decoding across multiple CPU cores.
- **Reorder Buffer**: Ensures that batches are committed to the WAL and storage in the exact order they were sent by the client, even if decoding happens out of order.
- **BufferedWAL & Group Commit**: The `BufferedWAL` utilizes a highly efficient double-buffering architecture coupled with `PatchableBuffer` and `syncWaiter` primitives. This swap-buffer strategy enables zero-allocation, high-throughput logging with strict sequential persistence before acknowledgment.
- **GPU-Accelerated Ingestion**: Offloads HNSW upper-layer greedy searches and neighbor pruning to the GPU (Metal/CUDA) to eliminate CPU-GPU 'ping-pong' overhead.

---

## 5. Data Lifecycle

### 5.1 Eviction & TTL

Longbow automatically manages memory pressure and data staleness through active eviction policies.

#### Time-To-Live (TTL)

- **Behavior**: Removes datasets that have not been accessed within a configured duration.
- **Configuration**: Set `LONGBOW_TTL` (e.g., `24h`) to enable automated cleanup of transient caches.

#### Least Recently Used (LRU)

- **Mechanism**: Triggered when memory usage approaches `LONGBOW_MAX_MEMORY`.
- **Action**: Evicts the least active datasets to make room for new high-priority writes.

#### Slab Eviction

When the heap exceeds 60% of `MaxMemory`, the `GraphLayerEvictionManager` evicts HNSW Layer 0 to disk (hot/cold graph separation), keeping higher layers in memory for search performance.

### 5.2 Deletions & Tombstones

Longbow implements a high-performance, non-blocking deletion model inspired by LSM-trees. Instead of immediately re-writing large segments of the index or data files, it utilizes a "Soft-Delete" strategy that ensures consistent search performance with minimal mutation overhead.

#### The Tombstone Mechanism

When a record is deleted or updated in Longbow, it is not immediately removed from memory or disk. Instead:

1. **Tombstone Marking**: The system identifies the physical location (Batch Index + Row Offset) of the record.
2. **Bitset Update**: A bit is set in a **Tombstone Bitset** associated with the specific Arrow RecordBatch containing the data.
3. **Primary Index Removal**: The record ID is removed from the `PrimaryIndex` (mapping IDs to locations), preventing new queries from finding it via ID.

#### Why Tombstones?

- **Speed**: Setting a bit in a bitset is a sub-microsecond operation.
- **Concurrency**: Multiple threads can mark tombstones simultaneously without complex locking of the underlying data arrays.
- **Search Masking**: Longbow's SIMD-accelerated distance kernels use the tombstone bitset as a mask. Deleted records are skipped at the lowest level of the compute pipeline, incurring zero performance penalty during search traversal.

#### Upserts

Longbow treats updates as an atomic **Delete + Insert** operation:

1. The existing version of the ID is tombstoned.
2. The new version is appended to the current active RecordBatch.
3. The `PrimaryIndex` is updated to point to the new location.
4. The WAL (Write-Ahead Log) records both actions to ensure consistency after a crash.

### 5.3 Compaction

To prevent "dead space" from accumulating, Longbow's **Compaction Worker** monitors fragmentation.

- **Fragmentation Ratio**: Each dataset tracks the ratio of tombstoned rows to total rows.
- **Threshold**: When a batch exceeds a threshold (typically 20%), it is marked for compaction.
- **Squashing**: During compaction, the worker creates a new, dense RecordBatch by copying only the active (non-tombstoned) rows.
- **Atomic Swap**: The old batch is released, and the new batch is integrated into the dataset. The `SlabArena` then reclaims the memory from the old batch.

### 5.4 Namespace Interaction

Namespaces provide a bulk lifecycle management layer:

- **Bulk Deletion**: Deleting a namespace recursively drops all contained datasets and removes its durable ACL record from the RBAC secrets provider.
- **Resource Reclamation**: When a namespace is deleted, its memory is immediately returned to the system-wide pool, and its persistent snapshots/WAL logs are purged from the filesystem.
- **Isolation**: Tombstones are scoped to a dataset within a namespace. Deleting a record in one namespace has no effect on identical IDs in another namespace.
- **Declarative Bootstrap**: `LONGBOW_STARTUP_NAMESPACE_POLICIES` (or `--startup-namespace-policies`) provisions namespace objects and ACLs during server initialization, before any listener accepts traffic. Every key ID in a startup ACL must resolve to a registered API key. Durable policies are stored with API keys in the configured secrets provider; `ephemeral: true` policies remain process-local and are removed on restart.
- **Restart Rehydration**: durable namespace policies are loaded from the secrets provider with the API keys and recreate their namespace objects, including namespaces that contain no replayed datasets.
- **Replay Pruning**: WAL/snapshot replay happens before RBAC rehydration. After ACLs are loaded, datasets and namespace objects without a durable owner are dropped so deleted or ephemeral namespaces cannot be resurrected by old records.

### 5.5 Operational Best Practices

- **Monitor Fragmentation**: Tombstone pressure shows up as batch count and memory fragmentation -- watch `longbow_dataset_record_batches_count{dataset}` (high = fragmentation) alongside `longbow_memory_fragmentation_ratio` (reserved vs. used).
- **Tune Compaction**: If your workload involves heavy updates, shorten `LONGBOW_COMPACTION_INTERVAL` (default `30s`) or lower `LONGBOW_COMPACTION_TARGET_BATCH_SIZE` (default `10000`) to reclaim memory more frequently. Compaction is enabled by default via `LONGBOW_COMPACTION_ENABLED`; `LONGBOW_COMPACTION_MIN_BATCHES` (default `10`) gates how many fragmented batches must accumulate before a dataset is considered for compaction.
- **Bulk Cleanup**: For temporary data (e.g., a per-session cache), prefer using a dedicated **Namespace** and deleting the entire namespace when the session ends, rather than deleting individual records.

---

## 6. Temporal Capabilities & Versioning

Longbow supports time-travel queries and multi-version concurrency control (MVCC) for evolving datasets.

### 6.1 Temporal Search

Find vectors as they existed at a specific point in time or within a sliding window:

- **As-Of Search**: `search_type: "as_of"` at timestamp $T$.
- **Range Search**: Retrieve all updates within $[T_{start}, T_{end}]$.
- **Sliding Window**: Search the $N$ most recent vectors back from now.

`TemporalIndex.SearchAsOf`, `SearchRange`, and `SearchSlidingWindow` are all served by the **temporal columnar index** (`internal/store/temporal_columnar.go`). The `TemporalTree` maintains an immutable struct-of-arrays snapshot -- parallel `ts`, `groupOff`, `ids`, and `norms` columns flattened out of the chunked tree -- published through an `atomic.Pointer`. Writers mark the snapshot dirty under the tree's write lock and publish a rebuilt one; readers load the pointer and search without taking any lock, so a query never contends with an insert. A timestamp range resolves to a group range via a lower-bound descent over the sorted `ts` column, dispatched across scalar, 4-way unrolled, and AVX2 `VPCMPGTQ` kernels with a scalar fallback on CPUs without AVX2. Rebuilds are O(n) but amortized over a growth window.

### 6.2 Version History

Maintain a log of changes per vector ID (configured via `LONGBOW_TEMPORAL_MAX_VERSIONS`). This allows for audit trails and tracking model drift over time.

`VersionHistory` uses the same columnar design as the temporal index, in `internal/store/version_history.go`. Every version is grouped into two flat columns -- a prefix-sum `entOff` plus per-version `ts` and `vers` -- and an immutable `versionHistoryIndex` snapshot is published through an `atomic.Pointer`. A point-in-time lookup therefore costs one ID resolution (a dense offset column for in-range IDs, a sparse slot map otherwise) plus a **binary search over a cache-dense `int64` timestamp column**, instead of a scan over per-ID slices. Resolving many IDs at a single timestamp (`GetVersionsAtBatch`) reuses the same lookup per ID, so batch temporal filters stay on the fast path.

### 6.3 Schema Evolution & Live Constraints

Longbow allows datasets to enforce strict or evolving metadata schemas (`internal/store/schema_constraints.go`) without requiring re-indexing or downtime.

- **Evolution Modes**: Supports `strict`, `backward`, and `additive` modes registered per dataset via `RegisterSchema` (`POST /api/v1/schemas`, `longbow-cli register-schema`).
- **Column Constraints**: Enforces `Required`, `NotNull`, `Unique`, `DefaultValue`, `RegexPattern`, and `AllowedValues` directly inside `StoreRecordBatch` (`ValidateRecordBatch`) before WAL or memory mutation.
- **Zero-Downtime Migration & Streaming Views**: `MigrateSchema` evolves live dataset schemas and backfills default values, while `applyBatchToMemory` automatically triggers `MaterializedViewManager.OnBatchIngested` for streaming materialized views (`internal/store/materialized_views.go`).

### 6.4 Geospatial Columnar Grid

Geospatial filtering (`internal/store/morton_grid.go`) is backed by a **Morton (Z-order) grid** rather than a flat scan. Each `(lat, lon)` is quantized onto a per-axis cell grid and bit-interleaved into a 64-bit Z-order code (`mortonEncode`/`mortonDecode`), which preserves locality: points near each other on the globe land in nearby codes, so a bounding box maps to a contiguous set of cells. `NewMortonGrid` defaults to 12 bits per axis -- $2^{12} \times 2^{12}$ cells over the globe, roughly 5km x 8km at the equator -- and `NewMortonGridWithResolution` raises it up to the 32-bits-per-axis limit of a 64-bit code for fine-grained boxes.

Cells are stored in a non-recursive open-addressed directory keyed by Fibonacci-hashed codes, doubling and rehashing at a 0.7 load factor, with the directory pre-sized up to $2^{20}$ slots. A cell is a filter, not an answer: `QueryRadius` converts the radius to a lat/lon bounding box (`BoundingBox`) and `appendBox` prunes cells by overlap and points by an inclusive lat/lon test, so it is a conservative superset. The exact great-circle test -- `HaversineDistance(center, p, 6371.0)` in `GeoPredicate.IsMatch` (`internal/store/geo_search.go`) -- is applied to the surviving candidates, so radius queries return no false positives or negatives.

---

## 7. Hardware Acceleration

Longbow is optimized for heterogeneous hardware, providing native support for NVIDIA GPUs (CUDA), Apple Silicon (Metal), and Google TPUs (Ironwood) for high-performance vector search and ML inference.

### 7.1 Acceleration Platform Matrix

| Platform | Backend | Hardware | Memory Model | Status |
| :--- | :--- | :--- | :--- | :--- |
| **Linux (NVIDIA)** | **CUDA** | RTX/A-series/H-series | Dedicated VRAM | Production |
| **macOS (Apple)** | **Metal** | M1/M2/M3/M4 | Unified Memory | Production |
| **Google Cloud** | **TPU** | v7x (Ironwood) | HBM + VMEM | Unsupported / Untested |
| **Cross-Platform** | **SIMD / AMX** | AVX-512 (FP16/VNNI), AMX, AVX2, ARM SVE2, NEON | System RAM | Production |

### 7.2 NVIDIA CUDA Acceleration

Optimized for data center workloads on Linux.

- **Kernels**: Custom distance (L2, Cosine, IP) and HNSW traversal kernels written in CUDA C++, including native complex128/complex64 variants for all distance metrics.
- **Memory**: Leverages high-bandwidth VRAM with zero-copy tensor bridges for Arrow Flight integration.
- **Tuning**:
  - `LONGBOW_GPU_ENABLED=true`
  - `LONGBOW_GPU_MEMORY_LIMIT`: Configurable VRAM pool size.
  - `LONGBOW_MATH_DISPATCH`: Route EMLGo selectively by type and scale (auto/eml/standard).

### 7.3 Apple Metal Acceleration

Optimized for local development and edge inference on Apple Silicon.

- **Unified Memory**: Metal leverages the M-series unified memory architecture, eliminating expensive CPU-to-GPU copies.
- **MPS Integration**: Uses Metal Performance Shaders for highly optimized vector math.
- **Automatic Detection**: Longbow automatically detects and utilizes the Metal backend on macOS (ARM64) when built with the `gpu` tag.

### 7.4 Google TPU (Ironwood) Code (Unsupported / Untested)

Existing TPU backend code in-tree targets Google's TPU v7x architecture, but currently remains **unsupported and untested** (`Dockerfile.tpu` was removed):

- **HBM Support**: Designed around 192GB of High Bandwidth Memory for vector indices.
- **VMEM Scratchpad**: Targets 16MB of SRAM (VMEM) for distance calculations.
- **Status**: Unsupported and untested; no TPU Docker image or CI verification is currently maintained.

### 7.5 SIMD & AMX Acceleration

- **AVX2/AVX-512**: Featuring optimized `brayCurtisAVX2Kernel`, activation kernels (`exp`, `softmax`), and native AVX-512 FP16 half-precision kernels (`vaddph`, `vmulph`). AVX-512 explicitly typed kernels (e.g., `Float16`, `Float64`) are generated via Avo with rigorous type safety and memory alignment.
- **AMX (Intel Advanced Matrix Extensions)**: Hardware matrix tile registers (`tileloadd`, `tdpbf16ps`) on Sapphire Rapids and Emerald Rapids Xeon CPUs for batched quantized dot products.
- **ARM SVE2 / NEON**: Scalable Vector Extension 2 (dynamic 128 to 2048-bit vector width) and NEON 128-bit SIMD for ARM64 architectures (Apple Silicon, AWS Graviton 3/4).
- **TPU Kernels**: In-tree prototypes for F16/Complex kernels (currently unsupported and untested).
- **TurboQuant / TurboQuant2**: SIMD-accelerated bit-packing (2-bit to 8-bit) delivering 4x-64x compression with fast approximate distance computation.

### 7.6 AVX-512 Activation Kernels (exp, softmax)

GraphRAG re-scoring and temporal search modes apply `softmax` and `exp` to score vectors, accelerated by a 5-term minimax polynomial approximation in AVX-512.

```math
exp(x) approx 2^f * 2^n
  where z = x * log2(e)
        n = floor(z + 0.5)         -- via VRNDSCALEPS
        f = z - n                  -- fractional part
        2^f approx c0 + f(c1 + f(c2 + f(c3 + f(c4 + f*c5))))
        2^n = (n + 127) << 23      -- IEEE 754 exponent trick
```

### 7.7 GPU-Resident HNSW Traversal

Starting in v0.2.3, Longbow supports full GPU residency for the HNSW graph topology:

- **Graph Synchronization**: Adjacency lists (offsets, neighbors) are mirrored in unified GPU memory.
- **Greedy Search Kernel**: Offloads the upper-layer traversal (hopping from entry point to level 0) to the GPU.
- **Parallel Distance Reduction**: Uses threadgroup shared memory to find the best neighbor in parallel, significantly faster than sequential CPU traversal.

### 7.8 Hybrid Search Strategy

Longbow uses a multi-stage search strategy for optimal resource utilization:

1. **Candidate Generation**: Coarse-grained filtering on GPU for massive speedups.
2. **Refinement**: CPU-based HNSW traversal for final precision and tombstone filtering.
3. **Fallback**: Seamlessly falls back to CPU-only SIMD kernels if acceleration hardware is unavailable or under heavy contention.

---

## 8. RDMA Networking

For distributed search across accelerated nodes, Longbow implements **RDMA over RoCEv2**. This allows pushing Arrow batches directly from a client into a remote node's GPU VRAM, bypassing the OS network stack. The RDMA handshake is a gRPC service and uses the same authentication interceptors as the Flight listeners, including for health checks.

---

## 9. Search Execution Pipeline

The search pipeline coordinates between multiple indices, filters, and rerankers to provide high-precision results.

```mermaid
graph TD
    subgraph Context["Thread-Safe State"]
        Ctx["ArrowSearchContextPool<br/>(Lock-Free Ring)"]
    end

    subgraph Query["Query Input"]
        V[Query Vector]
        F[Metadata Filter]
    end

    subgraph Search["Vector Search"]
        HNSW[HNSW Layer Search]
        GPU[GPU Brute-Force/PQ]
        HNSW & GPU --> Merge[Initial Result Merge]
    end

    Ctx -.->|Borrow Context| HNSW

    subgraph Filtering["Post-Filtering"]
        Merge --> Bitset[Bitmap/Bloom Filter]
        Bitset --> Valid[Validated Candidates]
    end

    subgraph Scoring["Scoring & Reranking"]
        Valid --> Graph[GraphRAG Expansion]
        Graph --> Rerank[ML Reranker / Cohere]
        Rerank --> Final[Top-K Results]
    end

    V --> HNSW & GPU
    F --> Bitset

    subgraph GPU_Flow["GPU Acceleration Path"]
        HNSW -.->|Upper Layers| Greedy[GPU Greedy Search Kernel]
        Greedy -.->|Level 0| Search0[CPU/GPU ef-Search]
        Search0 -.->|Refine| Prune[GPU Neighbor Pruning]
    end
```

---

## 10. GraphRAG & Graph Rendering

Longbow integrates a high-performance **GraphStore** that enables Retrieval-Augmented Generation (RAG) through complex knowledge graph traversal.

### 10.1 Adaptive Expansion Pipeline

The graph engine supports adaptive dispatch between CPU and GPU based on workload size.

```mermaid
graph TD
    subgraph Query["Query Phase"]
        Q[Vector Query] --> HNSW[HNSW Search]
        HNSW --> Results[Top-K Results]
    end

    subgraph Expansion["Graph Expansion"]
        Results --> Dispatch{Count > 5000?}
        Dispatch -- No --> CPU[CPU BFS / Lock-Free Map]
        Dispatch -- Yes --> GPU[GPU CSR / Metal Performance Shaders]
    end

    subgraph Rerank["Post-Processing"]
        CPU --> Score[Softmax Reranking]
        GPU --> Score
        Score --> Final[Top-K Context]
    end

    Final --> RAG[LLM Generation]
```

- **CSR (Compressed Sparse Row)**: Used on the GPU for efficient parallel traversal of large graphs.
- **Lock-Free Edge Map**: Used on the CPU for high-concurrency small-scale expansions.

---

## 11. Memory Management & GC

### 11.1 GCTuner (`internal/memory/gc_tuner.go`)

Longbow uses an aggressive GC tuner that adjusts `debug.SetGCPercent()` on a 500ms interval:

- **Arena-aware**: Monitors Go heap vs. off-heap (slab) allocations
- **GOGC range**: 10-100 (floor prevents OOM during ingest bursts; ceiling limits CPU waste)
- **Disabled when**: `MaxMemory <= 0` (no memory limit configured)

### 11.2 AdaptiveGCController (`internal/store/store_config.go`)

A secondary controller that adjusts GOGC based on ingestion pressure. When `MaxMemory > 0`, the AdaptiveGCController is disabled to prevent thrash between two competing tuners -- only the GCTuner manages `debug.SetGCPercent()`.

---

## 12. Lifecycle & Shutdown

### 12.1 Graceful Shutdown

On SIGINT/SIGTERM the shutdown is sequenced in two layers: the process-level gRPC drain in `main()`, and the store-level `VectorStore.Shutdown`.

**Store shutdown** (`internal/store/shutdown.go`, sequenced steps bounded by the caller's context):

1. **Stop background workers** -- signal every background worker to stop.
2. **Wait for pending overflow jobs** -- block until in-flight overflow (spinner) jobs have enqueued.
3. **Drain the index queue** -- flush queued index work before persistence is closed.
4. **Wait for workers** -- join the tickers and cleanup goroutines so nothing touches persistence afterwards.
5. **Final snapshot** -- safe only once workers are stopped; skipped entirely under `LONGBOW_SHUTDOWN_SKIP_FINAL_SNAPSHOT=true`.
6. **Close persistence** -- close the WAL batcher and storage engine.

**Process shutdown** (`cmd/longbow/main.go`): stop the RDMA server, sleep 2s to let pending pprof collections finish, then run `GracefulStop()` on the data and meta servers plus the metrics server under a **15s** `shutdownCtx`, falling back to a hard `Stop()` on timeout. `vectorStore.Close()` is invoked **after** that drain completes, and it builds its **own 120s context** (`Close()` is an alias for `Shutdown(context.Background())` with a 120s timeout, reduced to 2s under test mode). The two timeouts are independent: the 15s budget covers only the gRPC drain, while the final snapshot and persistence close are governed by the store's own 120s budget.

### 12.2 Benchmark Mode Fast-Exit

When `LONGBOW_SHUTDOWN_SKIP_FINAL_SNAPSHOT=true`, the server skips the entire shutdown sequence and exits immediately from `main()`. This is used by the benchmark orchestrator where data is ephemeral:

- No gRPC `GracefulStop()` -- the process simply exits, letting the OS close sockets
- No `vectorStore.Close()` -- benchmark data is deleted immediately after
- Cuts per-config shutdown overhead from 25-30s to <50ms
- Prevents port `TIME_WAIT` delays on rapid restart

---

## 13. gRPC Configuration

### 13.1 Message Size Limits

The gRPC wire protocol uses a 4-byte length prefix, capping individual messages at ~4 GB. Longbow configures:

| Setting | Default (server) | Benchmark value |
|---------|-----------------|-----------------|
| `MaxRecvMsgSize` | 2 GB | 20 GB |
| `MaxSendMsgSize` | 2 GB | 20 GB |
| `InitialWindowSize` | 1 MB | 1 MB |
| `MaxConcurrentStreams` | 250 | 250 |

The 20 GB config accommodates large payloads (e.g., 500k x 3072 x 4 = 5.7 GB for Arrow Flight DoPut). However, the wire-protocol 4 GB limit means individual messages must be chunked -- the bench-tool uses 25k-row batches to stay under this limit.

### 13.2 Keepalive & Flow Control

- **Keepalive**: 2h interval, 20s timeout (configurable via env vars)
- **Initial window**: 1 MB per-stream, 1 MB per-connection
- **Compression**: gzip (configurable, disabled in benchmarks for latency)

---

## 14. Metrics & Observability

Storage health is exposed over Prometheus. The listener reads `LONGBOW_METRICS_ADDR` directly and falls back to `:6000` when it is unset -- the `0.0.0.0:9090` value in the config struct is logged and validated but is not what binds the socket, so a bare binary serves metrics on port 6000 unless you set the variable.

- `longbow_evictions_total{reason="..."}`: Records evicted due to memory limits. The `reason` label exists, but no `ttl` or `lru` value is ever emitted, so do not alert on those values.
- `longbow_wal_bytes_written_total`: WAL throughput.
- `longbow_remote_storage_duration_seconds{provider="s3|gcs"}`: Latency of remote operations.
- `longbow_remote_storage_ops_total{status="success|error"}`: Remote operation counters.
- `longbow_memory_fragmentation_ratio`: System memory reserved vs. used (fragmentation indicator).
- `longbow_slab_fragmentation_ratio{size="..."}`: Fragmentation of the off-heap slab pools (pooled vs. active).
- `longbow_gpu_memory_bytes`: VRAM/HBM utilization.
- `longbow_onnx_inference_duration_seconds`: Latency per backend.
- `longbow_simd_static_dispatch_type`: Active CPU kernel type.
- `longbow_wal_replication_latency_seconds`: WAL replication health.
