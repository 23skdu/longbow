# Longbow Roadmap

This project is released under the [Unlicense](https://unlicense.org).

This is the canonical, forward-looking roadmap. It lists **only remaining work**.
Completed milestones are not repeated here; their results are recorded in
[`development/performance.md`](development/performance.md),
[`development/gates.md`](development/gates.md),
[`development/testplan.md`](development/testplan.md), and git history.

Priorities are deliberately narrow:

The previous P0 (encrypt S3/GCS backups and snapshots at rest) and P1 (AWS IAM/EKS role derivation & Pod Identity, end-to-end S3/GCS backup encryption enforcement, TLS/certgen CLI & Helm templates, global-admin crypto posture/rotation API, `LBE2` + FIPS 203 `ML-KEM`/HPKE wrapping, FIPS 204 `ML-DSA` token/OIDC/manifest signing, CNSA 2.0 `SHA-384` integrity, mesh TLS/gossip AEAD, and PQ TLS 1.3 strictness) are complete; see [`security-compliance.md`](security-compliance.md), [`deploy.md`](deploy.md), [`rbac.md`](rbac.md), and [`api.md`](api.md).

- **P0** blocks a release or leaves a shipped kernel/artifact incorrect.
- **P1** closes high-priority production security, cloud identity, or operational gaps.
- **P2** is structural or test-depth work that reduces future risk.

Guardrails are not roadmap items. Always-on RBAC, namespace ACLs, OIDC
Federation, durable secret storage, 100% godoc coverage, 100% package-level
unit/fuzz coverage, the module-size guardrail, and the observability, accuracy,
oracle, search, and soak gates must remain green while this work proceeds.

The ten steps below come from a full-codebase audit on 2027-01-01 (index,
SIMD/GPU, storage/distributed, search features, benchmarks/gates; evidence in
[`development/performance.md`](development/performance.md) §0e/§4 and
[`development/gates.md`](development/gates.md)). They are ordered P0 then P1.
Three facts motivate the ordering: every timed number in tree is AVX2-only
while AVX-512/AMX/SVE2 coverage is emulation-only; the only scale recall gate
(dim 32, ef=128) reports Recall@10 = 0.86 at 1M while production defaults
(ef=50) are unmeasured; and filtered search runs at ~150–220 QPS at 1M against
~1,000–3,300 dense QPS for every dtype. The P1 recall gate is the
verification instrument for the accuracy items; the P0 durability item is
independent of it.

## P0 — Fix ARM64/SVE2 dispatch: stop returning zero distances on Linux ARM

The NEON dispatch table calls `amx.DotAMX`/`L2AMX` for dim ≥ 1024, which on
Linux ARM64 are stubs returning `0, nil`
(`internal/simd/dispatch_tables.go:346`, `internal/simd/amx/amx_stub.go`) —
wrong distances, not just slow ones. `configureTierInitializers` has no
`sve2` case, so SVE2 machines (Graviton 3/4) silently get the generic Go
auxiliary tier despite real SVE2 float kernels; NEON match/sum/max/min/matMul
kernels exist but are wired to generic Go (`internal/simd/simd_arm64.go:335`).
On amd64, AVX2 UnpackTQ2/TQ4 assembly and the VBMI `packTQ2AVX512VBMIKernel`
are never dispatched (`layerAVX2` overrides only `UnpackTQ8`;
`UnpackTQ2AVX512VBMI` calls the generic wrapper,
`turboquant_avx512_amd64.go:54`), and `euclideanPQVNNI` calls a RET-only stub
when VNNI is present. Further RET-only kernels (Manhattan/Chebyshev AVX2,
all `*ToFloat32`, PQ/ADC VNNI) sit behind plausible names
(`kernels_manual_amd64.s:109,121,181`, `kernels_reductions_amd64.s`).

Deliverables:

- Replace `amx.*` calls in the NEON table with `dotNEON`/`l2SquaredNEON`
  (Darwin Accelerate only behind darwin+cgo); add Gate 5 oracle-parity tests
  for Linux ARM64 at dims 128/1024/3072 covering dot/L2²/cosine.
- Add the missing `sve2` tier (= NEON auxiliary); wire the existing NEON
  match/reduction/matMul kernels or delete them.
- Wire AVX2 UnpackTQ2/TQ4 and VBMI `packTQ2` behind `HasVBMI`; fix
  `UnpackTQ2AVX512VBMI` to call its kernel.
- Delete RET-stub symbols or make them trap explicitly, so silent-zero
  cannot recur; audit every dispatch-table entry against an actually-called
  kernel.
- Generate the missing 256d kernels (all tiers) and the amd64 1536d kernel
  from the existing avo generators, or remove the README dimension table
  claims (`README.md:132-145`) until they exist.

Exit criterion: ARM64 oracle gate passes at dim ≥ 1024; Intel SDE AVX-512 and
ARM64 CI green; a dispatch audit shows no reachable RET-stub kernel.

## P0 — Durability and storage lifecycle: honest ack, durable deletes, bounded recovery

The write path promises more than it keeps. `DoPut` acks after two channel
sends, before WAL flush, fsync, replication, or indexing
(`internal/store/engine/ingest_admission.go:352-368`); on WAL queue-full the
batcher errors are only logged while memory apply proceeds, so WAL and memory
diverge silently (`internal/storage/batched_wal.go:195-205,425-433`,
`engine/store.go:898-908`), the WAL `ErrCh` has no production consumer
(`internal/storage/engine.go:160-165`), and under default async fsync a
sub-1 MiB trickle write may never fsync (`async_fsync.go:20-28`) — contrary to
the synchronous/quorum claims in `docs/architecture.md:194-204`. Deletes and
dataset drops write no WAL record and resurrect after restart
(`engine/store_actions.go:309-427`); snapshots store only
`id int32 + vector float32`, dropping metadata, IDs > 2³¹, precision, and
tombstones, and restore rebuilds no secondary indexes
(`internal/storage/parquet.go:17-21,211-217`,
`engine/store_persistence.go:236-255`). There is no periodic snapshot
(`SnapshotInterval` is stored but never read, `storage/engine.go:28`) and no
WAL rotation (`MaxWALSize` is discarded, `engine/store.go:252`), so crash
recovery replays all history since the last graceful shutdown, and the
capture/truncate sequence can lose batches present in the WAL but not yet in
memory (`store_persistence_methods.go:39-71`, `storage/engine.go:260-321`).
Default-on compaction additionally reorders batches, updates only the string
primary index, and has a suspect remap (`dataset_compaction.go:142-150,277-281`)
with its config never wired from `cmd` (`compaction.go:48-65`).

Deliverables:

- Group-commit acknowledgement: per-sequence completion waiters from
  `WALBatcher.flush` through `processPersistenceJob` to `flushPutBatch`;
  durability levels `async`/`group_commit`/`sync`; a WAL failure fails the
  batch and does not apply it to memory; consume `ErrCh` into store health
  and a metric.
- WAL-record delete/drop operations. Snapshot format carries full schema
  (Arrow IPC or full-schema Parquet) plus tombstone bitsets; restore rebuilds
  all primary indexes and BM25/temporal/geo/DiskStore (or marks them
  lazy-rebuild-pending); stream snapshot write/read by row group instead of
  whole-file buffers.
- Segmented WAL honoring `MaxWALSize`; snapshot ticker honoring
  `SnapshotInterval` or bytes-since-snapshot, capturing up to a watermark
  sequence S (drain persistence to S, manifest per-dataset lastSeq, delete
  only segments ≤ S). Torn-tail replay truncates at the last good offset and
  starts degraded with a metric — never `Panic` on a corrupt tail.
- Compaction correctness before tuning: wire the `cmd` config, sane defaults
  (min batches ≥ 10), squash in place without reordering batches, update all
  three primary indexes atomically, real filtering for every Arrow type (or
  skip the batch), numeric-ID compaction tests.
- Read-your-writes: `PutResult` carries the last sequence in app metadata;
  search accepts `minSeq`/`waitForIndexing` bounded by a per-dataset applied
  watermark. The index queue blocks (backpressure) instead of dropping jobs
  on overflow — or a WAL-backed re-enqueue scanner closes watermark gaps;
  the silent `efConstruction` 400→100 degradation under backlog becomes a
  metric and opt-in.
- One replication mechanism: the WAL replicator excludes self, targets
  `RingManager.GetPreferenceList(key, RF)` (default RF=2) instead of
  broadcast-to-all, dedupes by sequence on receivers, and surfaces lag/failure;
  delete the dead `PeerReplicator`/`QuorumManager`/`mesh/sync` systems. Wire
  `ParallelRecordReader` into `DoPut` (it has zero production callers) and
  shard persistence workers by dataset hash. Fix the Helm hard-limit env name
  (`LONGBOW_MEMORY_MAX_HARD` → `LONGBOW_MAX_MEMORY_HARD`,
  `helm/longbow/templates/deployment.yaml:161`).

Exit criterion: a kill-9 (not graceful-`Close`) end-to-end test shows
group-commit-acked writes survive, deletes stay deleted, and a
snapshot-restored dataset answers filtered/ByID queries identically; recovery
replays only the post-snapshot tail; no acked write is lost in the chaos test.

## P0 — Bulk-graph quality: unstrand nodes, relink intra-batch neighbours, rewire tombstones

Bulk-built graphs can strand nodes that no `ef` can ever reach. Sub-batches
of 64/1024/4096 nodes link against the same frozen pre-batch graph, so a new
cluster arriving in one batch never sees its true neighbours as candidates
(`internal/store/index/hnsw/bulk_linker.go:236-341`). The proximity-gated
chain link (`bulk_linker.go:424-437`) is the exact gate a shipped-contract
test documents as reverted after TQ4 reachability fell 98.2%→81.8% and TQ8
97.9%→86.8% (`arrow_hnsw_bulk_chainlink_test.go:11-27`); the P3 inbound-edge
rescue that compensates is gated by `InboundEdgeGuardEnabled`, whose code
default is true (`neighbor_ops.go:587-597`) but which Helm forces to `"0"`
(`helm/longbow/values.yaml:162`) — so Helm deployments lose the rescue, and
the contract test passes only because test env leaves the guard unset. The R8
sampled reachability floor (0.80 over 20 sampled nodes) can pass a graph with
~18% stranded (`bulk_repair.go:241-266`). Separately, tombstone repair exists
but never runs in production: `RepairTombstones`/`StartRepairWorker` have no
production callers, the repair agent is disabled by default and float32-only
with an O(N) orphan scan, and `getVec` returns nil for 14 of 15 dtypes
(`hnsw_repair.go:17-241`, `hnsw_repair_agent.go:21-308`).

Deliverables:

- Decouple P3 from the pruning guard: `ensureInboundEdge` from the nearest
  geometric neighbour runs unconditionally in the bulk linker; the chain
  link is only a fallback when indegree is still 0. Resolve the code-vs-Helm
  default contradiction so one documented default holds everywhere.
- Intra-sub-batch visibility: a second linkage pass after reverse edges,
  re-searching each node against the now-linked sub-batch (behind a flag,
  A/B on a clustered corpus), or cap sub-batch size at 1024 with the measured
  trade recorded.
- Wire tombstone repair in production: start the repair worker at index
  creation, trigger by tombstone fraction, generalise `getVec` to all 15
  dtypes via the typed accessors.
- Add a contract test that runs with `LONGBOW_HNSW_INBOUND_GUARD=0` (the Helm
  configuration), which current tests never exercise.

Exit criterion: reachability ≥ 99% at 20k and 100k (uniform and clustered;
Helm env including guard=0; float32/TQ4/TQ8); the P1 recall gate below is
green on bulk-built indexes; a tombstone-churn test shows bounded
degree/reachability decay.

## P1 — Gate Recall@10 at production defaults, in tests and in the benchmark

No gate measures recall at the configuration production ships. The sole scale
gate fixes dim=32, EfSearch=128, EfC=100, MMax0=32 and reports 0.86 at 1M
(`hnsw_scale_quality_test.go:43-50,122-168`); `TestRecallValidation` uses
M=48–96/EfC=400–1200 and skips without `TEST_LARGE`
(`recall_validation_test.go:38-102`); the benchmark harness disables sharding
(`scripts/benchmark/server_lifecycle.py:335-350`) while the binary enables
auto-sharding at 10k (`cmd/longbow/config.go:99-102`). The MockDataset
self-hit rate is ~69%, forcing relative-only gates with floors as low as 0.05
(`turboquant_graph_quality_test.go:292-431`) — a 69% self-retrieval on
exact-distance queries indicates a construction/search defect, not fixture
noise, and must be root-caused. The benchmark itself never computes recall
(`docs/development/testplan.md:255`, `scripts/benchmark/checkpoint.py:22-76`
gates QPS only), its corpus is uniform-random with ~100%-selectivity filter
tickets (`cmd/bench-tool/search_tickets.go:137-142`,
`corpus.go:133-257`), and there are zero filtered-recall tests. The only CI
perf gate is manual-dispatch, `continue-on-error`, dense-only against a
4-row 2026-09-23 baseline (`.github/workflows/ci.yml:15-41,324-352`). This is
how a disconnected graph shipped reporting fast QPS
(`performance.md:126-191`).

Deliverables:

- New production-default recall gate: dims 128/384 (768 at release), EfSearch
  ∈ {50, 128}, production/Helm M and MMax0, monolithic and auto-sharded,
  float32/int8/TQ4/TQ8/complex128; small `-short` form plus release-scale form.
  Root-cause the 69% MockDataset self-hit first.
- `bench-tool` computes Recall@10 against brute force per dtype × mode and
  writes it into the report; replace the `id>10` filter ticket with a
  selectivity sweep (100%/50%/10%/1%/0.1%); add a clustered-corpus scenario
  beside uniform (uniform recall ≈0.70 vs clustered ≈0.97 at 128d proves they
  are different benchmarks).
- Gate on it: `compare_baseline_file` fails on recall drop > 1 pt, p99,
  ingest vec/s, and bytes/vector — not QPS/index-time alone; regenerate
  `benchmarks/baseline_cpu.json` as a multi-mode baseline; make the
  interleaved A/B harness (`scripts/ab_benchmark.py`) the blocking CI gate on
  push/PR (`benchmark-ab.yml` does not exist today) and retire the advisory
  dense-only job.
- Sampled exact-vs-ANN telemetry per dataset (real recall/latency/index-type
  labels) as the prerequisite for the learned index and quantization tuner;
  until it exists, keep predictor dispatch disabled and fix or remove the
  poisoned labels (`store_learned.go:65-70` records `Latency: 0, recall=1.0`).

Exit criterion: a synthetic recall regression (efSearch 50→10, or TQ bits
4→2) fails PR CI; production-default Recall@10 is published for 100k/384d and
1M/128d in `performance.md`; the filtered-recall-vs-selectivity curve is
published.

## P1 — Wire the PID efSearch tuner; raise and adapt the efSearch floor

An ef tuner is constructed (initial ef 600 for int/TQ types, target recall
0.95, `arrow_hnsw.go:299-338`) but `GetCurrentEf()` has zero production
callers; layer-0 search seeds from `config.EfSearch=50` instead
(`navigation_search_beam.go:396-407`, SQ8 bumped to 100 only). The PID output
is in error units with a dt-scaled integral of ≈0 (`pid_tuner.go:39-69`), and
retry fires only when fewer than k results return, escalating ×1.5 at most
twice (`navigation_search_beam.go:478-497`). Meanwhile `docs/hnsw.md:124-132`
recommends ef=128 as the "good recall (default)" while stating the default is
50 (`hnsw.md:31,233`), and per-query `ef_search` is dropped entirely in the
DoGet, REST, and GraphQL paths (`store_query_search.go:143-148`).

Deliverables:

- Seed `baseEf` from `efTuner.GetCurrentEf()` for the types it was built for;
  rescale PID output into ef units and fix the integral term; trigger retry
  on k-th/(k+1)-th distance-gap instability, not only short results.
- Adaptive float floor: `ef = clamp(k·max(8, log2 N), 128, 512)` (or extend
  the tuner to float32); plumb per-query ef identically through DoAction,
  DoGet, REST, and GraphQL.
- Publish the ef→recall/QPS curve at 100k/384d and 1M/128d (via the gate
  above) and choose defaults from it.

Exit criterion: TQ4/int8 Recall@10 within 2 points of float32 on uniform and
clustered corpora; float32 Recall@10 ≥ 0.90 at 1M/128d under production
defaults; the QPS cost of the new floor (≤ 2× vs ef=50) recorded in the
baseline JSON.

## P1 — Quantization accuracy: residuals, real OPQ rotation, per-dimension SQ8, oversample-and-rescore

The IVF family encodes raw vectors with no residual and returns ADC top-k
directly: IVF-PQ retains full vectors but never rescores
(`ivf_pq_index.go:144-183,249-339`), IVF-OPQ has no nprobe default and its
`decodeVector` adds the centroid the encoder never subtracted
(`ivf_opq_index.go:64-81,172-301,736-742`), and the composite rationalises
raw-vector OPQ training in a comment (`ivf_hnsw_composite.go:148-152`).
HNSW-PQ's `TrainPQ` calls plain `Train`, never `TrainOPQ`, and builds the ADC
table from the unrotated query (`pq_training.go:45-66`,
`navigation_distance_setup.go:56-64`) — "OPQ" with an identity rotation.
SQ8 in the search path is a single global scalar frozen after the first 5,000
vectors (`arrow_quantization.go:32-92`); the tested per-dimension encoder is
unused (`scalar_quantization.go:91-136`) and the documented percentile
calibration exists only in docs. Binary quantization is never instantiated
in production and its integration test is skipped as a pre-existing bug
(`insertion_core.go:230-240`, `arrow_hnsw_bq_test.go:20`). TurboQuant accepts
1–3 bits whose round-trip cosine collapses to 0.00–0.82 (`turboquant.go:13-20`),
the dedicated TurboQuant2 encoder (cosine >0.70 at 2 bits) has no production
caller, and the QJL correction factor is a hard-coded ×0.1 heuristic
(`turboquant.go:407`). No quantized path oversamples-and-rescores: the only
exact rescore is over the ef-sized pool for float queries
(`parallel_search.go:349-449`).

Deliverables:

- Residual encoding in IVF-PQ/IVF-OPQ/composite (vector − coarse centroid at
  train/add/search, persistence format bump); `nlist ≈ √N` scaling heuristic
  and an OPQ nprobe default; IVF-PQ exact rescore from its existing
  `vectorStore` as the quick first step.
- HNSW-PQ: call `TrainOPQ` (10–25 iterations), rotate the query for the ADC
  table, re-encode; measure MSE/recall against plain PQ.
- SQ8: swap the search-path quantizer to per-dimension bounds (the existing
  tested encoder); implement percentile calibration or correct the docs —
  pick one.
- `SearchOptions`: `oversampling` (default 2× for quantized types) and
  `rescore` exact re-ranking of the final k from retained Arrow vectors,
  applied uniformly to PQ/SQ8/TurboQuant/BQ.
- BQ: centre at the mean, wire encoder + distance computer, or delete the
  flag and docs. TurboQuant: reject bits < 4 for the standard encoder at
  dataset creation (route 2-bit requests to a wired TurboQuant2 or reject);
  calibrate the QJL factor per (bits, dim) on a sample; A/B the bulk beam
  step-down (ef/2 ≥250k, ef/4 ≥1M, `arrow_hnsw_bulk.go:44-85`) that trades
  graph quality for build time at exactly the 1M scale.

Exit criterion: on a clustered corpus, IVF-PQ Recall@10 ≥ +10 points over the
raw baseline at equal nprobe; quantized HNSW within 2 points of float32 at
equal ef with rescore on; bits < 4 standard-TQ creation rejected in test; BQ
either passes its skipped test or is removed.

## P1 — Filtered search: real SIMD predicates and a selectivity-aware strategy

Filtered search is simultaneously the slowest mode (148–220 QPS at 1M for
every dtype, `performance.md` §0e.3) and the least accurate (Recall@10 0.38
at selectivity 1/3, ef=128, `predicate_traversal_test.go:434-440`). Despite
the README's "up to 5× QPS" claim, `MatchBatch` gathers scattered column
values into a fresh buffer and then calls scalar generic match kernels on
every architecture (`internal/query/hnsw_simd_predicate.go:133`; the AVX-512
match assembly is RET-only stubs, `kernels_manual_amd64.s:181`, and the real
NEON match kernels are wired to generic). The ef compensation
`ceil(k/selectivity × 1.25)` with selectivity floored at 1/128 computes
37 < baseEf 50 at selectivity 1/3 — i.e. no compensation exactly where 0.38
was measured (`navigation_search_beam.go:166-189,420-440`). Sharded filtered
search fetches a fixed `k*2` per shard and post-filters, and the bitmap path
sends a nil filter to shards (`sharded_hnsw_search.go:67,211-237`), starving
selective queries. The `filter_expr` AST also lacks `$ne/$in/$nin/$exists/$range`
parity with flat filters (`internal/store/types/filters.go:237-331`).

Deliverables:

- Real AVX-512BW match kernels (compare + movemask) and wire the NEON match
  kernels; eliminate the gather — scan Arrow buffers directly when a hop's
  ids are chunk-contiguous, else ingest-time per-dataset column arrays in
  chunk layout (the string-code pattern already exists).
- Strategy chosen by measured selectivity (bitmap cardinality, not a
  64-sample estimate): very low selectivity → exact scan of admitted ids
  (the brute-force path exists); mid selectivity → ef-scaled in-graph search;
  expose per-query `params: {ef, exact}` on all transports.
- Sharded: translate the bitmap to per-shard local ids and scale local k by
  selectivity; retire fixed `k*2` post-filtering.
- Complete the `filter_expr` AST (`$ne/$in/$nin/$exists/$range`, multi-key
  leaves, typed comparisons) to parity with the flat `Filter` list.

Exit criterion: filtered Recall@10 ≥ 0.90 at selectivity ∈ {1e-3, 1e-2, 1/3}
(100k, dims 128/384); filtered QPS ≥ 5× current at 1M (≈750+ for every dtype)
at selectivity 1/3; the README filtered-search claim is measured or corrected.

## P1 — Hot-path performance: fused TurboQuant kernels, slim traversal, real batching

Profiling (§4) shows the SIMD distance kernel is often not the cost.
TurboQuant distance spends 89.2% of time in scalar polar reconstruction
(47.8%), QJL correction (28.5%), and angle unpacking (12.9%) against 4.3% in
the SIMD L2 (`performance.md:180-188`); the NEON distance path is fully scalar
at every level and the generic fused QJL branches per element
(`simd_turboquant.go:230`). HNSW traversal prefetches three times per hop,
before visited-filtering, one 64 B line per call regardless of vector size,
re-resolving the slab per id (11.25% `GetWithGeneration`), and prefetch is a
no-op on ARM64 (`search_float32.go:124-180`, `distance_dispatch.go:582-619`,
`simd_generic.go:5`). The candidate min-heap grows unbounded (15.2% pprof)
because every candidate is pushed regardless of the current threshold, and
pruning pays `time.Now()` + `Observe` per pair (`simd/dispatch.go:62`,
`neighbor_ops.go:923`). Batch distance bypasses the real vertical-4 kernels
for the special dims 128/384/768/1024/3072, cosine batch is scalar Go on
every tier recomputing norms in 3 passes, float64/complex128 batch is a
per-vector loop (the 42.6% kernel hotspot), int8 VNNI is a `JMP` alias with
no `VPDPBUSD` (`int8_kernels_avx512_amd64.s:388`), `MicroBatchCoalescer` has
zero production callers, and per-search global EMLGo backend flipping races
concurrent mixed-dtype searches for ~0 inner-loop benefit
(`navigation_search_entry.go:16`).

Deliverables:

- TurboQuant: fused unpack→polar→QJL kernels (gather-LUT reconstruction on
  amd64, vectorised NEON reconstruction + branchless sign-blend QJL), widen
  the candidate batch beyond 4-way, use the precomputed code-pair matrices;
  bit-identical results gated by the existing batch-parity test.
- Traversal: one post-filter prefetch pass over unvisited neighbours through
  the search's `VectorChunkBatch`, prefetching `ceil(dimBytes/64)` lines
  (capped ≈8) including a real ARM64 prefetch; threshold-check before
  min-heap push with replace-root bounded to ef; remove residual per-call
  allocations in `ComputeBatch` and TQ `DecodeInto`.
- Metrics: per-pair timing sampled (1/1024) or removed; batch counters via
  sharded/pre-resolved label values (the `HnswSearchEarlyExitsSharded`
  pattern already in tree).
- Batch kernels: vertical-4 Euclidean/Dot at 128–1024d adopted behind the
  recall gate; vertical cosine with ingest-time norms for all types (3
  passes → 1); float64/complex128 vertical batch over the existing cast
  path; fused single-pass int64 cosine; real `VPDPBUSD` int8/uint8
  dot/cosine; `VPERMB` ADC gather where VBMI is present.
- Wire `MicroBatchCoalescer` into the Flight/REST search handlers with
  shared chunk resolution across coalesced queries; delete per-search global
  `mathutil.SetBackend` flipping (pass the backend explicitly at tensor call
  sites).
- Auto-enable NUMA (node 0 default, shard-aware) and probe io_uring at
  startup with a fallback metric, publishing the `--numa-compare`/`--iouring`
  A/B the harness already supports; unify the two WAL io_uring backends.

Exit criterion: TurboQuant index time at 1M ≤ 1.5× float32 (from 1105 s vs
420 s) and TQ dense QPS ≥ 80% of float32; the §4 hotspots (heap 15.2%,
`GetWithGeneration` 11.25%, `bytes.growSlice` 14.85%) each at least halved in
a fresh profile; dense QPS +20% at 1M with the recall gate unchanged.

## P1 — GPU: use the top-k and batched kernels that already exist

The CUDA search path does four `cudaMalloc`s per query, copies all N
distances back to host, and `sort.Slice`s on CPU — while
`launch_topk_kernel`/`select_topk_kernel` are defined but never called from
Go (`internal/gpu/cuda/cuda_index_search.go`,
`kernels_l2.cu:3,524`, `cuda_kernels_decl.h:47`). `SearchBatch` is a
sequential loop over `Search`. The HNSW↔GPU glue is unreachable: offload
requires ≥256 candidates but traversal blocks are 64
(`arrow_hnsw_compute_float32.go:412`, `search_float32.go:104`), and the hybrid
GPU bypass compares `len(query) < 256` — dimension, not work — disabling GPU
hybrid for every 128d search (`hnsw_gpu.go:345`). Metal's `find_top_k_heap`
runs the entire selection on one GPU thread (`kernels.metal:882`), and
`SearchGreedy`/`SearchBatchDistances` are CPU-fallback stubs. Measured
effect: CUDA frequently slower than CPU at 100k (float64 dense 507 vs 1151
QPS in legacy tables).

Deliverables:

- Persistent per-stream query/distances/topk buffers through the existing
  pinned pool (zero `cudaMalloc` in the search path); launch the topk kernel
  (segmented second pass for N > 256k) and copy back only k results.
- `SearchBatch` coalesces multi-query launches over the existing batched
  kernels. Fix HNSW glue by an N×dim work threshold: accumulate candidates
  across hops to reach the offload block, or per-64-block candidate-gather
  if a launch-latency A/B wins; remove the dimension-based hybrid bypass.
- Metal: parallel top-k (radix/block-reduce, not a `gid==0` heap); implement
  or delete the CPU-stub greedy/batch entry points.
- Fill or explicitly scope the missing kernels (CUDA int32/int64/uint32/
  uint64; Metal float64/int32/int64); any CPU fallback must be visible in the
  per-kernel GPU profile, not silent.

Exit criterion: CUDA brute-force ≥ CPU QPS at 500k (float32/int8) and ≥ 2× at
1M, with the kernel profile showing topk time dominant and no per-query
allocation; the HNSW GPU path is either reachable in benchmarks or removed
from docs.

## P1 — Fusion correctness, unified hybrid knobs, and missing search-stage features

Several advertised modes are real but rank incorrectly or cannot be tuned
where users actually call them. Federated fusion computes `1/(rrfK × rank)`
with an effective k of 0.6 (rank-1 dominance ~100× sharper than documented
RRF-60) and keys results by bare `VectorID`, so local ids from different
collections collide and merge (`federated_search.go:237,298,402,414`).
Global fusion drops the user's alpha (fixed 0.5) and buckets the local fused
stream as dense-only (`global_search.go:344-368`). In hybrid, Go zero-value
`alpha=0` silently means pure sparse, `rrf_k` is hardcoded 60 on Flight paths
and absent from `VectorSearchRequest` (`internal/core/query.go:100-121`), and
oversampling is fixed at 2k per modality (items ranked below 2k in one
modality are unrecoverable pre-fusion). `TuneBM25` writes only the
advanced-text manager; the arena/inverted engines serving hybrid keep
construction-time `k1=1.2, b=0.75` forever (`textsearch/text_search_advanced.go:47-66`,
`bm25/bm25_arena.go:365`). Reranking is a standalone action nothing in the
search path calls, the documented `mmr` strategy does not exist, and
`ExplainSearch` recomputes a synthetic breakdown instead of reporting the
real fusion (`provenance_explain.go:242-247`); provenance is RAM-only.
Temporal search carries no query vector — it enumerates versions ranked by
distance-to-origin (`temporal_search.go:35-47`). Geo `SearchBox` returns the
first k candidates in index order with `Distance: 0` and no centre ranking,
and its hybrid blend is a hardcoded unit-mismatched 0.5/0.5 with no
oversampling. There is no `score_threshold`, `offset`, scroll, or `group_by`
anywhere, and the multimodal embedder silently falls back to token-hash /
pixel heuristics on endpoint failure (`multimodal.go:92-197`).

Deliverables:

- Fusion fixes: federated `1/(k+rank)` keyed by `(collection, id)`; global
  threads alpha through and requests `raw_hybrid` from the local stream too;
  per-collection/per-peer k scaled by an oversampling parameter.
- One request shape on every transport: `alpha` unset distinct from 0,
  `rrf_k` and `oversampling` (hybrid fetch default raised to a configurable
  4k) and `ef_search` in `VectorSearchRequest`, identical across
  DoAction/DoGet/REST/GraphQL; keep weighted RRF, add optional
  normalized-score fusion; `raw_hybrid` sorted by score.
- BM25 that tunes: setters + persistence on `BM25ArenaIndex`/
  `BM25InvertedIndex` so `TuneBM25` reaches the hybrid path; analyzer options
  (stemming/stopwords) and field-weighted BM25F over the existing
  `TextColumns`; a `sparse_vector` (indices+weights) ingest/query field for
  learned sparse alongside BM25 (docs already describe SPLADE,
  `docs/vectorsearch.md:148`, but the type does not exist).
- Server-side rerank stage: `prefetch → fusion → rerank → limit` in the
  search request, with the documented `mmr` strategy implemented (and
  ColBERT-style MaxSim multi-vector implemented or the OpenAPI claim removed);
  `ExplainSearch` breakdowns emitted by the real fusion; provenance persisted
  through WAL/snapshots, not held in RAM only.
- Temporal similarity: optional `vector` (+ filters) fed through the existing
  segment-tree bitmap (`temporal_search.go:53-65`), keeping enumeration as a
  separate `list_as_of` mode. Geo: rank `SearchBox` by centre distance with
  real distances/scores, parameterise the hybrid blend α with
  oversample-then-blend, polygon search or remove `GeoPolygon`.
- Result API completeness: `score_threshold`, `offset`, scroll cursors, and
  `group_by` (top-m per payload value) wired into dense/hybrid search, plus
  facet counts on dense/hybrid results with numeric/range facets.
- Multimodal honesty: fail closed with an explicit error when no embedder is
  configured instead of heuristic embeddings; named multi-vector
  (per-modality) storage as the prerequisite shape for real CLIP/ColBERT.
- Transport-parity quick wins: typed Go search helpers in `client/`, GraphQL
  `federatedSearch` authorization + filters/ef arguments, REST `/search`
  accepting the full ticket fields, DoGet ByID returning user ids and real
  vectors (delete the duplicate handler), Python `temporal_search` requiring
  an explicit dataset, and doc fixes (`ExplainQueryPlan` endpoint and the
  phrase-fuzzy example, `docs/vectorsearch.md:563,614`).

Exit criterion: federated/global ranking matches single-node RRF on the same
corpus (rank correlation ≥ 0.99 in test); `alpha=0`/`rrf_k=10` honored
identically on all four transports; `TuneBM25` measurably changes hybrid
NDCG; temporal similar-to-X-as-of-T returns vector-ranked results;
`score_threshold`/`offset`/`group_by` are covered by extending Gate 13, not
by a new gate.

## P2 — Decompose `internal/store/engine`

The root `internal/store` facade is within budget and all compatibility gates
are green, but `internal/store/engine` still holds 199 production files. The
structural risk remains until that package is split along real domain
boundaries instead of being one large implementation directory behind a
facade.

Deliverables:

- Extract API handlers, RBAC actions, text search, streaming/parquet, and
  control-plane domains into focused subpackages with explicit host interfaces
  that avoid `*VectorStore`/`*Dataset` cycles.
- Move white-box tests with the code they cover and keep the root facade as the
  single compatibility surface for external callers.
- Reduce `internal/store/engine` to the same `<= 50` production-file budget
  used by the other core packages.

Exit criterion: the domain boundaries are real, no public API breaks, and
`make module-size-check` stays green without raising any limit.

## P2 — Deepen thin-package test depth

Every package now has unit and fuzz targets, but several of the newly extracted
packages have low statement coverage: `apihandlers`, `controlplane`,
`streaming`, and `index/ivf`. Presence gates alone do not prove their behaviour.

Deliverables:

- Add behavioural tests for request validation, error mapping, and payload
  round-trips in the thin domain packages (`apihandlers`, `controlplane`,
  `streaming`, `index/ivf`, plus `cluster`, `geo`, `index`, `flight`,
  `store/types`, and command entry points currently below 30% statement coverage).
- Add fuzz seeds that exercise the exported wrapper surface, not just parsing
  helpers.
- Keep package-level godoc, unit, and fuzz presence gates green for every new
  subpackage.

Exit criterion: failures in thin wrappers are caught by fast tests before a
long soak or release build starts.

## P2 — Restore module-size and coverage gates

`make module-size-check` currently reports allowlisted growth and unallowlisted
files above the 800 LOC warning threshold. These are structural debt items, not
license to raise limits.

Deliverables:

- Split oversized allowlisted files (`cmd/tensor-verify/main.go`, `internal/mesh/gossip.go`,
  `internal/metrics/storage_metrics.go`, `internal/simd/simd_amd64.go`,
  `internal/store/types/graph_data.go`, `graph_data_chunks.go`, and
  `serialization.go`) without changing public APIs.
- Split unallowlisted warning files (`cmd/agentsoak/main.go`,
  `internal/store/controlplane/cloud_control_plane.go`, `internal/store/engine/graph_store.go`,
  `multimodal.go`, `store.go`, `store_actions.go`, `internal/store/index/hnsw/sharded_hnsw.go`,
  `internal/store/index/ivf/ivf_flat.go`, `ivf_pq_index.go`, and `internal/store/rbac/rbac.go`).
- Raise statement coverage in packages currently below 30% (`store/streaming`,
  `store/index`, `store/controlplane`, `store/apihandlers`, `store/index/ivf`,
  `store/cluster`, `store/geo`, `store/index/learned`, `cmd/*`, `internal/gpu`)
  without weakening the 30% measured-coverage gate.
- Keep `make module-size-check` and `make coverage-gate` green without changing
  any threshold.

Exit criterion: no module-size failures or warnings and measured coverage remains
at or above the existing gate.

## P2 — Stabilize test execution and race coverage

Deep verification exposed slow and timing-sensitive tests.

Deliverables:

- Give scale/perf tests explicit 30–60 minute timeouts in CI and local scripts.
- Run `go test -race` package-by-package in CI, with longer timeouts for
  `internal/store/engine` and `internal/store/index/hnsw`.
- Keep `WaitForIndexing` bounded but generous enough for `-race` scheduling.
- Re-run `go mod vendor` in CI after dependency updates and fail on drift.
- Preserve and extend the OIDC, RBAC, dataset-security, and backup-encryption
  test gates.

Exit criterion: full `go test -race ./...` and `go test ./...` pass in CI without
manual timeout overrides.

## Deferred and explicitly out of scope

- Publishing `darwin/arm64` OCI images: Docker images are Linux artifacts; the
  supported Apple Silicon paths are native binaries and `linux/arm64` images.
- Reintroducing RBAC bypass flags or unauthenticated soak modes.
- Raising module-size, lint, or coverage thresholds to hide regressions.
- Running the full 24-hour soak on every pull request; use bounded CI variants
  and reserve the long run for release validation.

## Verification artifacts

| Purpose | Reference |
|---|---|
| Quality gates and local verification | [`development/gates.md`](development/gates.md) |
| Performance baselines and hardware results | [`development/performance.md`](development/performance.md) |
| Search-mode and dtype matrix | [`development/testplan.md`](development/testplan.md) |
| Soak thresholds and scenario layout | [`development/soaktestplan.md`](development/soaktestplan.md) |
| Security model and operator setup | [`rbac.md`](rbac.md) |
| Encryption and key management | [`security-compliance.md`](security-compliance.md) |

## Suggested follow-ups from verification

- Keep `go vet ./...` and `gosec ./...` clean; both currently report no issues.
- Run race checks package by package before merge; `./internal/store/engine` requires a 45–60 minute timeout because of 500k/1M scale tests.
- Treat scale tests (`TestHNSWReachabilityAtScale`, `TestHNSWRecallAt10VsBruteForce`) as release/perf tests with explicit 30-minute timeouts rather than default 10-minute package timeouts.
- Re-run `go mod vendor` after any `go.mod` update; `vendor/` is ignored but must stay in sync for `GOFLAGS=-mod=vendor` workflows.
- Train PQ only after `WaitForIndexing` completes; PQ training now takes `pqTrainMu` and hot-path reads use the atomic `pqEnabled` flag.
- Keep `WaitForIndexing` bounded but generous (30s) so predicate and PQ tests do not observe partially indexed data under `-race`.
- SIMD ADC kernels must derive `K` from `len(table)/m` instead of assuming 256-entry codebooks.
