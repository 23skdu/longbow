# Longbow Helm Chart

A Helm chart for deploying Longbow, high-performance vector engine on Kubernetes.

## Configuration

The following table lists the configurable parameters of the Longbow chart and their default values.

### Global & Image Settings

| Parameter | Description | Default |
|-----------|-------------|---------|
| `replicaCount` | Number of replicas | `1` |
| `image.repository` | Image repository | `ghcr.io/23skdu/longbow` |
| `image.tag` | Image tag | `latest` |
| `image.pullPolicy` | Image pull policy | `Always` |
| `imagePullSecrets` | Secrets to pull image | `[]` |
| `nameOverride` | Override the name of the chart | `""` |
| `fullnameOverride` | Override the full name of the release | `""` |
| `serviceAccount.create` | Create a service account | `true` |
| `serviceAccount.name` | Service account name | `""` |
| `podAnnotations` | Annotations to add to pods | `{}` |
| `podSecurityContext` | Pod security context | `{"fsGroup": 2000}` |
| `securityContext` | Container security context | `{"readOnlyRootFilesystem": true, "runAsNonRoot": true, "runAsUser": 1000}` |
| `resources` | Container resource limits and requests | `{}` |
| `nodeSelector` | Node labels for pod assignment | `{}` |
| `tolerations` | List of node tolerations | `[]` |
| `autoscaling.enabled` | Enable Horizontal Pod Autoscaler | `false` |
| `autoscaling.minReplicas` | Minimum HPA replicas | `1` |
| `autoscaling.maxReplicas` | Maximum HPA replicas | `100` |
| `autoscaling.targetCPUUtilizationPercentage` | HPA target CPU usage | `80` |
| `autoscaling.targetSearchQPS` | Target QPS per pod for scaling | `100` |
| `autoscaling.targetSearchLatencyMs` | Target P99 latency for scaling | `200` |

### gRPC & Networking

| Parameter | Description | Default |
|-----------|-------------|---------|
| `service.data.port` | gRPC Data port | `3000` |
| `service.data.type` | Service type for data | `ClusterIP` |
| `service.meta.port` | gRPC Meta port | `3001` |
| `service.meta.type` | Service type for meta | `ClusterIP` |
| `grpc.maxRecvMsgSize` | Max gRPC receive message size (bytes) | `21474836470` (20GB) |
| `grpc.maxSendMsgSize` | Max gRPC send message size (bytes) | `21474836470` (20GB) |
| `grpc.initialWindowSize` | gRPC initial window size | `1048576` |
| `grpc.maxConcurrentStreams` | Max concurrent gRPC streams | `250` |
| `grpc.keepAliveTime` | gRPC keepalive time | `2h` |
| `grpc.keepAliveTimeout` | gRPC keepalive timeout | `20s` |
| `rateLimit.rps` | Rate limit requests per second (0=disabled) | `0` |
| `rateLimit.burst` | Rate limit burst size | `0` |

### Storage & Persistence

| Parameter | Description | Default |
|-----------|-------------|---------|
| `config.maxMemory` | Max in-memory storage (bytes) | `1073741824` |
| `config.maxWALSize` | Max Write-Ahead Log size (bytes) | `104857600` |
| `config.snapshotInterval` | Interval between snapshots | `1h` |
| `config.ttl` | Default record TTL (0s=disabled) | `0s` |
| `storage.asyncFsync` | Enable asynchronous WAL fsync | `true` |
| `storage.useIOUring` | Use Linux io_uring (requires host support) | `false` |
| `storage.useDirectIO` | Use O_DIRECT for disk I/O | `false` |
| `storage.useParquetV2` | Use Parquet V2 format for storage | `true` |
| `persistence.wal.enabled` | Enable persistent storage for WAL | `true` |
| `persistence.wal.size` | WAL volume size | `5Gi` |
| `persistence.wal.path` | WAL mount path | `/data` |
| `persistence.snapshots.enabled` | Enable persistent storage for snapshots | `false` |
| `persistence.snapshots.size` | Snapshot volume size | `10Gi` |
| `persistence.snapshots.path` | Snapshot mount path | `/snapshots` |
| `persistence.rbac.enabled` | Dedicated PVC for file-store API keys and ACLs | `true` |
| `persistence.rbac.size` | RBAC volume size | `1Gi` |
| `persistence.rbac.path` | RBAC mount path (also the default `rbac.secretsPath`) | `/data/rbac_secrets` |
| `compaction.enabled` | Enable dataset compaction | `true` |
| `compaction.interval` | Compaction cycle interval | `30s` |

### HNSW & Indexing Tuning

| Parameter | Description | Default |
|-----------|-------------|---------|
| `hnsw.m` | Number of bi-directional links (M) | `32` |
| `hnsw.efConstruction` | Size of dynamic candidate list | `400` |
| `hnsw.sq8Enabled` | Enable SQ8 (Scalar Quantization) | `true` |
| `hnsw.sq4Enabled` | Enable SQ4 (Scalar Quantization) | `true` |
| `hnsw.pqEnabled` | Enable PQ (Product Quantization) | `true` |
| `hnsw.turboQuantEnabled` | Enable SIMD-accelerated TurboQuant | `true` |
| `hnsw.bqEnabled` | Enable BQ (Binary Quantization) | `false` |
| `pq.m` | Number of sub-spaces for PQ | `16` |
| `pq.k` | Number of centroids per sub-space | `256` |
| `hnsw.geoSearchEnabled` | Enable geospatial search indexing | `true` |
| `hnsw.float16Enabled` | Use Float16 precision for vectors | `true` |
| `hnsw.useDisk` | Enable DiskANN-style disk offloading | `false` |
| `indexing.adaptive.enabled` | Enable adaptive indexing | `true` |
| `indexing.adaptive.threshold` | Threshold for adaptive migration | `1024` |
| `ingestion.workerCount` | Number of ingestion workers (0=auto) | `0` |
| `ingestion.adaptiveBatching` | Enable adaptive batching for puts | `true` |
| `env.LONGBOW_HNSW_BULK_CHAIN_LINKS` | Link bulk-inserted nodes to their insertion-order predecessor so none is stranded | `"1"` |
| `env.LONGBOW_HNSW_BULK_QUALITY_GUARD` | Enforce the bulk-insert graph-quality floors; `"0"` reports them without enforcing | `"1"` |
| `env.LONGBOW_HNSW_BULK_REACHABILITY_FLOOR` | Sampled layer-0 reachability a bulk batch must show before it is rejected | `"0.80"` |
| `env.LONGBOW_HNSW_BULK_MIN_DEGREE_RATIO` | Floor as a fraction of `MMAX0` for bulk batch mean layer-0 degree; `"0"` disables | `"0"` |
| `env.LONGBOW_HNSW_BULK_MAX_HOP_DEPTH` | Multiple of the ideal `log(N)/log(MMax0)` descent depth; `"0"` disables | `"1.5"` |
| `env.LONGBOW_HNSW_INBOUND_GUARD` | Never drop a node's last layer-0 inbound edge while pruning (R26) | `"0"` |

#### On `env.LONGBOW_HNSW_BULK_QUALITY_GUARD`

Leave this on for query-driven workloads. Every bulk-inserted batch is measured
and logged either way:

```text
[HNSW] bulk batch nodes=100000 reachable=99794/100000 sampled=100.0% mean_degree=5.46 hops=3.1/6.2 addbatch_inflight=1 fallback=false
```

A rejected batch is rebuilt sequentially, which costs about 6x the bulk build it
replaced. On a 100k float32 corpus that is the difference between indexing in
23.5s and serving 742 dense QPS, and indexing in 215s and serving ~3400. Set
this to `"0"` only when you are measuring ingest.

`LONGBOW_HNSW_BULK_MIN_DEGREE_RATIO` and `LONGBOW_HNSW_INBOUND_GUARD` ship
disabled; see [docs/deploy.md](../../docs/deploy.md) for the measurements behind
each.

#### On `env.LONGBOW_HNSW_INBOUND_GUARD`

Off by default: enforcing the last-inbound-edge invariant changes what a
predicate-filtered search can reach, and `TestPredicateTraversal_ReachesMatchBehindRejectedNodes`
fails for `float32`, `float64` and `float16_dispatch` when it is on.

#### On `env.LONGBOW_HNSW_BULK_CHAIN_LINKS`

Leave this on unless your vectors are already sorted or clustered by a
distance-relevant key.

Bulk-inserted nodes need at least one inbound link or part of the corpus is
unreachable, and reverse links to pre-batch neighbours do not reliably survive
pruning. The chain link to the insertion-order predecessor always does. On unsorted
input that edge joins arbitrary nodes, and it measurably hurts recall on float32:
**-60.9% dense, -81.0% filteredstring** against commit `2f4dc1c4`.

It is not a performance knob. Disabling it does not make construction faster - at
`a955a0c1` a 250,000-vector TurboQuant build took 236.1s without the chain links
against 142.0s with them. If you have sorted input and want to confirm the tradeoff
on your own data, set it to `"0"` and compare recall, not timing.

> **Known chart quirk:** most `env.*` entries use `| default "<default>"` in
> `deployment.yaml`, and sprig's `default` treats the *integer* `0` as empty. So
> `--set env.LONGBOW_MAX_M0=0` silently renders the default `"32"` rather than `0`.
> Use `--set-string` or quote the value when you mean zero. This affects any `env`
> variable whose default is non-empty - `LONGBOW_MAX_M0`,
> `LONGBOW_ADAPTIVE_M_MAX_FACTOR`, `LONGBOW_GRPC_MAX_RECV_MSG_SIZE`,
> `LONGBOW_GRPC_MAX_SEND_MSG_SIZE` among them.
>
> `LONGBOW_HNSW_BULK_CHAIN_LINKS` is the exception: it uses an explicit `hasKey`
> check, so `--set ...=0` works as expected. The five bulk-graph-quality
> variables added with R8 use `hasKey` for the same reason - `"0"` is the
> disabling value for four of them, so `| default` would silently re-enable what
> the operator just turned off.

Note separately that TurboQuant construction is expected to be roughly **2.9x**
float32, not faster. Before commit `a955a0c1` it was faster only because the layer-0
graph was left partly disconnected; see `docs/development/roadmap.md` §9.2.

### ML & Inference

| Parameter | Description | Default |
|-----------|-------------|---------|
| `learnedIndex.enabled` | Enable ML-based index selection | `false` |
| `learnedIndex.confidenceThreshold` | Confidence threshold for predictor | `0.7` |
| `learnedIndex.updateInterval` | Predictor training interval | `1h` |
| `ml.runner` | ML inference engine (`wazero`, `onnx`, `quarrel`) | `wazero` |
| `ml.modelPath` | Path to the model file | `""` |
| `ml.tokenizerPath` | Path to the tokenizer vocab file | `""` |
| `ml.onnx.libPath` | Path to ONNX Runtime shared library | `""` |
| `ml.reranker.enabled` | Enable search result reranking | `false` |
| `ml.reranker.type` | Reranker model type | `cross-encoder` |
| `ollama.enabled` | Enable Ollama local LLM integration | `false` |
| `ollama.endpoint` | Ollama API endpoint | `http://localhost:11434` |
| `ollama.model` | Embedding model for prediction | `""` |

### Cluster & Discovery

| Parameter | Description | Default |
|-----------|-------------|---------|
| `gossip.enabled` | Enable SWIM gossip protocol | `true` |
| `gossip.port` | UDP port for gossip communication | `7946` |
| `gossip.discovery.provider` | Node discovery provider (`k8s`, `dns`, `static`) | `k8s` |
| `gossip.discovery.labelSelector` | K8s label selector for discovery | `app.kubernetes.io/name=longbow` |
| `sharding.ring.enabled` | Enable consistent hashing (ring sharding) | `true` |
| `sharding.auto.enabled` | Enable automated data sharding | `true` |

### Integrations (S3, CDC, MQ)

| Parameter | Description | Default |
|-----------|-------------|---------|
| `s3.enabled` | Enable S3-compatible snapshot storage | `false` |
| `s3.bucket` | S3 bucket name | `longbow-snapshots` |
| `s3.region` | S3 region | `us-east-1` |
| `s3.usePathStyle` | Use path-style addressing (MinIO) | `false` |
| `cdc.enabled` | Enable Change Data Capture (CDC) | `false` |
| `mq.enabled` | Enable message queue export | `false` |
| `mq.type` | MQ type (`kafka` or `pulsar`) | `kafka` |
| `websocket.enabled` | Enable real-time event WebSockets | `false` |

### Connectivity (Ingress & Gateway)

| Parameter | Description | Default |
|-----------|-------------|---------|
| `ingress.data.enabled` | Enable Ingress for data plane | `false` |
| `ingress.meta.enabled` | Enable Ingress for meta plane | `false` |
| `gatewayAPI.enabled` | Enable Gateway API (HTTPRoute) support | `false` |
| `cloudflareTunnel.enabled` | Expose via Cloudflare Tunnel | `false` |

### Observability

| Parameter | Description | Default |
|-----------|-------------|---------|
| `metrics.enabled` | Enable Prometheus metrics export | `true` |
| `metrics.port` | Metrics scrape port | `9090` |
| `metrics.serviceMonitor.enabled` | Create Prometheus Operator ServiceMonitor | `false` |
| `config.logFormat` | Log format (`json` or `console`) | `json` |
| `config.logLevel` | Log level (`debug`, `info`, `warn`, `error`) | `info` |

### Security, OIDC Federation & Resilience

| Parameter | Description | Default |
|-----------|-------------|---------|
| `oidc.enabled` | Enable AWS/Google OIDC federation | `false` |
| `oidc.issuers` | List of trusted `OIDCIssuerConfig` objects (supports AWS `role_mappings` & `trust_policy_arn`) | `[]` |
| `tls.enabled` | Enable server/client TLS and hybrid PQ TLS 1.3 | `false` |
| `tls.existingSecret` | Kubernetes Secret mounted at `/etc/longbow/tls` | `""` |
| `tls.pqcStrict` | Require TLS 1.3 + hybrid ML-KEM key exchange | `false` |
| `encryption.enabled` | Enable at-rest WAL/snapshot/vector/secret encryption | `false` |
| `encryption.provider` | KMS provider (`local`, `env`, `vault`, `mlkem768`, `mlkem1024`, `hpke-mlkem768-x25519`, `hpke-mlkem1024-p384`) | `local` |
| `s3.useIAMRole` | Use IRSA / EKS Pod Identity without static AWS keys | `false` |
| `s3.encryptionMode` | S3 backup encryption mode (`sse-kms`, `sse-s3`, `client`) | `""` |
| `s3.assumeRoleArn` | Optional STS `AssumeRole` ARN for cross-account backups | `""` |
| `rbac.bootstrapKey` | Bootstrap admin API key (prefer `rbac.existingSecret`) | `""` |
| `rbac.existingSecret` | Kubernetes Secret containing the bootstrap admin key | `""` |
| `rbac.existingSecretKey` | Key in `rbac.existingSecret` holding the bootstrap admin key | `bootstrap-api-key` |
| `rbac.startupNamespacePolicies` | Namespace ACLs to create at startup (see example below) | `[]` |
| `rbac.secretsProvider` | RBAC record store: `file`, `memory`, `vault`, `gcp`, or `aws` | `file` |
| `rbac.secretsPath` | File-store path (mounted from the dedicated RBAC PVC by default) | `/data/rbac_secrets` |
| `rbac.secretsPrefix` | Provider-side prefix for Longbow secrets | `longbow/rbac` |
| `rbac.vaultAddr` | Vault address (required for `vault`) | `""` |
| `rbac.vaultToken` | Vault token | `""` |
| `rbac.vaultMount` | Vault KV v2 mount | `secret` |
| `rbac.gcpProjectID` | Google Cloud project ID (required for `gcp`) | `""` |
| `rbac.gcpToken` | Optional Google OAuth token (otherwise ADC is used) | `""` |
| `rbac.awsRegion` | AWS region (required for `aws`) | `""` |
| `rbac.awsEndpoint` | Optional AWS Secrets Manager endpoint | `""` |
| `networkPolicy.enabled` | Create Kubernetes `NetworkPolicy` (permits TCP 443 egress when OIDC is enabled) | `false` |
| `podDisruptionBudget.enabled` | Create `PodDisruptionBudget` | `false` |
| `podDisruptionBudget.minAvailable` | Minimum available pods during disruptions | `1` |

RBAC cannot be disabled. The chart never sets `LONGBOW_RBAC_ENABLED`. Provide
`rbac.existingSecret` (recommended) or `rbac.bootstrapKey` on first install, or
provision an admin API key directly in the configured external secret provider.
Without an admin key, the Longbow process exits at startup.

Example using a Kubernetes Secret:

```bash
kubectl create secret generic longbow-rbac-bootstrap \
  --from-literal=bootstrap-api-key='a-long-random-admin-secret'

helm upgrade --install longbow ./helm/longbow \
  --set rbac.existingSecret=longbow-rbac-bootstrap \
  --set rbac.secretsProvider=file
```

Startup namespaces can be declared in `values.yaml` and are provisioned before
the server starts accepting traffic:

```yaml
rbac:
  startupNamespacePolicies:
    - namespace: team-a
      admin_key_ids: [bootstrap-admin]
      writer_key_ids: [team-a-writer]
      reader_key_ids: [team-a-reader]
      public_permissions: [read]
    - namespace: scratch
      public_permissions: [write]
      ephemeral: true
```

Omit `ephemeral` (or set it to `false`) to persist the ACL and namespace through
the configured `rbac.secretsProvider`. Set `ephemeral: true` for a runtime-only
namespace that disappears on restart. With the default `file` provider, API keys
and durable ACLs are written to `rbac.secretsPath` on the dedicated
`persistence.rbac` PVC. Keep that PVC enabled (or back the path with your own
durable volume); otherwise keys and ACLs are lost on pod replacement. External
providers (`vault`, `gcp`, `aws`) do not need this PVC.

Verify the deployment with `make rbac-verify` after exporting
`LONGBOW_RBAC_BOOTSTRAP_KEY` and `LONGBOW_RBAC_VERIFY_URL=http://<metrics-host>:9090`,
or call `python3 scripts/verify_rbac.py --url http://<metrics-host>:9090` directly.
