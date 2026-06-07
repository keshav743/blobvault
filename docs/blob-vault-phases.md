# blob-vault — Phase Plan

> Small, shippable, testable steps. Each step has a clear goal, deliverable, and exit criteria.

---

## Phase 1 — Foundation

> Goal: A single Granite node that stores and retrieves chunks, a Vault-Gate that accepts blobs, splits them, and routes to Granite. Everything runs in Docker Compose.

---

### Step 1.1 — Monorepo Scaffold

**What:** Create the repo structure, Go modules, Makefile, shared proto setup.

**Deliverable:**

```
blob-vault/
├── proto/
├── services/vault-gate/
├── services/granite/
├── internal/
├── deploy/docker-compose/
├── Makefile
└── go.work
```

**Exit criteria:**

- `go build ./...` passes with no errors
- `make lint` passes
- Empty services compile to binaries

---

### Step 1.2 — Granite: gRPC Server Skeleton

**What:** Granite boots, listens on a gRPC port, returns UNIMPLEMENTED for all methods. Reads config (port, data dir, node ID) from env.

**Deliverable:** `services/granite/` with gRPC server wired up, proto defined for `PutChunk`, `GetChunk`, `DeleteChunk`, `StatChunk`, `NodeHealth`.

**Exit criteria:**

- Granite boots without error
- `grpcurl` can hit `NodeHealth` and get a valid response
- Config is fully env-driven, no hardcoded values

---

### Step 1.3 — Granite: Node ID + On-Disk Layout

**What:** On first boot, generate a UUID node ID and persist to `node.meta`. On subsequent boots, read it back. Create the `/granite-data/volumes/{volume-id}/chunks/` directory structure.

**Deliverable:** `internal/nodeidentity` package + volume init logic in Granite.

**Exit criteria:**

- Kill and restart Granite — node ID is identical both times
- `/granite-data/` directory tree is created correctly on boot
- `node.meta` is a valid JSON file with node ID + boot timestamp

---

### Step 1.4 — Granite: SQLite ChunkStore

**What:** Implement the `ChunkStore` interface backed by SQLite (WAL mode). Implement `Put`, `Get`, `Delete`, `Stat` operations. Schema: `chunks` table as defined in architecture doc.

**Deliverable:** `internal/chunkstore/` with `ChunkStore` interface + `SQLiteChunkStore` implementation.

**Exit criteria:**

- Unit tests: Put a chunk record, Get it back, Delete it, confirm it's gone
- Stat on missing chunk returns not-found error
- SQLite file is created at correct path on boot
- Interface is the only thing the rest of Granite touches (no direct SQLite calls outside this package)

---

### Step 1.5 — Granite: CRC32C Checksum

**What:** Implement CRC32C computation in `internal/checksum`. On PutChunk: compute checksum, store in SQLite. On GetChunk: recompute, compare — return error if mismatch.

**Deliverable:** `internal/checksum/` package with `Compute([]byte) uint32` and `Verify([]byte, uint32) error`.

**Exit criteria:**

- Unit test: compute checksum, flip one byte, verify returns error
- Unit test: correct bytes pass verify
- PutChunk stores checksum in SQLite
- GetChunk fails with `ErrChecksumMismatch` if chunk file is manually corrupted

---

### Step 1.6 — Granite: PutChunk + GetChunk Implemented

**What:** Wire up the actual disk write/read. PutChunk writes bytes to `{xx}/{chunk-id}.chunk`, inserts record into SQLite. GetChunk reads from disk, verifies checksum, streams bytes back.

**Deliverable:** Full PutChunk + GetChunk gRPC handlers in Granite.

**Exit criteria:**

- `grpcurl` PutChunk with raw bytes → file appears on disk at correct path
- `grpcurl` GetChunk returns exact same bytes
- GetChunk on non-existent chunk returns NOT_FOUND
- SQLite row exists after PutChunk with correct checksum and size

---

### Step 1.7 — Granite: DeleteChunk + StatChunk

**What:** Implement DeleteChunk (remove file + SQLite row) and StatChunk (return metadata without reading the file).

**Exit criteria:**

- DeleteChunk removes file from disk and row from SQLite
- DeleteChunk on missing chunk returns NOT_FOUND
- StatChunk returns size, checksum, created_at without reading chunk bytes

---

### Step 1.8 — Vault-Gate: HTTP Server Skeleton

**What:** Vault-Gate boots, exposes HTTP server, reads config from env. Stub handlers for `PUT /{bucket}/{key}`, `GET /{bucket}/{key}`, `DELETE /{bucket}/{key}`.

**Exit criteria:**

- Server boots, returns 501 Not Implemented on all routes
- Config is env-driven (port, granite address)
- `curl` reaches the server without connection errors

---

### Step 1.9 — Vault-Gate: Chunking Logic

**What:** Implement blob splitting in `internal/chunker`. Read request body, split into chunks based on config (default 64MB, small file threshold 8MB). Each chunk gets a deterministic ID: `sha256(bucket + key + version + chunk_index)` truncated to hex.

**Deliverable:** `internal/chunker/` with `Split(reader, config) []Chunk` and `Merge(chunks) io.Reader`.

**Exit criteria:**

- Unit test: 200MB blob splits into correct number of 64MB chunks
- Unit test: 4MB blob stays as single chunk (below small file threshold)
- Unit test: chunk IDs are deterministic (same input = same IDs)
- Unit test: Merge(Split(blob)) == original blob byte-for-byte

---

### Step 1.10 — Vault-Gate: Granite gRPC Client

**What:** Implement a Granite gRPC client in `internal/graniteclient`. Wraps the generated proto client with retries and timeout config.

**Exit criteria:**

- Client connects to Granite address from config
- Surfaces typed errors (NotFound, ChecksumMismatch, Unavailable)
- Unit tested with a mock gRPC server

---

### Step 1.11 — Vault-Gate: PUT Handler (single Granite node)

**What:** Wire up PUT handler end-to-end. Read body → split into chunks → send each chunk to Granite via gRPC → compute MD5 ETag over full body → return 200 with ETag header.

**Exit criteria:**

- `curl -T file.txt http://localhost:8080/mybucket/mykey` succeeds
- All chunks appear on Granite disk under correct paths
- ETag header in response matches `md5sum file.txt`
- Uploading same key twice creates new chunks (versioning prep — old chunks remain for now)

---

### Step 1.12 — Vault-Gate: GET Handler (single Granite node)

**What:** For now, Vault-Gate keeps an in-memory map of `{bucket/key} → [chunk_ids]` (temporary — Obsidian replaces this in Phase 2). GET fetches all chunks from Granite in order, streams reassembled bytes to client.

**Exit criteria:**

- `curl http://localhost:8080/mybucket/mykey` returns exact original file bytes
- Large file (>64MB) is correctly reassembled from multiple chunks
- GET on non-existent key returns 404
- MD5 of downloaded file matches MD5 of uploaded file

---

### Step 1.13 — Vault-Gate: DELETE Handler

**What:** DELETE calls Granite to remove all chunks for the object, clears in-memory map entry.

**Exit criteria:**

- DELETE removes all chunk files from Granite disk
- Subsequent GET returns 404
- DELETE on non-existent key returns 404

---

### Step 1.14 — Docker Compose: Single Node Stack

**What:** Wire up `docker-compose.yml` with Vault-Gate + Granite + volume mounts.

```yaml
services:
  vault-gate:
    build: ./services/vault-gate
    ports: ["8080:8080"]
    environment:
      GRANITE_ADDR: granite-1:50051
      CHUNK_SIZE_MAX_BYTES: 67108864
      CHUNK_SIZE_SMALL_THRESHOLD_BYTES: 8388608

  granite-1:
    build: ./services/granite
    environment:
      REGION: us-east
      ZONE: us-east-1a
      GRPC_PORT: 50051
    volumes:
      - granite-1-data:/granite-data
```

**Exit criteria:**

- `docker compose up` brings entire stack up cleanly
- Full PUT → GET → DELETE flow works end-to-end via curl against the running stack
- `docker compose down && docker compose up` — data persists (volume mount works)
- No hardcoded IPs anywhere — all service-to-service via Docker DNS names

---

### Phase 1 Exit Criteria (Full)

- [ ] PUT a 1MB file → GET it back → bytes match exactly
- [ ] PUT a 200MB file → GET it back → bytes match exactly (multi-chunk)
- [ ] DELETE a file → GET returns 404
- [ ] Kill Granite → restart → GET still works (data persisted to volume)
- [ ] Manually corrupt a `.chunk` file → GET returns 500 with checksum error
- [ ] `go test ./...` passes with no failures
- [ ] `docker compose up` brings stack up in one command

---

---

## Phase 2 — Distribution

> Goal: Introduce Obsidian as the metadata brain. Multiple Granite nodes. Consistent hashing ring. Zone-aware chunk placement. Vault-Gate routes through Obsidian.

---

### Step 2.1 — Postgres Schema + Migrations

**What:** Set up Postgres in Docker Compose. Implement schema migrations using `golang-migrate`. Apply the full schema from the architecture doc.

**Exit criteria:**

- `make migrate-up` applies all migrations cleanly
- `make migrate-down` rolls back cleanly
- Schema matches architecture doc exactly
- Postgres added to Docker Compose with persistent volume

---

### Step 2.2 — etcd in Docker Compose

**What:** Add a 3-node etcd cluster to Docker Compose. Add `internal/etcdutil` package with a configured etcd client (endpoints from env, timeout, retry).

**Exit criteria:**

- `etcdctl get / --prefix` returns empty (clean state)
- `internal/etcdutil` client connects and does a test put/get in a unit test
- etcd endpoints are env-driven

---

### Step 2.3 — Obsidian: Service Skeleton

**What:** Obsidian boots, connects to Postgres + etcd, exposes gRPC server. Stub methods: `PutObject`, `CommitObject`, `GetChunkManifest`, `DeleteObject`.

**Exit criteria:**

- Obsidian boots without error
- `grpcurl` hits a stub method and gets UNIMPLEMENTED
- Postgres + etcd connections are verified on boot (fail fast if unreachable)

---

### Step 2.4 — Consistent Hash Ring

**What:** Implement consistent hash ring in `internal/consistent`. Supports `AddNode`, `RemoveNode`, `GetNodes(key, n)` (returns n distinct nodes). Uses virtual nodes (configurable, default 150).

**Exit criteria:**

- Unit test: 3 nodes, get 3 replicas for a key — all distinct
- Unit test: add a 4th node — only ~25% of keys remap (consistent hashing property)
- Unit test: remove a node — only that node's keys remap
- Unit test: zone-diversity enforced — 3 replicas never share a zone

---

### Step 2.5 — Granite: Self-Registration in etcd

**What:** On Granite boot, write node registration to etcd with a lease (TTL=15s). Start heartbeat goroutine (renews every 5s). On graceful shutdown, delete key. Key: `/blob-vault/{instance}/granite/nodes/{node-id}`.

**Exit criteria:**

- Granite boots → key appears in etcd
- Kill Granite (SIGKILL) → key disappears within 15s
- Restart Granite → same node ID re-registers
- Two Granite nodes register with different keys

---

### Step 2.6 — Obsidian: Granite Membership Watcher

**What:** Obsidian watches `/blob-vault/{instance}/granite/nodes/` prefix in etcd. On node add: insert into in-memory ring. On node remove: remove from ring, log under-replicated chunks (repair is Phase 3).

**Exit criteria:**

- Start Obsidian → ring is empty
- Start Granite-1 → Obsidian log shows "granite-1 joined ring"
- Kill Granite-1 → Obsidian log shows "granite-1 left ring, N chunks under-replicated"
- Ring state is always consistent with live etcd registrations

---

### Step 2.7 — Obsidian: PutObject + GetChunkManifest

**What:** Implement PutObject (create object + version + chunk_manifests in Postgres, return placement plan) and GetChunkManifest (read chunk_manifests from Postgres, return to Vault-Gate).

**Exit criteria:**

- PutObject creates correct Postgres rows with status=pending
- GetChunkManifest returns correct chunk locations
- Zone-diversity is enforced in placement (unit test with mocked ring)
- PutObject with no available Granite nodes returns error

---

### Step 2.8 — Obsidian: CommitObject

**What:** CommitObject sets version status=complete and updates object.latest_version_id. Called by Vault-Gate after quorum is met on all chunks.

**Exit criteria:**

- Before CommitObject: version.status = pending
- After CommitObject: version.status = complete, object.latest_version_id updated
- Concurrent CommitObject calls for same version are idempotent

---

### Step 2.9 — Vault-Gate: Route Through Obsidian

**What:** Remove the in-memory chunk map from Phase 1. Vault-Gate now calls Obsidian for all metadata. PUT calls PutObject → fan out chunks → CommitObject. GET calls GetChunkManifest → fetch chunks from Granite directly.

**Exit criteria:**

- Same PUT/GET/DELETE flow works but now all metadata in Postgres
- Restart Vault-Gate → GET still works (metadata survives in Postgres)
- Vault-Gate has zero in-memory state about objects

---

### Step 2.10 — Bucket Registration

**What:** On PUT to a new bucket, create bucket record in Postgres and write bucket→instance mapping to etcd. Vault-Gate checks etcd on every request to resolve bucket→Obsidian address.

**Exit criteria:**

- First PUT to new bucket creates bucket record
- etcd key `/blob-vault/buckets/{name}/instance` is set
- Vault-Gate resolves bucket→Obsidian correctly via etcd
- PUT to unknown bucket that doesn't exist yet auto-creates it

---

### Step 2.11 — Multi-Node Docker Compose

**What:** Expand Docker Compose to 3 Granite nodes across 3 zones.

```yaml
granite-1: ZONE=us-east-1a
granite-2: ZONE=us-east-1b
granite-3: ZONE=us-east-1c
```

**Exit criteria:**

- All 3 Granite nodes register in etcd
- Obsidian ring has 3 nodes
- A PUT distributes chunks across all 3 nodes (verify by checking each node's SQLite)
- Kill one Granite → PUT still works (quorum W=2 met with remaining 2 nodes)
- GET still works if the chunk is fetched from a healthy node

---

### Phase 2 Exit Criteria (Full)

- [ ] PUT a file → verify chunks spread across 3 Granite nodes (zone-diverse)
- [ ] All metadata in Postgres — restart Vault-Gate, data survives
- [ ] Kill one Granite node → GET still works
- [ ] New Granite node joins → ring updates, new chunks route to it
- [ ] `go test ./...` passes
- [ ] `docker compose up` brings 3-granite stack up in one command

---

---

## Phase 3 — Replication

> Goal: RF=3 guaranteed, quorum writes/reads, read repair, under-replication detection and healing.

### Steps (outline — detailed in Phase 2 retro)

- 3.1 Quorum write enforcement (W=2, fail if <2 acks)
- 3.2 Pending replication tracking in Postgres (write before fan-out, mark complete after RF=3)
- 3.3 Background repair job (scan pending records older than threshold, re-drive missing replicas)
- 3.4 Read repair (on GET, if one replica has bad checksum, re-replicate from healthy replica)
- 3.5 Quorum read (R=2, compare checksums across replicas)
- 3.6 Under-replication alerting (Prometheus metric: `granite_chunks_under_replicated_total`)

**Phase 3 Exit Criteria:**

- [ ] Kill one Granite mid-write → other two complete, RF heals to 3 via repair job
- [ ] Corrupt a chunk on one node → read repair restores it from healthy replica
- [ ] Prometheus metric shows 0 under-replicated chunks in steady state
- [ ] Repair job runs on schedule and resolves all pending replication records

---

---

## Phase 4 — Consensus & Membership

> Goal: Obsidian leader election, graceful node join/leave, ring rebalancing, Hermes async cross-region replication.

### Steps (outline)

- 4.1 Obsidian leader election via etcd lease (namespaced per cluster)
- 4.2 Standby Obsidian nodes serve read-only metadata requests
- 4.3 Leader failover test (kill leader → standby takes over → writes resume)
- 4.4 Granite node graceful leave (drain chunks before deregistering)
- 4.5 Ring rebalancing on node join (move minimal chunk set to new node)
- 4.6 Redis Streams setup in Docker Compose
- 4.7 Hermes service: consume replication jobs, push to remote instance Granite
- 4.8 Per-bucket stream keys for ordering guarantee
- 4.9 Hermes retry + dead letter queue
- 4.10 Replication lag metric in Prometheus

**Phase 4 Exit Criteria:**

- [ ] Kill Obsidian leader → standby elected within 15s → writes resume
- [ ] Add new Granite node → only affected chunks rebalance (not full reshuffle)
- [ ] Hermes replicates a PUT from us-east to eu-west within 5s (local Docker sim)
- [ ] Hermes retries on failure → succeeds on retry → no data loss

---

---

## Phase 5 — Observability

> Goal: Every service emits traces, metrics, and structured logs. Grafana dashboards for cluster health.

### Steps (outline)

- 5.1 OpenTelemetry SDK setup in `internal/telemetry` (shared across all services)
- 5.2 Trace context propagation across Vault-Gate → Obsidian → Granite
- 5.3 Prometheus metrics: request rates, error rates, chunk sizes, replication lag
- 5.4 Structured logging via `zerolog` with trace ID attached to every log line
- 5.5 Oracle Docker Compose stack (OTel Collector, Jaeger, Prometheus, Grafana, Loki)
- 5.6 Grafana dashboards: cluster health, write/read latency, under-replication, Hermes lag
- 5.7 Alerting rules in Prometheus (under-replication, high error rate, Hermes lag)

**Phase 5 Exit Criteria:**

- [ ] A single PUT request produces a trace visible in Jaeger spanning all 3 services
- [ ] Grafana shows live request rate and error rate
- [ ] Every log line has a trace ID that matches the Jaeger trace
- [ ] Prometheus alert fires when a Granite node is killed

---

---

## Phase 6 — Hardening

> Goal: Auth, multipart upload, presigned URLs, versioning API, S3 SDK compatibility.

### Steps (outline)

- 6.1 HMAC request signing (like S3 Signature V4, simplified)
- 6.2 Multipart upload API (`CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`)
- 6.3 Presigned URLs (time-limited GET URLs, no auth header needed)
- 6.4 Versioning API (`GET /{bucket}/{key}?versions`, `GET /{bucket}/{key}?versionId=x`)
- 6.5 S3 SDK compatibility test (use AWS Go SDK pointed at blob-vault, run basic operations)
- 6.6 Rate limiting in Vault-Gate (per-bucket, token bucket algorithm)

**Phase 6 Exit Criteria:**

- [ ] AWS Go SDK can PUT/GET/DELETE against blob-vault without modification
- [ ] Unsigned request is rejected with 403
- [ ] Presigned URL works for 60s, then returns 403
- [ ] Multipart upload assembles correctly for a 1GB file

---

---

## Phase 7 — K8s & Production

> Goal: Full Helm chart deployment, StatefulSets for Granite, HPA for Vault-Gate, production runbook.

### Steps (outline)

- 7.1 Granite as K8s StatefulSet with PersistentVolumeClaims
- 7.2 Obsidian as K8s Deployment (stateless compute, state in Postgres + etcd)
- 7.3 Vault-Gate as K8s Deployment + HPA (scale on CPU/RPS)
- 7.4 Helm chart with configurable values (replication factor, chunk size, region, zones)
- 7.5 Liveness + readiness probes on all services
- 7.6 Graceful shutdown handling (SIGTERM → drain in-flight requests → deregister from etcd)
- 7.7 Resource requests + limits on all containers
- 7.8 Production runbook: how to add a Granite node, how to recover from Obsidian leader loss, how to check replication health

**Phase 7 Exit Criteria:**

- [ ] `helm install blob-vault ./deploy/helm` deploys full stack to a local K8s cluster (minikube/kind)
- [ ] Kill a Granite pod → StatefulSet restores it → same node ID reattaches to same PVC
- [ ] Scale Vault-Gate to 3 replicas → all handle requests correctly
- [ ] Runbook covers every operational scenario we built for

---

---

## Summary Table


| Phase | Name                   | Key Outcome                                          |
| ----- | ---------------------- | ---------------------------------------------------- |
| 1     | Foundation             | Single node PUT/GET/DELETE works end-to-end          |
| 2     | Distribution           | Multi-node, consistent hashing, metadata in Postgres |
| 3     | Replication            | RF=3 guaranteed, quorum, read repair                 |
| 4     | Consensus & Membership | Leader election, node join/leave, cross-region async |
| 5     | Observability          | Traces, metrics, logs, dashboards                    |
| 6     | Hardening              | Auth, multipart, presigned URLs, S3 compat           |
| 7     | K8s & Production       | Helm, StatefulSets, HPA, runbook                     |


