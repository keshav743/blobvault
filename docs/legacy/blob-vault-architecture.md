# blob-vault — Architecture Document

> Version 1.0 | Source of truth for all design decisions

---

## 1. Project Goal

blob-vault is a production-grade, distributed object (blob) storage system inspired by Amazon S3. It is designed to demonstrate distributed systems concepts including consistent hashing, replication, fault tolerance, consensus-based leader election, and end-to-end observability. It exposes an S3-compatible HTTP API and is built entirely in Go.

---

## 2. Terminology


| Term           | Definition                                                                                                                                                                                                                      |
| -------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Node**       | A single running process of any service (e.g. an Obsidian node, a Granite node)                                                                                                                                                 |
| **Cluster**    | A logical shard unit containing Obsidian nodes (3, with 1 leader) + Granite nodes (1 per zone). A cluster owns a slice of the bucket keyspace and is fully self-contained. Adding a cluster = horizontal scale unit.            |
| **Instance**   | A full regional deployment — one or more Clusters + shared regional Postgres + shared regional etcd + shared Redis + one Hermes node. An instance is autonomous and can operate independently if other regions are unreachable. |
| **Deployment** | The entire blob-vault system spanning all instances across all regions                                                                                                                                                          |


> **Note:** Cluster and Instance are **logical groupings only** — no separate process called "cluster" or "instance" exists. They are labels we use to reason about topology and failure domains.

---

## 3. Services


| Service           | Name           | Role                                                                          |
| ----------------- | -------------- | ----------------------------------------------------------------------------- |
| API Gateway       | **Vault-Gate** | External entry point, S3-compatible HTTP API, request routing, auth (Phase 6) |
| Metadata Service  | **Obsidian**   | Chunk placement, versioning, repair scheduling, cluster coordination          |
| Storage Node      | **Granite**    | Raw chunk storage on local disk, CRC32C integrity, gRPC API                   |
| Async Replication | **Hermes**     | Cross-region async replication via Redis Streams                              |
| Observability     | **Oracle**     | OpenTelemetry collector, Prometheus, Grafana, Loki, Jaeger                    |


---

## 4. High-Level Architecture

```
                            CLIENT
                     (S3-compatible HTTP / CLI)
                              │
                              │ HTTPS
                              ▼
                  ┌───────────────────────┐
                  │      VAULT-GATE       │  stateless, horizontally scalable
                  │  auth · rate limit    │  multiple nodes behind LB
                  │  bucket→instance      │
                  │  routing via etcd     │
                  └──────────┬────────────┘
                             │
                    ┌────────┘
                    │  1. etcd: bucket → instance
                    │  2. etcd: instance → cluster (by bucket hash)
                    │  3. gRPC → Obsidian leader of that cluster
                    ▼
  ╔══════════════════════════════════════════════════════════════╗
  ║                    INSTANCE: us-east                         ║
  ║                                                              ║
  ║  ┌─────────────────────────────────────────────────────┐    ║
  ║  │  SHARED REGIONAL INFRASTRUCTURE                      │    ║
  ║  │                                                       │    ║
  ║  │  ┌─────────────────────┐  ┌──────────────────────┐  │    ║
  ║  │  │  Postgres           │  │  etcd (3-node)        │  │    ║
  ║  │  │  buckets            │  │  bucket→instance map  │  │    ║
  ║  │  │  objects            │  │  cluster registry     │  │    ║
  ║  │  │  versions           │  │  granite membership   │  │    ║
  ║  │  │  chunk_manifests    │  │  leader leases        │  │    ║
  ║  │  │  replication_jobs   │  │  hermes cursors       │  │    ║
  ║  │  └─────────────────────┘  └──────────────────────┘  │    ║
  ║  │  ┌─────────────────────┐                             │    ║
  ║  │  │  Redis              │                             │    ║
  ║  │  │  replication queue  │                             │    ║
  ║  │  │  (Hermes streams)   │                             │    ║
  ║  │  └─────────────────────┘                             │    ║
  ║  └─────────────────────────────────────────────────────┘    ║
  ║                                                              ║
  ║  ┌──────────────────────────┐  ┌──────────────────────────┐ ║
  ║  │  CLUSTER-1               │  │  CLUSTER-2               │ ║
  ║  │  (owns bucket shard A)   │  │  (owns bucket shard B)   │ ║
  ║  │                          │  │                          │ ║
  ║  │  Obsidian-1 (leader) ◄───────── etcd leader lease      │ ║
  ║  │  Obsidian-2 (standby)    │  │  /us-east/clusters/      │ ║
  ║  │  Obsidian-3 (standby)    │  │    c1/obsidian/leader    │ ║
  ║  │                          │  │                          │ ║
  ║  │  Granite-1 (zone-a) ─────────► registers in etcd       │ ║
  ║  │  Granite-2 (zone-b)      │  │  /us-east/granite/       │ ║
  ║  │  Granite-3 (zone-c)      │  │    nodes/{node-id}       │ ║
  ║  └──────────────────────────┘  └──────────────────────────┘ ║
  ║                                                              ║
  ║  ┌──────────────────────────────────────────────────────┐   ║
  ║  │  HERMES                                               │   ║
  ║  │  consumes Redis Streams → pushes to remote instance   │   ║
  ║  └──────────────────────────┬───────────────────────────┘   ║
  ╚══════════════════════════════╪═══════════════════════════════╝
                                 │ async cross-region
                                 ▼
  ╔══════════════════════════════════════════════════════════════╗
  ║                    INSTANCE: eu-west                         ║
  ║                    (mirror structure)                        ║
  ╚══════════════════════════════════════════════════════════════╝

  ┌──────────────────────────────────────────────────────────┐
  │  ORACLE (per deployment)                                  │
  │  OTel Collector → Jaeger (traces)                        │
  │  Prometheus → Grafana (metrics)                          │
  │  Loki → Grafana (logs)                                   │
  └──────────────────────────────────────────────────────────┘
```

---

## 5. Component Deep Dives

### 5.1 Vault-Gate

**Responsibilities:**

- Expose S3-compatible REST API (`PUT /bucket/key`, `GET /bucket/key`, `DELETE /bucket/key`, `HEAD /bucket/key`, `GET /bucket` list)
- Resolve bucket → instance mapping via etcd lookup
- Forward write requests to the Obsidian leader of the correct instance
- On reads: ask Obsidian for the chunk manifest, then fetch chunks directly from Granite nodes in parallel, reassemble, stream to client
- Compute MD5 ETag over full blob content on write (S3 compatibility)
- Stateless — no local state, no disk, can be scaled horizontally behind any load balancer

**Why stateless:** Vault-Gate's job is protocol translation and routing. Keeping it stateless means any instance handles any request, making scaling and failure recovery trivial. No leader election needed here.

**Routing logic (two hops):**

```
On any request for bucket "photos":
  Hop 1 — etcd lookup: /blob-vault/buckets/photos/instance → "us-east"
  Hop 2 — etcd lookup: /blob-vault/us-east/clusters/ → pick cluster by bucket hash
           etcd lookup: /blob-vault/us-east/clusters/c1/obsidian/leader → "10.0.0.5:9000"
  gRPC call to that cluster's Obsidian leader
  (both hops are cached in-process with a short TTL)
```

Bucket-to-cluster assignment is set **at bucket creation time** and never changes unless explicitly migrated. Vault-Gate does not use consistent hashing — it does an explicit etcd lookup. Consistent hashing is used by Obsidian internally for chunk→Granite placement, which is a separate concern.

**Read data path (redirect pattern):**

```
GET /photos/cat.jpg
  1. Vault-Gate → Obsidian: GetChunkManifest(bucket, key)
  2. Obsidian returns: [ {chunk_id, granite_node_addr, index}, ... ]
  3. Vault-Gate fetches all chunks from Granite nodes in parallel (goroutines)
  4. Reassembles in order, streams to client
```

Obsidian never touches blob data. It only returns addresses. This keeps Obsidian a pure control plane and prevents it from becoming a data throughput bottleneck.

---

### 5.2 Obsidian

**Responsibilities:**

- Chunk placement: decide which Granite nodes receive each chunk (zone-aware, consistent hashing)
- Maintain chunk manifests in Postgres
- Version management: every PUT creates a new version record
- Granite node membership: watch etcd for nodes joining/leaving, update in-memory ring
- Leader election: one active leader per cluster via etcd lease
- Repair scheduling: detect under-replicated chunks, re-drive missing replicas (Phase 3)
- Emit replication jobs to Redis Streams for Hermes (Phase 4)

**Leader election:**

- Each Obsidian node campaigns for a lease at startup
- etcd key: `/blob-vault/{instance}/clusters/{cluster-id}/obsidian/leader`
- Keys are namespaced by both instance and cluster-id — Obsidian nodes in Cluster-1 and Cluster-2 compete for entirely separate lease keys, preventing any cross-cluster election collision
- Lease TTL: 15 seconds, renewed every 5 seconds
- On leader death: lease expires, standby wins new campaign within TTL window (~15s max)
- Standbys serve read requests (metadata lookups from Postgres) at all times
- Only leader performs write coordination (chunk placement, ring rebalancing)

**Consistent hashing ring:**

- Built in-memory from the Granite node registry in etcd
- Each Granite node gets N virtual nodes on the ring (configurable, default 150)
- Chunk ID (derived from blob key + chunk index) is hashed onto the ring
- 3 distinct nodes are selected, enforcing zone diversity (no two replicas in same zone)
- Ring is rebuilt on every Granite membership change event from etcd

**Intra-instance sharding (future):**

- When Postgres becomes a bottleneck, Obsidian shards by `bucket_id`
- Each shard owns a range of bucket IDs and has its own Postgres
- Vault-Gate routing table gains one more hop: bucket → instance → obsidian shard
- Schema is designed for this from day one (bucket_id denormalized everywhere)

---

### 5.3 Granite

**Responsibilities:**

- Store and retrieve raw binary chunks
- Compute and verify CRC32C checksum on every write and read
- Maintain chunk metadata in local SQLite (WAL mode)
- Self-register in etcd with a heartbeat lease on startup
- Expose gRPC API for chunk operations
- Support background scrub (triggered by Obsidian)

**On-disk layout:**

```
/granite-data/
  node.meta                        ← stable node ID (generated once, persisted)
  volumes/
    {volume-id}/
      volume.meta                  ← capacity, used bytes, status
      chunks/
        {xx}/                      ← first 2 hex chars of chunk-id (256 subdirs)
          {chunk-id}.chunk         ← raw binary data
```

**Why subdirectories by first 2 hex chars:** A flat directory with millions of files degrades filesystem performance (ext4 inode limits, directory scan times). Two hex chars creates 256 subdirectories, distributing load evenly. This is the same technique Git uses for `.git/objects/`.

**SQLite schema (per node):**

```sql
CREATE TABLE chunks (
  chunk_id     TEXT PRIMARY KEY,
  volume_id    TEXT NOT NULL,
  blob_id      TEXT NOT NULL,       -- for "find all chunks of blob X" queries
  chunk_index  INTEGER NOT NULL,
  size_bytes   INTEGER NOT NULL,
  checksum_crc INTEGER NOT NULL,    -- CRC32C value
  created_at   INTEGER NOT NULL,    -- unix timestamp
  status       TEXT NOT NULL        -- healthy | corrupt | pending_delete
);
```

**Why SQLite over sidecar files:** Obsidian needs to ask "give me all chunks for blob X on this node" during repair. With sidecar files this requires a full directory scan. SQLite makes it a single indexed query. SQLite in WAL mode is crash-safe and has zero operational overhead (single file, no network, no daemon).

**SQLite abstraction:** The SQLite interaction is hidden behind a `ChunkStore` interface from day one. If concurrent write throughput becomes a bottleneck, we swap the implementation to BadgerDB (pure Go, LSM-tree, built for concurrent writes) without touching any other code.

**Node ID stability:** Node ID is generated (UUID) on first boot and written to `node.meta`. On all subsequent restarts, the same ID is read from `node.meta`. This prevents Obsidian from treating a restarted node as a new node and triggering unnecessary rebalancing.

**gRPC API:**

```protobuf
service GraniteService {
  rpc PutChunk(PutChunkRequest) returns (PutChunkResponse);
  rpc GetChunk(GetChunkRequest) returns (stream ChunkData);
  rpc DeleteChunk(DeleteChunkRequest) returns (DeleteChunkResponse);
  rpc StatChunk(StatChunkRequest) returns (ChunkStatResponse);
  rpc ScrubVolume(ScrubRequest) returns (stream ScrubEvent);
  rpc NodeHealth(HealthRequest) returns (HealthResponse);
}
```

**Self-registration flow:**

```
Granite boots
  → read/generate node ID from node.meta
  → register in etcd: /blob-vault/{instance}/granite/nodes/{node-id}
    value: { id, address, region, zone, capacity_bytes, status }
    with lease TTL=15s
  → start heartbeat goroutine (renews lease every 5s)
  → if node dies: lease expires, Obsidian watch fires, node removed from ring
```

---

### 5.4 Hermes

**Responsibilities:**

- Consume replication job events from Redis Streams (per-bucket streams for ordering)
- For each job: read chunks from source region Granite nodes, write to target region Granite nodes
- Update replication status in Postgres on success
- Retry with exponential backoff, dead letter queue for permanently failed jobs
- Emit replication lag metrics to Prometheus

**Why async cross-region:** Synchronous cross-region writes would add 50-200ms to every client write (inter-region network latency). Every real system (S3 CRR, GCS replication, Azure GRS) does cross-region replication asynchronously. The tradeoff is accepted eventual consistency between regions.

**Per-bucket stream ordering:** Replication events for the same bucket are published to the same Redis stream key. This ensures version 2 of an object is never applied to the remote region before version 1.

---

### 5.5 Oracle

**Responsibilities:**

- OpenTelemetry Collector: receives traces from all services, exports to Jaeger
- Prometheus: scrapes `/metrics` from all services
- Grafana: dashboards for cluster health, replication lag, request rates, error rates
- Loki: aggregates structured logs from all services

Every service emits from day one:

- **Structured logs** via `zerolog` (JSON, with trace ID attached)
- **Metrics** via `prometheus/client_golang` on `/metrics`
- **Traces** via OpenTelemetry SDK, exported to OTel Collector

---

## 6. Data Flows

### 6.1 Write Path (PUT /bucket/key)

```
1. Client → Vault-Gate: PUT /photos/cat.jpg (body: file bytes)
2. Vault-Gate:
   a. Compute MD5 ETag over full body
   b. Split into chunks (config-driven size, default 64MB)
   c. etcd lookup: bucket "photos" → instance "us-east"
   d. gRPC → Obsidian leader: PutObject(bucket, key, chunk_count, etag, content_type)
3. Obsidian leader:
   a. Create object + version record in Postgres (status=pending)
   b. For each chunk: hash chunk_id onto consistent ring → select 3 Granite nodes (zone-diverse)
   c. Write chunk_manifests to Postgres
   d. Return chunk placement plan to Vault-Gate: [{chunk_index, chunk_id, [granite_addr_1,2,3]}]
4. Vault-Gate:
   a. For each chunk: fan out writes to all 3 Granite nodes in parallel (goroutines)
   b. Wait for W=2 acks (quorum) per chunk
   c. On quorum met for all chunks: gRPC → Obsidian: CommitObject(version_id)
5. Obsidian: update version status=complete, update object.latest_version_id
6. Vault-Gate: return 200 OK + ETag to client
```

### 6.2 Read Path (GET /bucket/key)

```
1. Client → Vault-Gate: GET /photos/cat.jpg
2. Vault-Gate:
   a. etcd lookup: bucket → instance → Obsidian leader
   b. gRPC → Obsidian: GetChunkManifest(bucket, key)
3. Obsidian:
   a. Postgres lookup: object → latest_version → chunk_manifests
   b. Return: [{chunk_index, chunk_id, [granite_addr_1,2,3]}]
4. Vault-Gate:
   a. For each chunk: pick one healthy Granite node (round-robin or latency-based)
   b. Fetch all chunks in parallel from Granite via gRPC
   c. Each Granite node: verify CRC32C on read, return chunk bytes
   d. Vault-Gate reassembles chunks in order, streams to client
5. Client receives file stream
```

### 6.3 Node Join/Leave Flow

```
Granite node boots:
  → registers in etcd with lease
  → Obsidian watch fires: "granite-4 joined"
  → Obsidian adds granite-4 to consistent ring
  → minimal keyspace redistribution (consistent hashing property)
  → Obsidian schedules background rebalance for affected chunks

Granite node dies:
  → heartbeat stops → etcd lease expires (≤15s)
  → Obsidian watch fires: "granite-1 left"
  → Obsidian removes granite-1 from ring
  → Obsidian scans chunk_manifests for chunks that had granite-1 as a replica
  → Schedules repair jobs: re-replicate those chunks to a new node
```

---

## 7. Data Model (Postgres)

```sql
-- Partition key for future sharding: bucket_id is always first
-- All tables that descend from a bucket carry bucket_id denormalized

CREATE TABLE buckets (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  name            TEXT UNIQUE NOT NULL,
  instance        TEXT NOT NULL,          -- "us-east", "eu-west"
  versioning      BOOLEAN DEFAULT false,
  created_at      TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE objects (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  bucket_id       UUID NOT NULL REFERENCES buckets(id),
  key             TEXT NOT NULL,
  latest_version_id UUID,
  created_at      TIMESTAMPTZ DEFAULT now(),
  UNIQUE(bucket_id, key)
);

CREATE TABLE versions (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  object_id       UUID NOT NULL REFERENCES objects(id),
  bucket_id       UUID NOT NULL,          -- denormalized for shard locality
  size_bytes      BIGINT NOT NULL,
  content_type    TEXT,
  etag            TEXT,                   -- MD5 of full blob, S3-compat
  status          TEXT NOT NULL,          -- pending | complete | deleted
  created_at      TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE chunk_manifests (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  version_id      UUID NOT NULL REFERENCES versions(id),
  bucket_id       UUID NOT NULL,          -- denormalized for shard locality
  chunk_index     INTEGER NOT NULL,
  chunk_id        TEXT NOT NULL,
  size_bytes      INTEGER NOT NULL,
  checksum_crc    BIGINT NOT NULL,        -- CRC32C
  node_ids        TEXT[] NOT NULL,        -- ["granite-1","granite-2","granite-3"]
  UNIQUE(version_id, chunk_index)
);

CREATE TABLE replication_jobs (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  bucket_id       UUID NOT NULL,
  version_id      UUID NOT NULL,
  source_instance TEXT NOT NULL,
  target_instance TEXT NOT NULL,
  status          TEXT NOT NULL,          -- pending | in_progress | complete | failed
  attempts        INTEGER DEFAULT 0,
  created_at      TIMESTAMPTZ DEFAULT now(),
  updated_at      TIMESTAMPTZ DEFAULT now()
);

-- Indexes
CREATE INDEX idx_objects_bucket_key ON objects(bucket_id, key);
CREATE INDEX idx_versions_object ON versions(object_id);
CREATE INDEX idx_chunk_manifests_version ON chunk_manifests(version_id);
CREATE INDEX idx_replication_jobs_status ON replication_jobs(status, created_at);
```

**Why bucket_id is denormalized:** When we shard Postgres by bucket_id, every query for an object's chunks must stay within one shard. Denormalizing bucket_id into versions and chunk_manifests means no cross-shard joins are ever needed. This is a discipline imposed from day one to avoid an expensive schema migration later.

---

## 8. etcd Key Schema

```
/blob-vault/
  buckets/
    {bucket-name}/
      instance                    → "us-east"

  {instance}/                     e.g. "us-east"
    obsidian/
      leader                      → "obsidian-node-1:9000"
      nodes/
        {node-id}                 → { id, address, status }

    granite/
      nodes/
        {node-id}                 → { id, address, region, zone, capacity_bytes, used_bytes, status }
                                    (etcd lease, TTL=15s, heartbeat every 5s)

    clusters/
      {cluster-id}/
        obsidian/
          leader                  → "obsidian-1:9000"   (per-cluster leader lease)

    hermes/
      cursors/
        {target-instance}         → last processed Redis stream ID
```

**Total key count:** Grows only with number of nodes and buckets — not with number of blobs. A deployment with 100 Granite nodes and 10,000 buckets has ~10,100 etcd keys total. Well within etcd's operational comfort zone.

---

## 9. Checksum Strategy


| Checksum        | Algorithm  | Computed by        | Stored in              | Verified on               | Purpose                                        |
| --------------- | ---------- | ------------------ | ---------------------- | ------------------------- | ---------------------------------------------- |
| Chunk integrity | CRC32C     | Granite (write)    | SQLite                 | Granite (every read)      | Detect disk corruption / bitrot                |
| Blob integrity  | MD5 (ETag) | Vault-Gate (write) | Postgres versions.etag | Client (HTTP ETag header) | S3 compatibility, client-side cache validation |


These are two independent integrity layers serving two different purposes and must not be conflated.

---

## 10. Chunking Strategy


| Parameter            | Default | Config Key                         |
| -------------------- | ------- | ---------------------------------- |
| Max chunk size       | 64 MB   | `CHUNK_SIZE_MAX_BYTES`             |
| Small file threshold | 8 MB    | `CHUNK_SIZE_SMALL_THRESHOLD_BYTES` |


Files under the small file threshold are stored as a single chunk. Files above are split into ceil(size / max_chunk_size) chunks. All chunks — regardless of count — go through the same Granite write path. Obsidian always deals in chunks, never in whole blobs.

---

## 11. Topology & Zone-Aware Placement

```
Deployment
├── Instance: us-east
│   ├── Obsidian Cluster (3 nodes, 1 leader)
│   ├── Granite Cluster
│   │   ├── Zone us-east-1a → Granite-1
│   │   ├── Zone us-east-1b → Granite-2
│   │   └── Zone us-east-1c → Granite-3
│   ├── Postgres (regional, shared by all Obsidian nodes)
│   ├── etcd (regional, shared by all services in instance)
│   ├── Redis (regional, Hermes queue)
│   └── Hermes (1 node)
│
└── Instance: eu-west
    └── (mirror structure)
```

**Zone-aware placement rule:** When selecting 3 Granite nodes for RF=3, Obsidian enforces that no two replicas land in the same zone. A full zone outage (power, network) cannot cause data loss. This is the same rack-awareness strategy used by HDFS, Cassandra, and Kafka.

**Cross-region replication:** Async, handled by Hermes. The write is acknowledged to the client once quorum (W=2) is met within the local instance. Hermes replicates to the remote instance independently. RPO (recovery point objective) is non-zero — a region failure before Hermes replicates means those writes exist only in the source region. This tradeoff is standard and accepted (same as S3 CRR).

---

## 12. Build Phases


| Phase | Name                   | What We Build                                                                                                                                       |
| ----- | ---------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| **1** | Foundation             | Monorepo structure, Granite (single node, gRPC, SQLite, CRC32C), Vault-Gate (basic PUT/GET/DELETE), Docker Compose with 1 Granite + etcd + Postgres |
| **2** | Distribution           | Consistent hashing ring in Obsidian, multi-Granite routing, zone-aware placement, Vault-Gate ↔ Obsidian gRPC, multi-node Docker Compose             |
| **3** | Replication            | RF=3 writes, quorum (W=2/R=2), read repair, pending replication tracking, under-replication detection                                               |
| **4** | Consensus & Membership | etcd leader election for Obsidian, Granite self-registration with leases, node join/leave handling, ring rebalancing, Hermes async replication      |
| **5** | Observability          | OpenTelemetry tracing across all services, Prometheus metrics, Grafana dashboards, Loki structured logs, Oracle Docker Compose stack                |
| **6** | Hardening              | HMAC auth, multipart upload, presigned URLs, versioning API, S3 SDK compatibility testing                                                           |
| **7** | K8s & Production       | Helm charts, StatefulSets for Granite, HPA for Vault-Gate, PersistentVolumes, production runbook                                                    |


Each phase produces a **fully runnable, demonstrable system.** Nothing breaks between phases.

---

## 13. Monorepo Structure (Planned)

```
blob-vault/
├── proto/                        # shared protobuf definitions
│   ├── granite/v1/
│   └── obsidian/v1/
├── services/
│   ├── vault-gate/               # Go module
│   ├── obsidian/                 # Go module
│   ├── granite/                  # Go module
│   └── hermes/                   # Go module
├── internal/                     # shared Go libraries
│   ├── consistent/               # consistent hash ring
│   ├── checksum/                 # CRC32C + MD5 utilities
│   ├── etcdutil/                 # etcd client helpers
│   └── telemetry/                # OTel setup shared across services
├── deploy/
│   ├── docker-compose/
│   │   ├── docker-compose.yml
│   │   └── docker-compose.prod.yml
│   └── helm/                     # Phase 7
├── scripts/                      # dev setup, seed scripts
├── docs/
│   └── architecture.md           # this document
└── Makefile
```

**Why monorepo:** Shared protobuf definitions live in one place. A single `docker-compose.yml` spins up the entire system. Atomic commits across services. Shared internal libraries (`consistent`, `checksum`, `telemetry`) without versioning overhead. This is how most infra teams (Uber, Cloudflare, HashiCorp) structure multi-service Go projects.

---

## 14. Key Design Decisions Log


| Decision                 | Choice                                     | Justification                                                                                          |
| ------------------------ | ------------------------------------------ | ------------------------------------------------------------------------------------------------------ |
| Language                 | Go                                         | First-class gRPC, goroutine-based concurrency ideal for fan-out writes, static binaries for containers |
| Internal comms           | gRPC                                       | Typed, efficient, streaming support for large chunks, code generation from proto                       |
| External API             | S3-compatible REST                         | Any S3 client works out of the box; massive ecosystem compatibility                                    |
| Metadata store           | Postgres (regional, shared)                | Unbounded growth, relational queries, future sharding by bucket_id                                     |
| Coordination store       | etcd (regional, shared)                    | Small key count, strong consistency, native lease + watch primitives                                   |
| Chunk storage            | SQLite per Granite node                    | Zero ops, crash-safe (WAL), queryable for repair operations                                            |
| Chunk store abstraction  | Interface (`ChunkStore`)                   | Swap SQLite → BadgerDB if concurrent write throughput requires it                                      |
| Consensus                | etcd leader election                       | Production-grade Raft without the liability of a custom implementation                                 |
| Hashing                  | Consistent hashing with virtual nodes      | Minimal reshuffling on node join/leave; same technique as Cassandra/DynamoDB                           |
| Replication              | RF=3, W=2, R=2 (quorum)                    | Tolerates 1 node failure; W+R > N guarantees no stale reads                                            |
| Zone placement           | Zone-diverse replica selection             | Full zone failure cannot cause data loss                                                               |
| Cross-region replication | Async via Hermes                           | Synchronous cross-region writes are a latency disaster; this is industry standard                      |
| Read data path           | Redirect (Vault-Gate fetches from Granite) | Obsidian stays pure control plane; no data throughput bottleneck                                       |
| Chunk integrity          | CRC32C                                     | Hardware-accelerated, sufficient for bitrot detection                                                  |
| Blob integrity           | MD5 ETag                                   | S3 compatibility requirement                                                                           |
| Node ID                  | Persisted to node.meta                     | Stable across restarts; prevents false membership churn                                                |
| Deployment               | Docker Compose (dev) → Helm/K8s (prod)     | Fast local iteration; K8s-ready from day one (env config, health checks, graceful shutdown)            |


