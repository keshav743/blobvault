# blob-vault — Backlog & Action Items
> Things noted during development to revisit in later phases.
> Updated as we go.

---

## Phase 1 Cleanup (revisit before Phase 2 complete)

### Testing
- [ ] Write tests for `internal/chunkstore` (SQLite implementation)
- [ ] Write tests for `internal/checksum`
- [ ] Write tests for `internal/chunkplacement` (ring, zone diversity, determinism, minimal reshuffling)
- [ ] Write tests for `internal/noderegistry`
- [ ] Write integration test: PUT → GET → bytes match exactly
- [ ] Write integration test: corrupt chunk → trailing header signals error

### Code Quality
- [ ] Move `envutil` to `internal/envutil` (currently duplicated across services)
- [ ] Move logger setup to `internal/logger` (currently duplicated across services)
- [ ] Remove resolved TODO comments across codebase
- [ ] Consistent error message format across Granite + Vault-Gate
- [ ] Add zap structured logging to Granite (currently has `log.Println` in places)
- [ ] `initDataDir` inside `config.Load` — separate concerns (config vs filesystem init)

### Features
- [ ] Trailing header corruption test — verify curl shows `X-Checksum-Error`
- [ ] `HandleListBucket` — currently returns 501, implement in Phase 2

---

## Phase 3 — Replication & Repair

### Placement Improvements
- [ ] Capacity-aware selection — prefer nodes with more free bytes within each zone
      instead of just first node encountered while walking ring
- [ ] Health-aware placement — skip degraded/unhealthy nodes during `GetPlacement`
- [ ] `FreeBytes` populated from `NodeHealth` gRPC polling (requires health poller)

### Repair
- [ ] Pending replication records in Postgres — write before fan-out, mark complete after RF=3
      prevents silent RF degradation
- [ ] Read repair — on GET, if one replica has bad checksum, re-replicate from healthy replica
- [ ] Scrub job — Obsidian periodically asks Granite for all chunk IDs,
      cross-references against Postgres chunk_manifests, deletes orphans
- [ ] Under-replication detection — scan chunk_manifests for node_ids with length < RF
- [ ] `UpdateStatus` on Granite SQLite — mark chunks corrupt when scrub finds mismatch
- [ ] `ScrubVolume` gRPC handler on Granite — streams all chunk IDs back to Obsidian

### Node Health Integration
- [ ] NodeHealth gRPC call on Granite join before adding to ring
- [ ] Health check before adding node to ring — verify node is actually reachable
- [ ] Consecutive failure tracking — remove node from ring after N failed health checks
- [ ] `HealthPoller` in noderegistry — periodically polls NodeHealth, updates registry

### Soft Deletes
- [ ] Soft deletes with tombstone records on objects table
- [ ] Configurable retention window before hard delete
- [ ] Background hard delete job after retention elapsed
- [ ] Hermes delete event replication to remote region

---

## Phase 4 — Consensus & Membership

### Placement Improvements
- [ ] Weighted virtual nodes — nodes with more capacity get more virtual nodes
- [ ] Rebalancing — when node joins, move subset of existing chunks to it
- [ ] Cross-cluster placement awareness

### Hermes Async Replication
- [ ] Per-bucket Redis stream keys for ordering guarantee
- [ ] Hermes backpressure — circuit breaker if replication lag exceeds threshold
- [ ] Dead letter queue for permanently failed replication jobs
- [ ] Replication lag metric exposed to Prometheus

---

## Phase 5 — Observability

### Placement Metrics
- [ ] Track which nodes are receiving most chunk placements
- [ ] Prometheus alert when zone diversity cannot be satisfied
- [ ] Grafana dashboard: placement distribution across nodes

---

## Phase 6 — Hardening

### Auth
- [ ] HMAC request signing (simplified S3 Signature V4)
- [ ] mTLS for internal service-to-service communication

### Versioning
- [ ] Versioning API (`GET /{bucket}/{key}?versions`, `GET /{bucket}/{key}?versionId=x`)
- [ ] `ListObjectVersions` RPC in Obsidian
- [ ] `RestoreObjectVersion` RPC in Obsidian

### S3 Compatibility
- [ ] Multipart upload
- [ ] Presigned URLs
- [ ] Rate limiting in Vault-Gate (per-bucket, token bucket)
- [ ] S3 SDK compatibility test (AWS Go SDK pointed at blob-vault)

---

## Architecture Decisions Deferred

| Decision | Deferred To | Notes |
|---|---|---|
| Soft deletes | Phase 6 | Hard deletes fine for now |
| Active-Active cross-region | Not planned | Active-Passive sufficient |
| PgBouncer connection pooling | Post Phase 1 | Add when needed |
| SQLite → BadgerDB swap | If needed | Interface makes it one-file change |
| Obsidian split into microservices | If needed | Monolith-first |
| Zone relaxation in placement | Phase 3 | Currently hard fail |
| Multi-volume support on Granite | Phase 7 | Single volume for now |

---

## Known Technical Debt

| Item | Location | Notes |
|---|---|---|
| `initDataDir` inside `config.Load` | `granite/config.go` | Side effect in config |
| In-memory manifest | `vault-gate/manifest.go` | Phase 1 only |
| Hardcoded `GRANITE_ADDR` | `vault-gate/config.go` | Phase 1 only |
| No request size limit on PUT | `vault-gate/handler.go` | Should cap max upload size |
| `HandleListBucket` returns 501 | `vault-gate/handler.go` | Implement in Phase 2 |
| No retry logic on Granite client | `vault-gate/graniteclient.go` | Add in Phase 3 |

---

## Phase 3 Additions (from discussion)

### Replication Modes
- [ ] Configurable replication mode per bucket:
      Mode 1 (default): W=2 quorum sync, 3rd replica async within region
      Mode 2 (fast/eventual): W=1, all replicas async
      Configurable via bucket setting or per-request header
      Similar to Cassandra's consistency=ONE vs consistency=QUORUM

---

## Phase 4 Additions (from discussion)

### Obsidian Leader Election + Vault-Gate Discovery
- [ ] Obsidian leader election via etcd lease
      Key: /blob-vault/{region}/clusters/{cluster-id}/obsidian/leader
      Value: "obsidian-1:9000"
      TTL=15s, renewed every 5s
- [ ] Vault-Gate watches etcd leader key
      On leader change → etcd watch fires → Vault-Gate updates target address
      Replace hardcoded OBSIDIAN_ADDR with dynamic etcd discovery
- [ ] Standby Obsidian nodes serve read-only requests
      GetChunkManifest can go to any node
      PutObject, CommitObject, DeleteObject go to leader only
- [ ] Leader failover test
      Kill leader → standby elected within 15s → writes resume

### Cross-Region Replication Status
- [ ] Add replication statuses to version:
      pending | complete | replicating | replicated | deleted
- [ ] Remote region Vault-Gate checks replication status before serving
      If status=replicating → return 503 + Retry-After header
- [ ] Hermes updates version status to 'replicated' on completion

---

## Phase 3 Implementation Notes

### Repair Job — Node Replacement After Max Attempts
- [ ] After N failed attempts on a node, pick a NEW healthy node from ring
- [ ] Write chunk to new node
- [ ] UPDATE chunk_manifests: array_replace(node_ids, old_node, new_node)
- [ ] INSERT new chunk_replication record for new node (status=complete)
- [ ] Keep old failed record for audit trail
- [ ] Store method needed: ReplaceChunkNode(ctx, chunkID, oldNodeID, newNodeID)
      SQL: UPDATE chunk_manifests SET node_ids = array_replace(node_ids, $1, $2) WHERE chunk_id = $3

### chunk_manifests — GIN Index For Node Lookup
- [ ] Add to migration:
      CREATE INDEX idx_chunk_manifests_node_ids ON chunk_manifests USING GIN (node_ids)
      Enables: SELECT * FROM chunk_manifests WHERE node_ids @> ARRAY['granite-1']
      Used by: repair job after node dies to find all affected chunks

### GetUnderReplicatedChunks vs GetPendingReplications
- GetPendingReplications → in-flight writes not yet confirmed (repair re-drives them)
- GetUnderReplicatedChunks → chunks with fewer than RF complete replicas (catches fallen-through cases)
- Both needed: pending handles normal flow, under-replicated handles edge cases

---

## Phase 3 — Quorum Writer Design Notes

### Option A — FanOut returns channel for late results (deferred)
- FanOut returns (results []WriteResult, lateCh <-chan WriteResult, err error)
- Vault-Gate uses results for CommitObject immediately
- Background goroutine reads lateCh, calls Obsidian UpdateReplicationStatus
- Cleaner than repair job for 3rd replica tracking
- Deferred: repair job handles stragglers for now (Option B)

### Quorum Writer Module
- Lives in internal/quorum/writer.go
- Takes GraniteWriter interface in constructor (not concrete GraniteClient)
- W threshold configurable at construction time (default W=2)
- GraniteWriter interface defined in quorum package
- GraniteClient in Vault-Gate implements GraniteWriter automatically
- Wired via fx: quorum.NewWriter(granite, 2)

---

## Phase 3/4 — Node Crash During Write (Investigation Needed)

### Scenario: Node crashes mid-write during PUT
- Vault-Gate is writing chunks to granite-1, granite-2, granite-3
- granite-3 crashes mid-write
- FanOut returns success (W=2 met with granite-1 + granite-2)
- CommitObject called with granite-3 as pending in chunk_replication

**Questions to verify:**
- [ ] Does granite-3 have a partial .chunk file on disk after crash?
      If yes → scrub job needs to detect and cleanup partial files
      Partial file = file exists but SQLite has no record (or wrong size)
- [ ] Does Postgres have correct state after partial write?
      chunk_replication should show granite-3 as pending ✅
      chunk_manifests should have granite-3 in node_ids ✅
      repair job should re-drive write to granite-3 ✅
- [ ] What if granite-3 crashes AFTER writing chunk but BEFORE sending ACK?
      Vault-Gate treats it as failed (no ACK = error)
      granite-3 has the chunk on disk + SQLite record
      chunk_replication marks granite-3 as pending
      repair job tries to write → granite-3 already has it
      ON CONFLICT DO NOTHING in SQLite handles duplicate ✅
      But: two copies of same chunk on granite-3 disk? No — same chunk_id = same file path
- [ ] What if Obsidian crashes after CommitObject starts but before it completes?
      version stays pending in Postgres
      chunk_manifests partially inserted (transaction rolled back) ✅
      chunk_replication not created
      Vault-Gate gets error → cleans up Granite chunks
      Client retries → new version created → clean state ✅
- [ ] Orphaned pending versions cleanup
      versions with status=pending older than threshold should be cleaned up
      Add background job to delete pending versions + their chunks
      Similar to repair job but for incomplete uploads

**Priority:** Phase 4 — investigate and verify after repair job is working

---

## Crash Recovery & Partial State (Cross-Cutting)

> None of these are handled today. Audit and fix before Phase 6 hardening.

### Vault-Gate
- [ ] Crash mid-PUT after chunks written but before CommitObject
      chunks exist on Granite, version stays `pending` in Postgres forever
      fix: orphaned pending version cleanup job (scan versions status=pending older than threshold, delete chunks, mark version deleted)
- [ ] Crash mid-DELETE after Obsidian marks deleted but before Granite chunks removed
      fix: scrub job cross-references versions status=deleted with Granite — deletes orphaned chunks
- [ ] No request size limit on PUT — OOM possible on huge upload
      fix: cap at configurable max (e.g. 5GB), return 413 early

### Obsidian
- [ ] Crash mid-CommitObject — version stays pending, chunk_manifests partially inserted (tx rollback handles partial inserts ✅ but version stays pending)
      fix: same orphaned version cleanup job as above
- [ ] Leader crash mid-repair — repair job was in-flight, records stay pending
      fix: stateless repair loop — next elected leader picks up same pending records on next tick ✅ (already handled by design)
- [ ] Obsidian restart loses in-memory ring state
      fix: ring rebuilt from etcd on startup via membership watcher ✅ (already handled)
- [ ] Repair loop holds chunk bytes in memory (up to 64MB per goroutine × 100 concurrent)
      fix: cap repair concurrency, add semaphore to repairLoop

### Granite
- [ ] Crash mid-PutChunk — partial .chunk file on disk, no SQLite record
      fix: scrub job detects orphaned files (file exists, no SQLite row or size mismatch) and deletes them
- [ ] Crash mid-DeleteChunk — SQLite row deleted but file remains (or vice versa)
      fix: scrub reconciles SQLite vs disk on startup
- [ ] SQLite WAL file left open after crash — next boot may need WAL recovery
      fix: verify SQLite WAL mode handles this automatically (it does, but add startup integrity check)
- [ ] Disk full — PutChunk fails mid-write, partial file left
      fix: pre-check available space before write; cleanup partial file on error

### General
- [ ] No graceful shutdown handling (SIGTERM) on any service
      fix: Phase 7 K8s item — but add signal handling + drain before that
- [ ] etcd client reconnect on partition — all services assume etcd always reachable
      fix: verify etcd client v3 handles reconnect automatically (it does), add readiness probe that fails if etcd unreachable
- [ ] Postgres connection lost mid-transaction — error returned but no retry
      fix: add retry with backoff on transient Postgres errors (connection reset, serialization failure)
