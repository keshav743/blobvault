package repair

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	internal_gc "github.com/blobvault/internal/graniteclient"
	"github.com/blobvault/internal/types"
	"github.com/blobvault/obsidian/config"
	"github.com/blobvault/obsidian/internal/leader"
	"github.com/blobvault/obsidian/internal/noderegistry"
	"github.com/blobvault/obsidian/internal/store"
	"go.uber.org/zap"
)

const (
	repairInterval  = 5 * time.Minute
	repairOlderThan = 5 * time.Minute
	repairLimit     = 100
	maxAttempts     = 3
)

type repairer struct {
	cfg         config.Config
	obLeader    leader.Election
	leaderWatch <-chan leader.Event
	store       store.Store
	registry    *noderegistry.Registry
	granite     internal_gc.Client
	logger      *zap.Logger

	cancelRepair context.CancelFunc
}

func NewRepairer(
	cfg config.Config,
	election leader.Election,
	store store.Store,
	registry *noderegistry.Registry,
	granite internal_gc.Client,
	logger *zap.Logger,
) *repairer {
	r := &repairer{
		cfg:         cfg,
		obLeader:    election,
		leaderWatch: election.Subscribe(),
		store:       store,
		registry:    registry,
		granite:     granite,
		logger:      logger,
	}
	go r.watchDog()
	return r
}

// watchDog reacts to leader election events and starts/stops the repair loop accordingly.
// Runs for the lifetime of the process.
func (r *repairer) watchDog() {
	if r.obLeader.IsLeader() {
		r.logger.Info("repair: node is already leader on startup, starting repair loop")
		r.startRepair()
	}

	for event := range r.leaderWatch {
		if event.LeaderID == r.cfg.NodeID {
			r.logger.Info("repair: became leader, starting repair loop", zap.Int64("term", event.Term))
			r.startRepair()
		} else {
			r.logger.Info("repair: lost leadership, stopping repair loop", zap.String("new_leader", event.LeaderID))
			r.stopRepair()
		}
	}
}

func (r *repairer) startRepair() {
	r.stopRepair()
	ctx, cancel := context.WithCancel(context.Background())
	r.cancelRepair = cancel
	go r.repairLoop(ctx)
}

func (r *repairer) stopRepair() {
	if r.cancelRepair != nil {
		r.cancelRepair()
		r.cancelRepair = nil
	}
}

// repairLoop ticks every repairInterval and drives one repair round.
// Exits when ctx is cancelled (i.e. leadership is lost).
func (r *repairer) repairLoop(ctx context.Context) {
	r.logger.Info("repair: loop started")
	defer r.logger.Info("repair: loop stopped")

	ticker := time.NewTicker(repairInterval)
	defer ticker.Stop()

	r.runRepair(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.runRepair(ctx)
		}
	}
}

// runRepair performs one repair pass: pending replications + under-replication scan.
func (r *repairer) runRepair(ctx context.Context) {
	r.logger.Info("repair: running repair pass")
	pending, err := r.store.GetPendingReplications(ctx, types.ReplicationStatusPending, repairOlderThan, repairLimit, 0)
	if err != nil {
		r.logger.Error("repair: get pending replications failed", zap.Error(err))
		return
	}

	var wg sync.WaitGroup
	for _, job := range pending {
		wg.Add(1)
		go func(j types.ChunkReplication) {
			defer wg.Done()
			r.repairChunk(ctx, j)
		}(job)
	}
	wg.Wait()
}

// repairChunk fetches the chunk from a healthy replica and writes it to the pending node.
func (r *repairer) repairChunk(ctx context.Context, job types.ChunkReplication) {
	log := r.logger.With(
		zap.String("chunk_id", job.ChunkID),
		zap.String("target_node_id", job.NodeID),
	)

	// 1. Find a healthy node that already holds this chunk
	sourceNodeID, err := r.store.GetHealthyReplicaForChunk(ctx, job.ChunkID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			log.Warn("repair: no healthy replica found — cannot repair yet, will retry next pass")
		} else {
			log.Error("repair: failed to find healthy replica", zap.Error(err))
		}
		return
	}

	sourceNode, ok := r.registry.Get(sourceNodeID)
	if !ok {
		log.Warn("repair: source node not in live registry — may have left the cluster", zap.String("source_node_id", sourceNodeID))
		return
	}

	// 2. Fetch chunk bytes from the healthy source node (streaming → buffer)
	chunkData, err := r.granite.GetChunk(ctx, job.ChunkID, sourceNode.Addr)
	if err != nil {
		log.Error("repair: get chunk from source failed", zap.String("source_addr", sourceNode.Addr), zap.Error(err))
		r.handleFailure(ctx, job, log)
		return
	}
	data, err := io.ReadAll(chunkData.Reader)
	if err != nil {
		log.Error("repair: read chunk data failed", zap.Error(err))
		r.handleFailure(ctx, job, log)
		return
	}

	// 3. Look up chunk manifest for chunk_index (Granite stores this in its local SQLite)
	manifest, err := r.store.GetChunkManifestByChunkID(ctx, job.ChunkID)
	if err != nil {
		log.Error("repair: get chunk manifest failed", zap.Error(err))
		r.handleFailure(ctx, job, log)
		return
	}

	// 4. Resolve target node address
	targetNode, ok := r.registry.Get(job.NodeID)
	if !ok {
		log.Warn("repair: target node not in live registry — may have rejoined under different ID")
		return
	}

	// 5. Write chunk to the target node
	if _, err := r.granite.PutChunkBytes(
		ctx,
		job.ChunkID,
		job.VersionID, // blob_id scoped to the version
		int32(manifest.ChunkIndex),
		data,
		targetNode.Addr,
	); err != nil {
		log.Error("repair: put chunk to target failed", zap.String("target_addr", targetNode.Addr), zap.Error(err))
		r.handleFailure(ctx, job, log)
		return
	}

	// 6. Mark complete in Postgres
	if err := r.store.UpdateChunkReplicationStatus(ctx, job.ChunkID, job.NodeID, types.ReplicationStatusComplete); err != nil {
		log.Error("repair: mark complete failed", zap.Error(err))
		return
	}

	log.Info("repair: chunk repaired",
		zap.String("source_addr", sourceNode.Addr),
		zap.String("target_addr", targetNode.Addr),
	)
}

// handleFailure increments the attempt counter and marks the record failed once maxAttempts is reached.
func (r *repairer) handleFailure(ctx context.Context, job types.ChunkReplication, log *zap.Logger) {
	newAttempts, err := r.store.IncrementReplicationAttempts(ctx, job.ChunkID, job.NodeID)
	if err != nil {
		log.Error("repair: increment attempts failed", zap.Error(err))
		return
	}
	if newAttempts >= maxAttempts {
		if err := r.store.UpdateChunkReplicationStatus(ctx, job.ChunkID, job.NodeID, types.ReplicationStatusFailed); err != nil {
			log.Error("repair: mark failed status failed", zap.Error(err))
		} else {
			log.Warn("repair: chunk marked failed after max attempts", zap.Int("attempts", newAttempts))
		}
	}
}
