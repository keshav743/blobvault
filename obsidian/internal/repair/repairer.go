package repair

import (
	"context"
	"time"

	"github.com/blobvault/internal/types"
	"github.com/blobvault/obsidian/config"
	"github.com/blobvault/obsidian/internal/leader"
	"github.com/blobvault/obsidian/internal/store"
	"go.uber.org/zap"
)

const repairInterval = 30 * time.Second

type repairer struct {
	cfg         config.Config
	obLeader    leader.Election
	leaderWatch <-chan leader.Event
	logger      *zap.Logger
	store       store.Store

	cancelRepair context.CancelFunc
}

func NewRepairer(cfg config.Config, election leader.Election, store store.Store, logger *zap.Logger) *repairer {
	r := &repairer{
		cfg:         cfg,
		obLeader:    election,
		leaderWatch: election.Subscribe(),
		logger:      logger,
		store:       store,
	}
	go r.watchDog()
	return r
}

// watchDog reacts to leader election events and starts/stops the repair loop accordingly.
// Runs for the lifetime of the process.
func (r *repairer) watchDog() {
	// Catch the case where this node already won election before watchDog started.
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
	r.stopRepair() // cancel any in-flight loop before starting a new one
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
// Exits when ctx is cancelled (i.e. when leadership is lost).
func (r *repairer) repairLoop(ctx context.Context) {
	r.logger.Info("repair: loop started")
	defer r.logger.Info("repair: loop stopped")

	ticker := time.NewTicker(repairInterval)
	defer ticker.Stop()

	// Run one pass immediately so we don't wait a full interval on startup.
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

// runRepair performs one repair pass.
func (r *repairer) runRepair(ctx context.Context) {
	r.logger.Info("repair: running repair pass")
	replicationJobs, err := r.store.GetPendingReplications(ctx, types.ReplicationStatusPending, 2*time.Minute, 100, 0)
	if err != nil {
		r.logger.Error("repair: run failed", zap.Error(err))
		return
	}

	// Repair chunks in parallel
	for _, job := range replicationJobs {
		go r.repairChunk(job)
	}
}

func (r *repairer) repairChunk(job types.ChunkReplication) {
	r.logger.Info("repairing chunk", zap.Any("chunk", job))
}
