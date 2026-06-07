package leader

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/blobvault/obsidian/config"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

func RegisterElectionLifecycle(lc fx.Lifecycle, election Election) {
	lc.Append(fx.Hook{
		OnStart: func(ctx context.Context) error {
			go election.Campaign(context.Background())
			return nil
		},
		OnStop: func(ctx context.Context) error {
			return nil // Campaign stops via ctx cancellation
		},
	})
}

func NewElection(
	cfg config.Config,
	client *clientv3.Client,
	logger *zap.Logger,
) Election {
	return &election{
		cfg:    cfg,
		client: client,
		key:    fmt.Sprintf("/blob-vault/%s/clusters/%s/obsidian/leader", cfg.Region, cfg.ClusterID),
		ttl:    15, // In seconds
		logger: logger,
	}
}

// Campaign runs the election loop — blocks until ctx is cancelled
// Should be run in a goroutine
func (e *election) Campaign(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			e.resign(ctx)
			return
		default:
		}

		if err := e.tryBecomeLeader(ctx); err != nil {
			e.logger.Debug("did not win election, watching for leader", zap.Error(err))
			// watch existing leader until it disappears
			e.watchLeader(ctx)
			continue
		}

		// won — hold until lost
		e.holdLeadership(ctx)
	}
}

// Subscribe returns a channel that receives every leadership Event
// Each subscriber gets their own channel — all receive every event
func (e *election) Subscribe() <-chan Event {
	e.subMu.Lock()
	defer e.subMu.Unlock()
	ch := make(chan Event, 16)
	e.subscribers = append(e.subscribers, ch)
	return ch
}

// IsLeader returns true if this node is currently the leader
func (e *election) IsLeader() bool {
	v := e.currentLeader.Load()
	if v == nil {
		return false
	}
	return v.(Event).LeaderID == e.cfg.NodeID
}

// CurrentLeader returns the current leadership state
func (e *election) CurrentLeader() Event {
	v := e.currentLeader.Load()
	if v == nil {
		return Event{}
	}
	return v.(Event)
}

func (e *election) tryBecomeLeader(ctx context.Context) error {
	// create lease
	lease, err := e.client.Grant(ctx, leaseTTL)
	if err != nil {
		return fmt.Errorf("grant lease: %w", err)
	}

	// atomic compare-and-swap — only succeeds if key doesn't exist
	info, _ := json.Marshal(LeaderInfo{NodeID: e.cfg.NodeID, Addr: e.cfg.NodeAddr})
	txn := e.client.Txn(ctx)
	resp, err := txn.
		If(clientv3.Compare(clientv3.Version(e.key), "=", 0)).
		Then(clientv3.OpPut(e.key, string(info), clientv3.WithLease(lease.ID))).
		Commit()
	if err != nil {
		e.client.Revoke(ctx, lease.ID)
		return fmt.Errorf("txn: %w", err)
	}
	if !resp.Succeeded {
		e.client.Revoke(ctx, lease.ID)
		return fmt.Errorf("lost election")
	}

	e.leaseID = lease.ID

	// publish — this node is now leader
	e.publish(Event{
		LeaderID:   e.cfg.NodeID,
		LeaderAddr: e.cfg.NodeAddr,
		Term:       int64(lease.ID),
	})

	e.logger.Info("became leader",
		zap.String("node_id", e.cfg.NodeID),
		zap.String("addr", e.cfg.NodeAddr),
		zap.Int64("term", int64(lease.ID)),
	)

	return nil
}

func (e *election) holdLeadership(ctx context.Context) {
	keepAlive, err := e.client.KeepAlive(ctx, e.leaseID)
	if err != nil {
		e.logger.Error("failed to start keepalive", zap.Error(err))
		e.publish(Event{LeaderID: "", LeaderAddr: "", Term: 0}) // No Leader
		return
	}

	for {
		select {
		case resp, ok := <-keepAlive:
			if !ok || resp == nil {
				e.logger.Warn("lost leadership — keepalive channel closed")
				e.publish(Event{LeaderID: "", LeaderAddr: "", Term: 0}) // No Leader
				return
			}
		case <-ctx.Done():
			e.resign(context.Background())
			return
		}
	}
}

// watchLeader watches etcd until the current leader key disappears
// then returns so Campaign can try to win again
func (e *election) watchLeader(ctx context.Context) {
	// first read current leader and publish it
	resp, err := e.client.Get(ctx, e.key)
	if err == nil && len(resp.Kvs) > 0 {
		var leader LeaderInfo
		json.Unmarshal(resp.Kvs[0].Value, &leader)
		e.publish(Event{
			LeaderID:   leader.NodeID,
			LeaderAddr: leader.Addr,
			Term:       resp.Kvs[0].ModRevision,
		})
	}

	// watch for key deletion
	watchCh := e.client.Watch(ctx, e.key)
	for {
		select {
		case wresp := <-watchCh:
			for _, ev := range wresp.Events {
				if ev.Type == clientv3.EventTypeDelete {
					e.logger.Info("leader key deleted — campaigning")
					e.publish(Event{LeaderID: "", LeaderAddr: "", Term: 0}) // No Leader
					return
				}
				if ev.Type == clientv3.EventTypePut {
					// new leader elected
					var leader LeaderInfo
					json.Unmarshal(resp.Kvs[0].Value, &leader)
					e.publish(Event{
						LeaderID:   leader.NodeID,
						LeaderAddr: leader.Addr,
						Term:       ev.Kv.ModRevision,
					})
				}
			}
		case <-ctx.Done():
			return
		}
	}
}

func (e *election) publish(event Event) {
	e.currentLeader.Store(event)
	e.subMu.RLock()
	defer e.subMu.RUnlock()
	for _, ch := range e.subscribers {
		select {
		case ch <- event:
		default:
			e.logger.Warn("subscriber channel full, dropping event",
				zap.String("leader_id", event.LeaderID),
			)
		}
	}
}

func (e *election) resign(ctx context.Context) {
	if e.leaseID != 0 {
		e.client.Revoke(ctx, e.leaseID)
	}
	e.publish(Event{LeaderID: "", LeaderAddr: "", Term: 0}) // No Leader
	e.logger.Info("resigned leadership")
}
