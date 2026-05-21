package topostore

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/blobvault/granite/config"
	"github.com/blobvault/internal/types"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

const (
	leaseTTL          = 15 // seconds
	heartbeatInterval = 5 * time.Second
	etcdKeyFmt        = "/blob-vault/%s/clusters/%s/granite/nodes/%s"
)

type Heartbeat struct {
	client  *clientv3.Client
	cfg     config.Config
	logger  *zap.Logger
	leaseID clientv3.LeaseID
}

func NewHeartbeat(client *clientv3.Client, cfg config.Config, logger *zap.Logger) *Heartbeat {
	return &Heartbeat{
		client: client,
		cfg:    cfg,
		logger: logger,
	}
}

func RegisterGraniteServer(lc fx.Lifecycle, h *Heartbeat) {
	lc.Append(fx.Hook{
		OnStart: func(ctx context.Context) error {
			return h.register(ctx)
		},
		OnStop: func(ctx context.Context) error {
			return h.deregister(ctx)
		},
	})
}

func (h *Heartbeat) register(ctx context.Context) error {
	// create lease
	leaseResp, err := h.client.Grant(ctx, leaseTTL)
	if err != nil {
		return fmt.Errorf("create etcd lease: %w", err)
	}
	h.leaseID = leaseResp.ID

	// build node registration value
	node := types.Node{
		ID:        h.cfg.NodeID,
		Addr:      fmt.Sprintf("%s:%s", h.cfg.Hostname, h.cfg.GRPCPort),
		Zone:      h.cfg.Zone,
		Region:    h.cfg.Region,
		ClusterID: h.cfg.ClusterID,
	}
	data, err := json.Marshal(node)
	if err != nil {
		return fmt.Errorf("marshal node: %w", err)
	}

	// write to etcd with lease
	key := fmt.Sprintf(etcdKeyFmt, h.cfg.Region, h.cfg.ClusterID, h.cfg.NodeID)
	_, err = h.client.Put(ctx, key, string(data), clientv3.WithLease(h.leaseID))
	if err != nil {
		return fmt.Errorf("register in etcd: %w", err)
	}

	h.logger.Info("registered in etcd", zap.String("key", key), zap.String("zone", node.Zone), zap.String("addr", node.Addr))
	go h.keepAlive() // start heartbeat in background
	return nil
}

func (h *Heartbeat) keepAlive() {
	// etcd KeepAlive automatically renews the lease
	// returns a channel that receives responses
	ch, err := h.client.KeepAlive(context.Background(), h.leaseID)
	if err != nil {
		h.logger.Error("failed to start keepalive", zap.Error(err))
		return
	}

	for resp := range ch {
		if resp == nil { // drain the channel (from claude) -> otherwise buffer fills up it seems.
			h.logger.Warn("keepalive channel closed — lease may have expired")
			return
		}
	}
}

// revoke lease — key disappears immediately,as the server shuts down
func (h *Heartbeat) deregister(ctx context.Context) error {
	_, err := h.client.Revoke(ctx, h.leaseID)
	if err != nil {
		return fmt.Errorf("revoke etcd lease: %w", err)
	}
	h.logger.Info("deregistered from etcd")
	return nil
}
