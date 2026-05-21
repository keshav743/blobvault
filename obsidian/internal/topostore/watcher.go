package topostore

import (
	"context"
	"encoding/json"
	"fmt"
	"path"

	"github.com/blobvault/internal/types"
	"github.com/blobvault/obsidian/config"
	"github.com/blobvault/obsidian/internal/chunkplacement"
	"github.com/blobvault/obsidian/internal/noderegistry"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

type Watcher struct {
	etcd              *clientv3.Client
	region            string
	clusterID         string
	nodeRegistry      *noderegistry.Registry
	logger            *zap.Logger
	placementProvider *chunkplacement.ChunkPlacement
}

func NewWatcher(cfg config.Config, client *clientv3.Client, logger *zap.Logger, nodeRegistry *noderegistry.Registry, placementProvider *chunkplacement.ChunkPlacement) *Watcher {
	return &Watcher{
		etcd:              client,
		region:            cfg.Region,
		clusterID:         cfg.ClusterID,
		nodeRegistry:      nodeRegistry,
		logger:            logger,
		placementProvider: placementProvider,
	}
}

func RegisterWatchLifecycle(lifecycle fx.Lifecycle, w *Watcher) {
	lifecycle.Append(fx.Hook{
		OnStart: func(ctx context.Context) error {
			go w.Watch(context.Background())
			return nil
		},
		OnStop: func(ctx context.Context) error {
			return nil
		},
	})
}

func (w *Watcher) Watch(ctx context.Context) {
	prefix := fmt.Sprintf("/blob-vault/%s/clusters/%s/granite/nodes/", w.region, w.clusterID)
	w.getCurrentTopo(ctx, prefix)

	// then watch for changes
	watchCh := w.etcd.Watch(ctx, prefix, clientv3.WithPrefix())
	for resp := range watchCh {
		for _, event := range resp.Events {
			switch event.Type {
			case clientv3.EventTypePut:
				w.onNodeUpdated(event.Kv)
			case clientv3.EventTypeDelete:
				w.onNodeLeft(string(event.Kv.Key))
			}
		}
	}
}

func (w *Watcher) getCurrentTopo(ctx context.Context, prefix string) {
	resp, err := w.etcd.Get(ctx, prefix, clientv3.WithPrefix())
	if err != nil {
		w.logger.Error("failed to load existing nodes", zap.Error(err))
		return
	}
	for _, kv := range resp.Kvs {
		w.onNodeUpdated(kv)
	}
	w.logger.Info("loaded existing nodes", zap.Int("count", len(resp.Kvs)))
}

func (w *Watcher) onNodeUpdated(kv *mvccpb.KeyValue) {
	var node types.Node
	if err := json.Unmarshal(kv.Value, &node); err != nil {
		w.logger.Error("failed to parse registration", zap.String("key", string(kv.Key)), zap.Error(err))
		return
	}

	w.nodeRegistry.Add(node)
	w.placementProvider.AddNode(node)
	w.logger.Info("node updated in ring", zap.String("node_id", node.ID), zap.String("zone", node.Zone), zap.String("addr", node.Addr))
}

func (w *Watcher) onNodeLeft(key string) {
	nodeID := path.Base(key)
	w.placementProvider.RemoveNode(nodeID)
	w.nodeRegistry.Remove(nodeID)
	w.logger.Info("node removed from ring", zap.String("node_id", nodeID))
}
