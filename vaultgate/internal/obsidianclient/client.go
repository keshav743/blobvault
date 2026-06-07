package obsidianclient

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/blobvault/genproto"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/fx"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/blobvault/vaultgate/config"
)

// TODO: Bucket to Cluster Mapping
type Client interface {
	PutObject(ctx context.Context, bucket, key, contentType string) (string, string, string, error)
	GetChunkPlacement(ctx context.Context, versionID string, chunkIndex int32, chunkSize int64) (string, []string, error)
	CommitObject(ctx context.Context, req CommitRequest) error
	GetChunkManifest(ctx context.Context, bucket, key string) (*ManifestResponse, error)
	DeleteObject(ctx context.Context, bucket, key string) (*ManifestResponse, error)
}

func NewClient(lc fx.Lifecycle, cfg config.Config, etcd *clientv3.Client, logger *zap.Logger) (Client, error) {
	c := &obsidianClient{
		cfg:     cfg,
		etcd:    etcd,
		logger:  logger,
		leaders: make(map[string]string),
		conns:   make(map[string]genproto.ObsidianClient),
	}

	lc.Append(fx.Hook{
		OnStart: func(ctx context.Context) error {
			if err := c.seed(ctx); err != nil {
				return err
			}
			go c.watch(context.Background())
			return nil
		},
	})
	return c, nil
}

func (c *obsidianClient) PutObject(ctx context.Context, bucket, key, contentType string) (string, string, string, error) {
	gc, err := c.resolve()
	if err != nil {
		return "", "", "", err
	}
	resp, err := gc.PutObject(ctx, &genproto.PutObjectRequest{
		Bucket:      bucket,
		Key:         key,
		ContentType: contentType,
	})
	if err != nil {
		return "", "", "", fmt.Errorf("put object: %w", err)
	}
	return resp.VersionId, resp.ObjectId, resp.BucketId, nil
}

func (c *obsidianClient) GetChunkPlacement(ctx context.Context, versionID string, chunkIndex int32, chunkSize int64) (string, []string, error) {
	gc, err := c.resolve()
	if err != nil {
		return "", nil, err
	}
	resp, err := gc.GetChunkPlacement(ctx, &genproto.GetChunkPlacementRequest{
		VersionId:  versionID,
		ChunkIndex: chunkIndex,
		ChunkSize:  chunkSize,
	})
	if err != nil {
		return "", nil, fmt.Errorf("get chunk placement: %w", err)
	}
	return resp.ChunkId, resp.NodeAddrs, nil
}

func (c *obsidianClient) CommitObject(ctx context.Context, req CommitRequest) error {
	gc, err := c.resolve()
	if err != nil {
		return err
	}
	chunks := make([]*genproto.ChunkManifestEntry, len(req.Chunks))
	for i, ch := range req.Chunks {
		chunks[i] = &genproto.ChunkManifestEntry{
			ChunkIndex:  ch.ChunkIndex,
			ChunkId:     ch.ChunkID,
			SizeBytes:   ch.SizeBytes,
			ChecksumCrc: ch.ChecksumCRC,
			NodeIds:     ch.NodeIDs,
		}
	}
	_, err = gc.CommitObject(ctx, &genproto.CommitObjectRequest{
		VersionId: req.VersionID,
		ObjectId:  req.ObjectID,
		BucketId:  req.BucketID,
		Etag:      req.ETag,
		SizeBytes: req.SizeBytes,
		Chunks:    chunks,
	})
	if err != nil {
		return fmt.Errorf("commit object: %w", err)
	}
	return nil
}

func (c *obsidianClient) GetChunkManifest(ctx context.Context, bucket, key string) (*ManifestResponse, error) {
	gc, err := c.resolve()
	if err != nil {
		return nil, err
	}
	resp, err := gc.GetChunkManifest(ctx, &genproto.GetChunkManifestRequest{
		Bucket: bucket,
		Key:    key,
	})
	if err != nil {
		return nil, fmt.Errorf("get chunk manifest: %w", err)
	}
	chunks := make([]ChunkEntry, len(resp.Chunks))
	for i, ch := range resp.Chunks {
		chunks[i] = ChunkEntry{
			ChunkIndex:  ch.ChunkIndex,
			ChunkID:     ch.ChunkId,
			SizeBytes:   ch.SizeBytes,
			ChecksumCRC: ch.ChecksumCrc,
			NodeIDs:     ch.NodeIds,
		}
	}
	return &ManifestResponse{
		VersionID: resp.VersionId,
		ETag:      resp.Etag,
		SizeBytes: resp.SizeBytes,
		Chunks:    chunks,
	}, nil
}

func (c *obsidianClient) DeleteObject(ctx context.Context, bucket, key string) (*ManifestResponse, error) {
	gc, err := c.resolve()
	if err != nil {
		return nil, err
	}
	resp, err := gc.DeleteObject(ctx, &genproto.DeleteObjectRequest{
		Bucket: bucket,
		Key:    key,
	})
	if err != nil {
		return nil, fmt.Errorf("delete object: %w", err)
	}
	chunks := make([]ChunkEntry, len(resp.Chunks))
	for i, ch := range resp.Chunks {
		chunks[i] = ChunkEntry{
			ChunkIndex:  ch.ChunkIndex,
			ChunkID:     ch.ChunkId,
			SizeBytes:   ch.SizeBytes,
			ChecksumCRC: ch.ChecksumCrc,
			NodeIDs:     ch.NodeIds,
		}
	}
	return &ManifestResponse{
		VersionID: resp.VersionId,
		Chunks:    chunks,
	}, nil
}

func (c *obsidianClient) seed(ctx context.Context) error {
	resp, err := c.etcd.Get(ctx, c.leaderPrefix(), clientv3.WithPrefix())
	if err != nil {
		return fmt.Errorf("seed obsidian leaders: %w", err)
	}
	prefix := c.leaderPrefix()
	for _, kv := range resp.Kvs {
		if !strings.HasSuffix(string(kv.Key), "/obsidian/leader") {
			continue
		}
		var info leaderInfo
		if err := json.Unmarshal(kv.Value, &info); err != nil || info.Addr == "" {
			continue
		}
		clusterID := clusterIDFromKey(prefix, string(kv.Key))
		c.mu.Lock()
		c.leaders[clusterID] = info.Addr
		c.mu.Unlock()
		c.logger.Info("obsidian client: seeded leader", zap.String("cluster_id", clusterID), zap.String("addr", info.Addr))
	}
	return nil
}

func (c *obsidianClient) watch(ctx context.Context) {
	prefix := c.leaderPrefix()
	watchCh := c.etcd.Watch(ctx, prefix, clientv3.WithPrefix())
	for {
		select {
		case resp, ok := <-watchCh:
			if !ok {
				return
			}
			for _, ev := range resp.Events {
				key := string(ev.Kv.Key)
				if !strings.HasSuffix(key, "/obsidian/leader") {
					continue
				}
				clusterID := clusterIDFromKey(prefix, key)
				switch ev.Type {
				case clientv3.EventTypePut:
					var info leaderInfo
					if err := json.Unmarshal(ev.Kv.Value, &info); err != nil || info.Addr == "" {
						continue
					}
					c.mu.Lock()
					c.leaders[clusterID] = info.Addr
					c.mu.Unlock()
					c.logger.Info("obsidian client: leader updated",
						zap.String("cluster_id", clusterID),
						zap.String("addr", info.Addr),
					)
				case clientv3.EventTypeDelete:
					c.mu.Lock()
					delete(c.leaders, clusterID)
					c.mu.Unlock()
					c.logger.Warn("obsidian client: leader lost",
						zap.String("cluster_id", clusterID),
					)
				}
			}
		case <-ctx.Done():
			return
		}
	}
}

// conn lazily dials and caches a gRPC client per leader address.
func (c *obsidianClient) conn(addr string) (genproto.ObsidianClient, error) {
	c.mu.RLock()
	if gc, ok := c.conns[addr]; ok {
		c.mu.RUnlock()
		return gc, nil
	}
	c.mu.RUnlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	if gc, ok := c.conns[addr]; ok {
		return gc, nil
	}
	cc, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("dial obsidian %s: %w", addr, err)
	}
	gc := genproto.NewObsidianClient(cc)
	c.conns[addr] = gc
	return gc, nil
}

// resolve returns the gRPC client for the current leader.
// TODO: accept clusterID once bucket→cluster routing is implemented.
func (c *obsidianClient) resolve() (genproto.ObsidianClient, error) {
	c.mu.RLock()
	var addr string
	for _, a := range c.leaders {
		addr = a
		break
	}
	c.mu.RUnlock()

	if addr == "" {
		return nil, fmt.Errorf("no obsidian leader available")
	}
	return c.conn(addr)
}

// leaderPrefix covers all cluster leader keys in this region.
// Key shape: /blob-vault/{region}/clusters/{clusterID}/obsidian/leader
func (c *obsidianClient) leaderPrefix() string {
	return fmt.Sprintf("/blob-vault/%s/clusters/", c.cfg.Region)
}

// clusterIDFromKey extracts the clusterID segment from a full etcd key.
func clusterIDFromKey(prefix, key string) string {
	suffix := strings.TrimPrefix(key, prefix)
	parts := strings.SplitN(suffix, "/", 2)
	return parts[0]
}
