package obsidianclient

import (
	"sync"

	"github.com/blobvault/genproto"
	"github.com/blobvault/vaultgate/config"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

type obsidianClient struct {
	cfg    config.Config
	etcd   *clientv3.Client
	logger *zap.Logger

	mu      sync.RWMutex
	leaders map[string]string                  // clusterID → leaderAddr
	conns   map[string]genproto.ObsidianClient // leaderAddr → gRPC client
}

type leaderInfo struct {
	NodeID string `json:"node_id"`
	Addr   string `json:"addr"`
}

type ChunkEntry struct {
	ChunkIndex  int32
	ChunkID     string
	SizeBytes   int64
	ChecksumCRC uint32
	NodeIDs     []string
}

type CommitRequest struct {
	VersionID string
	ObjectID  string
	BucketID  string
	ETag      string
	SizeBytes int64
	Chunks    []ChunkEntry
}

type ManifestResponse struct {
	VersionID string
	ETag      string
	SizeBytes int64
	Chunks    []ChunkEntry
}
