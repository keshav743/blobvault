package leader

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blobvault/obsidian/config"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

const (
	leaseTTL          = 15 // seconds
	heartbeatInterval = 5 * time.Second
	retryInterval     = 2 * time.Second
)

type Election interface {
	Subscribe() <-chan Event
	IsLeader() bool
	CurrentLeader() Event
	Campaign(ctx context.Context)
}

type election struct {
	cfg           config.Config
	client        *clientv3.Client
	key           string
	ttl           int64
	leaseID       clientv3.LeaseID
	logger        *zap.Logger
	currentLeader atomic.Value // stores Event

	subscribers []chan Event
	subMu       sync.RWMutex
}

type LeaderInfo struct {
	NodeID string `json:"node_id"`
	Addr   string `json:"addr"`
}

type Event struct {
	LeaderID   string // current leader's node ID
	LeaderAddr string // current leader's address
	Term       int64  // etcd lease ID — useful for debugging
}
