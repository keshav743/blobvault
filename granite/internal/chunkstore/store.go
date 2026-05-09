package chunkstore

import (
	"context"
	"errors"
	"time"
)

var (
	ErrNotFound = errors.New("chunk not found")
)

type Status string

const (
	StatusHealthy       Status = "healthy"
	StatusCorrupt       Status = "corrupt"
	StatusPendingDelete Status = "pending_delete"
)

type ChunkMeta struct {
	ChunkID     string
	BlobID      string // for scrub reporting + orphan detection only
	ChunkIndex  int    // for scrub reporting only
	SizeBytes   int64
	ChecksumCRC uint32
	Status      Status
	CreatedAt   time.Time
}

type Store interface {
	Put(ctx context.Context, meta ChunkMeta) error
	Get(ctx context.Context, chunkID string) (*ChunkMeta, error)
	Delete(ctx context.Context, chunkID string) error
	Close() error
}
