package chunkstore

import (
	"context"
	"errors"
	"time"

	"github.com/blobvault/genproto"
)

var (
	ErrNotFound = errors.New("chunk not found")
)

type ChunkMeta struct {
	ChunkID     string
	BlobID      string // for scrub reporting + orphan detection only
	ChunkIndex  int    // for scrub reporting only
	SizeBytes   int64
	ChecksumCRC uint32
	Status      genproto.ChunkStatus
	CreatedAt   time.Time
}

type Stats struct {
	HealthyChunks    int64
	CorruptChunks    int64
	PendingDelete    int64
	UsedBytes        int64 // bytes used by healthy chunks
	CorruptBytes     int64 // bytes used by corrupt chunks (reclaimable after repair)
	ReclaimableBytes int64 // bytes used by pending_delete chunks
}

type Store interface {
	Put(ctx context.Context, meta ChunkMeta) error
	Get(ctx context.Context, chunkID string) (*ChunkMeta, error)
	Delete(ctx context.Context, chunkID string) error
	Stats(ctx context.Context) (Stats, error)
	Close() error
}
