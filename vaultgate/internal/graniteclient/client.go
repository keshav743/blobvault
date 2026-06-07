package graniteclient

import (
	"context"

	internal_gc "github.com/blobvault/internal/graniteclient"
	"github.com/blobvault/vaultgate/config"
	"github.com/blobvault/vaultgate/internal/chunker"
	"go.uber.org/zap"
)

// ChunkData is re-exported from the shared granite client so handler.go needs no import changes.
type ChunkData = internal_gc.ChunkData

// Client is the vaultgate-facing interface. PutChunk takes a chunker.Chunk so the
// quorum writer and handler don't need to know about the internal []byte signature.
type Client interface {
	PutChunk(ctx context.Context, chunk chunker.Chunk, blobID, nodeAddr string) (uint32, error)
	GetChunk(ctx context.Context, chunkID, nodeAddr string) (*ChunkData, error)
	DeleteChunk(ctx context.Context, chunkID, nodeAddr string) error
}

type client struct {
	internal internal_gc.Client
}

func NewGraniteClient(cfg config.Config, logger *zap.Logger) (Client, error) {
	return &client{
		internal: internal_gc.NewGraniteClient(logger),
	}, nil
}

func (c *client) PutChunk(ctx context.Context, chunk chunker.Chunk, blobID, nodeAddr string) (uint32, error) {
	return c.internal.PutChunkBytes(ctx, chunk.ID, blobID, int32(chunk.Index), chunk.Data, nodeAddr)
}

func (c *client) GetChunk(ctx context.Context, chunkID, nodeAddr string) (*ChunkData, error) {
	return c.internal.GetChunk(ctx, chunkID, nodeAddr)
}

func (c *client) DeleteChunk(ctx context.Context, chunkID, nodeAddr string) error {
	return c.internal.DeleteChunk(ctx, chunkID, nodeAddr)
}
