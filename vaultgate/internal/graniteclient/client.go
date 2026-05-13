package graniteclient

import (
	"context"
	"fmt"

	"github.com/blobvault/genproto"
	"github.com/blobvault/vaultgate/config"
	"github.com/blobvault/vaultgate/internal/chunker"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Client interface {
	PutChunk(ctx context.Context, chunk chunker.Chunk, blobID string) (uint32, error)
	GetChunk(ctx context.Context, chunkID string) (*ChunkData, error)
	DeleteChunk(ctx context.Context, chunkID string) error
}

func NewGraniteClient(cfg config.Config, logger *zap.Logger) (Client, error) {
	conn, err := grpc.NewClient(cfg.GraniteAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, fmt.Errorf("connect to granite: %w", err)
	}
	return &client{
		client: genproto.NewGraniteClient(conn),
		logger: logger,
	}, nil
}

func (c *client) PutChunk(ctx context.Context, chunk chunker.Chunk, blobID string) (uint32, error) {
	stream, err := c.client.PutChunk(ctx)
	if err != nil {
		return 0, fmt.Errorf("open put stream: %w", err)
	}

	// send metadata as first message, as it expects that
	err = stream.Send(&genproto.PutChunkRequest{
		Data: &genproto.PutChunkRequest_Meta{
			Meta: &genproto.PutChunkMeta{
				ChunkId:    chunk.ID,
				BlobId:     blobID,
				ChunkIndex: int32(chunk.Index),
				SizeBytes:  int64(len(chunk.Data)),
			},
		},
	})
	if err != nil {
		return 0, fmt.Errorf("send chunk meta: %w", err)
	}

	// send data in 1MB frames
	const frameSize = 1024 * 1024
	for i := 0; i < len(chunk.Data); i += frameSize {
		end := i + frameSize
		if end > len(chunk.Data) {
			end = len(chunk.Data)
		}
		err = stream.Send(&genproto.PutChunkRequest{
			Data: &genproto.PutChunkRequest_Chunk{
				Chunk: chunk.Data[i:end],
			},
		})
		if err != nil {
			return 0, fmt.Errorf("send chunk data frame: %w", err)
		}
	}

	// close send side, get response -> sends an EOF
	resp, err := stream.CloseAndRecv()
	if err != nil {
		return 0, fmt.Errorf("close put stream: %w", err)
	}

	return resp.Checksum, nil
}

func (c *client) GetChunk(ctx context.Context, chunkID string) (*ChunkData, error) {
	stream, err := c.client.GetChunk(ctx, &genproto.GetChunkRequest{
		ChunkId: chunkID,
	})
	if err != nil {
		return nil, fmt.Errorf("open get stream: %w", err)
	}

	// first message is always metadata
	first, err := stream.Recv()
	if err != nil {
		return nil, fmt.Errorf("recv chunk meta: %w", err)
	}

	// Verify if it's metadata.
	meta, ok := first.Data.(*genproto.GetChunkResponse_Meta)
	if !ok {
		return nil, fmt.Errorf("expected metadata as first message")
	}

	// return a ChunkData with an io.Reader that pulls from the stream
	return &ChunkData{
		Checksum: meta.Meta.Checksum,
		Size:     meta.Meta.SizeBytes,
		Reader:   &graniteStreamReader{stream: stream},
	}, nil
}

func (c *client) DeleteChunk(ctx context.Context, chunkID string) error {
	if _, err := c.client.DeleteChunk(ctx, &genproto.DeleteChunkRequest{
		ChunkId: chunkID,
	}); err != nil {
		return fmt.Errorf("delete chunk %s: %w", chunkID, err)
	}
	return nil
}
