package graniteclient

import (
	"context"
	"fmt"
	"sync"

	"github.com/blobvault/genproto"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Client interface {
	GetChunk(ctx context.Context, chunkID, nodeAddr string) (*ChunkData, error)
	PutChunkBytes(ctx context.Context, chunkID, blobID string, chunkIndex int32, data []byte, nodeAddr string) (uint32, error)
	DeleteChunk(ctx context.Context, chunkID, nodeAddr string) error
}

type graniteClient struct {
	mu     sync.RWMutex
	conns  map[string]genproto.GraniteClient
	logger *zap.Logger
}

func NewGraniteClient(logger *zap.Logger) Client {
	return &graniteClient{
		conns:  make(map[string]genproto.GraniteClient),
		logger: logger,
	}
}

func (c *graniteClient) conn(addr string) (genproto.GraniteClient, error) {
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
		return nil, fmt.Errorf("connect to granite %s: %w", addr, err)
	}
	gc := genproto.NewGraniteClient(cc)
	c.conns[addr] = gc
	return gc, nil
}

func (c *graniteClient) GetChunk(ctx context.Context, chunkID, nodeAddr string) (*ChunkData, error) {
	gc, err := c.conn(nodeAddr)
	if err != nil {
		return nil, err
	}

	stream, err := gc.GetChunk(ctx, &genproto.GetChunkRequest{ChunkId: chunkID})
	if err != nil {
		return nil, fmt.Errorf("open get stream: %w", err)
	}

	// first message is always metadata
	first, err := stream.Recv()
	if err != nil {
		return nil, fmt.Errorf("recv chunk meta: %w", err)
	}
	meta, ok := first.Data.(*genproto.GetChunkResponse_Meta)
	if !ok {
		return nil, fmt.Errorf("expected metadata as first message")
	}

	return &ChunkData{
		Checksum: meta.Meta.Checksum,
		Size:     meta.Meta.SizeBytes,
		Reader:   &streamReader{stream: stream},
	}, nil
}

func (c *graniteClient) PutChunkBytes(ctx context.Context, chunkID, blobID string, chunkIndex int32, data []byte, nodeAddr string) (uint32, error) {
	gc, err := c.conn(nodeAddr)
	if err != nil {
		return 0, err
	}

	stream, err := gc.PutChunk(ctx)
	if err != nil {
		return 0, fmt.Errorf("open put stream: %w", err)
	}

	if err := stream.Send(&genproto.PutChunkRequest{
		Data: &genproto.PutChunkRequest_Meta{
			Meta: &genproto.PutChunkMeta{
				ChunkId:    chunkID,
				BlobId:     blobID,
				ChunkIndex: chunkIndex,
				SizeBytes:  int64(len(data)),
			},
		},
	}); err != nil {
		return 0, fmt.Errorf("send chunk meta: %w", err)
	}

	const frameSize = 1024 * 1024
	for i := 0; i < len(data); i += frameSize {
		end := i + frameSize
		if end > len(data) {
			end = len(data)
		}
		if err := stream.Send(&genproto.PutChunkRequest{
			Data: &genproto.PutChunkRequest_Chunk{Chunk: data[i:end]},
		}); err != nil {
			return 0, fmt.Errorf("send chunk data frame: %w", err)
		}
	}

	resp, err := stream.CloseAndRecv()
	if err != nil {
		return 0, fmt.Errorf("close put stream: %w", err)
	}
	return resp.Checksum, nil
}

func (c *graniteClient) DeleteChunk(ctx context.Context, chunkID, nodeAddr string) error {
	gc, err := c.conn(nodeAddr)
	if err != nil {
		return err
	}
	if _, err := gc.DeleteChunk(ctx, &genproto.DeleteChunkRequest{ChunkId: chunkID}); err != nil {
		return fmt.Errorf("delete chunk %s: %w", chunkID, err)
	}
	return nil
}
