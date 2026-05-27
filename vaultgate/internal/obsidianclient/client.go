package obsidianclient

import (
	"context"
	"fmt"

	"github.com/blobvault/genproto"
	"github.com/blobvault/vaultgate/config"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Client interface {
	PutObject(ctx context.Context, bucket, key, contentType string) (string, string, string, error)
	GetChunkPlacement(ctx context.Context, versionID string, chunkIndex int32, chunkSize int64) (string, []string, error)
	CommitObject(ctx context.Context, req CommitRequest) error
	GetChunkManifest(ctx context.Context, bucket, key string) (*ManifestResponse, error)
	DeleteObject(ctx context.Context, bucket, key string) (*ManifestResponse, error)
}

type client struct {
	client genproto.ObsidianClient
}

func NewClient(cfg config.Config) (Client, error) {
	conn, err := grpc.NewClient(cfg.ObsidianAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, fmt.Errorf("connect to obsidian: %w", err)
	}
	return &client{
		client: genproto.NewObsidianClient(conn),
	}, nil
}

func (c *client) PutObject(ctx context.Context, bucket, key, contentType string) (string, string, string, error) {
	resp, err := c.client.PutObject(ctx, &genproto.PutObjectRequest{
		Bucket:      bucket,
		Key:         key,
		ContentType: contentType,
	})
	if err != nil {
		return "", "", "", fmt.Errorf("put object: %w", err)
	}
	return resp.VersionId, resp.ObjectId, resp.BucketId, nil
}

func (c *client) GetChunkPlacement(ctx context.Context, versionID string, chunkIndex int32, chunkSize int64) (string, []string, error) {
	resp, err := c.client.GetChunkPlacement(ctx, &genproto.GetChunkPlacementRequest{
		VersionId:  versionID,
		ChunkIndex: chunkIndex,
		ChunkSize:  chunkSize,
	})
	if err != nil {
		return "", nil, fmt.Errorf("get chunk placement: %w", err)
	}
	return resp.ChunkId, resp.NodeAddrs, nil
}

func (c *client) CommitObject(ctx context.Context, req CommitRequest) error {
	chunks := make([]*genproto.ChunkManifestEntry, len(req.Chunks))
	for i, c := range req.Chunks {
		chunks[i] = &genproto.ChunkManifestEntry{
			ChunkIndex:  c.ChunkIndex,
			ChunkId:     c.ChunkID,
			SizeBytes:   c.SizeBytes,
			ChecksumCrc: c.ChecksumCRC,
			NodeIds:     c.NodeIDs,
		}
	}

	_, err := c.client.CommitObject(ctx, &genproto.CommitObjectRequest{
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

func (c *client) GetChunkManifest(ctx context.Context, bucket, key string) (*ManifestResponse, error) {
	resp, err := c.client.GetChunkManifest(ctx, &genproto.GetChunkManifestRequest{
		Bucket: bucket,
		Key:    key,
	})
	if err != nil {
		return nil, fmt.Errorf("get chunk manifest: %w", err)
	}

	chunks := make([]ChunkEntry, len(resp.Chunks))
	for i, c := range resp.Chunks {
		chunks[i] = ChunkEntry{
			ChunkIndex:  c.ChunkIndex,
			ChunkID:     c.ChunkId,
			SizeBytes:   c.SizeBytes,
			ChecksumCRC: c.ChecksumCrc,
			NodeIDs:     c.NodeIds,
		}
	}

	return &ManifestResponse{
		VersionID: resp.VersionId,
		ETag:      resp.Etag,
		SizeBytes: resp.SizeBytes,
		Chunks:    chunks,
	}, nil
}

func (c *client) DeleteObject(ctx context.Context, bucket, key string) (*ManifestResponse, error) {
	resp, err := c.client.DeleteObject(ctx, &genproto.DeleteObjectRequest{
		Bucket: bucket,
		Key:    key,
	})
	if err != nil {
		return nil, fmt.Errorf("delete object: %w", err)
	}

	// Need these details to issue deletes (best effort) / otherwise background job cleans up stuff
	chunks := make([]ChunkEntry, len(resp.Chunks))
	for i, c := range resp.Chunks {
		chunks[i] = ChunkEntry{
			ChunkIndex:  c.ChunkIndex,
			ChunkID:     c.ChunkId,
			SizeBytes:   c.SizeBytes,
			ChecksumCRC: c.ChecksumCrc,
			NodeIDs:     c.NodeIds,
		}
	}
	return &ManifestResponse{
		VersionID: resp.VersionId,
		Chunks:    chunks,
	}, nil
}
