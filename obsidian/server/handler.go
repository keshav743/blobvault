package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/blobvault/genproto"
	"github.com/blobvault/internal/types"
	"github.com/blobvault/obsidian/config"
	"github.com/blobvault/obsidian/internal/chunkplacement"
	"github.com/blobvault/obsidian/internal/store"
	"github.com/google/uuid"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Handler struct {
	genproto.UnimplementedObsidianServer
	cfg       config.Config
	logger    *zap.Logger
	placement *chunkplacement.ChunkPlacement
	store     store.Store
}

func NewHandler(store store.Store, logger *zap.Logger, cfg config.Config, placement *chunkplacement.ChunkPlacement) *Handler {
	return &Handler{
		cfg:       cfg,
		logger:    logger,
		store:     store,
		placement: placement,
	}
}

func (h *Handler) PutObject(ctx context.Context, req *genproto.PutObjectRequest) (*genproto.PutObjectResponse, error) {
	if req.GetBucket() == "" || req.GetKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "bucket and key are required")
	}

	// create bucket if not exists
	if err := h.store.CreateBucketIfNotExists(ctx, types.Bucket{
		ID:     uuid.NewString(),
		Name:   req.GetBucket(),
		Region: h.cfg.Region,
	}); err != nil {
		return nil, status.Errorf(codes.Internal, "create bucket: %v", err)
	}

	// get bucket — need ID for object creation
	bucket, err := h.store.GetBucket(ctx, req.GetBucket())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get bucket: %v", err)
	}

	// create object if not exists
	if err := h.store.CreateObjectIfNotExists(ctx, types.Object{
		ID:       uuid.NewString(),
		BucketID: bucket.ID,
		Key:      req.GetKey(),
	}); err != nil {
		return nil, status.Errorf(codes.Internal, "create object: %v", err)
	}

	// get object — need ID for version creation
	object, err := h.store.GetObject(ctx, bucket.ID, req.GetKey())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get object: %v", err)
	}

	// create pending version
	if err := h.store.CreateVersion(ctx, types.Version{
		ID:          req.GetVersionId(),
		ObjectID:    object.ID,
		BucketID:    bucket.ID,
		ContentType: req.GetContentType(),
		Status:      "pending",
	}); err != nil {
		return nil, status.Errorf(codes.Internal, "create version: %v", err)
	}

	// log and return response
	h.logger.Info("put object initiated",
		zap.String("bucket", req.GetBucket()),
		zap.String("key", req.GetKey()),
		zap.String("version_id", req.GetVersionId()),
	)
	return &genproto.PutObjectResponse{
		VersionId: req.GetVersionId(),
		ObjectId:  object.ID,
		BucketId:  bucket.ID,
	}, nil
}

func (h *Handler) CommitObject(ctx context.Context, req *genproto.CommitObjectRequest) (*genproto.CommitObjectResponse, error) {
	if req.GetVersionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "version_id is required")
	}

	// build chunk manifests from request and replication records
	manifests := make([]types.ChunkManifest, len(req.GetChunks()))
	replications := make([]types.ChunkReplication, 0)
	for i, chunk := range req.GetChunks() {
		manifests[i] = types.ChunkManifest{
			ID:          uuid.NewString(),
			VersionID:   req.GetVersionId(),
			BucketID:    req.GetBucketId(),
			ChunkIndex:  int(chunk.GetChunkIndex()),
			ChunkID:     chunk.GetChunkId(),
			SizeBytes:   chunk.GetSizeBytes(),
			ChecksumCRC: chunk.GetChecksumCrc(),
			NodeIDs:     chunk.GetNodeIds(),
		}

		confirmedSet := make(map[string]bool)
		for _, nodeID := range chunk.GetConfirmedNodeIds() {
			confirmedSet[nodeID] = true
		}
		for _, nodeID := range chunk.GetNodeIds() {
			status := types.ReplicationStatusPending
			if confirmedSet[nodeID] {
				status = types.ReplicationStatusComplete
			}
			replications = append(replications, types.ChunkReplication{
				ID:        uuid.NewString(),
				ChunkID:   chunk.GetChunkId(),
				VersionID: req.GetVersionId(),
				BucketID:  req.GetBucketId(),
				NodeID:    nodeID,
				Status:    status,
			})
		}
	}

	// store chunk manifests
	if err := h.store.CreateChunkManifests(ctx, manifests); err != nil {
		return nil, status.Errorf(codes.Internal, "create chunk manifests: %v", err)
	}

	// store replication records for repair job to pick up
	if err := h.store.CreateChunkReplications(ctx, replications); err != nil {
		return nil, status.Errorf(codes.Internal, "create replication records: %v", err)
	}

	// commit version — mark complete, set etag + size
	if err := h.store.CommitVersion(ctx, req.GetVersionId(), req.GetEtag(), req.GetSizeBytes()); err != nil {
		return nil, status.Errorf(codes.Internal, "commit version: %v", err)
	}

	// update object's latest version pointer
	if err := h.store.UpdateObjectLatestVersion(ctx, req.ObjectId, req.GetVersionId()); err != nil {
		return nil, status.Errorf(codes.Internal, "update latest version: %v", err)
	}

	// log and return response
	h.logger.Info("object committed",
		zap.String("version_id", req.GetVersionId()),
		zap.String("etag", req.GetEtag()),
		zap.Int64("size_bytes", req.GetSizeBytes()),
		zap.Int("chunks", len(manifests)),
	)
	return &genproto.CommitObjectResponse{
		VersionId: req.GetVersionId(),
	}, nil
}

func (h *Handler) GetChunkPlacement(ctx context.Context, req *genproto.GetChunkPlacementRequest) (*genproto.GetChunkPlacementResponse, error) {
	if req.GetVersionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "version_id is required")
	}

	// derive chunk_id deterministically
	chunkKey := fmt.Sprintf("%s:%d", req.GetVersionId(), req.GetChunkIndex())
	h256 := sha256.Sum256([]byte(chunkKey))
	chunkID := hex.EncodeToString(h256[:16]) // 32 hex chars

	// get placement from ring
	nodes, err := h.placement.GetPlacement(chunkKey, 3) // RF=3
	if err != nil {
		return nil, status.Errorf(codes.ResourceExhausted, "get placement: %v", err)
	}

	// extract node addresses
	addrs := make([]string, len(nodes))
	for i, n := range nodes {
		addrs[i] = n.Addr
	}

	// log and return response
	h.logger.Info("chunk placement decided",
		zap.String("chunk_id", chunkID),
		zap.Int32("chunk_index", req.GetChunkIndex()),
		zap.Strings("nodes", addrs),
	)
	return &genproto.GetChunkPlacementResponse{
		ChunkId:   chunkID,
		NodeAddrs: addrs,
	}, nil
}

func (h *Handler) GetChunkManifest(ctx context.Context, req *genproto.GetChunkManifestRequest) (*genproto.GetChunkManifestResponse, error) {
	if req.GetBucket() == "" || req.GetKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "bucket and key are required")
	}

	// get bucket
	bucket, err := h.store.GetBucket(ctx, req.GetBucket())
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Error(codes.NotFound, "bucket not found")
		}
		return nil, status.Errorf(codes.Internal, "get bucket: %v", err)
	}

	// get object
	object, err := h.store.GetObject(ctx, bucket.ID, req.GetKey())
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Error(codes.NotFound, "object not found")
		}
		return nil, status.Errorf(codes.Internal, "get object: %v", err)
	}

	// get latest version
	version, err := h.store.GetLatestVersion(ctx, object.ID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Error(codes.NotFound, "no version found")
		}
		return nil, status.Errorf(codes.Internal, "get latest version: %v", err)
	}

	// get chunk manifests — ordered by chunk_index
	manifests, err := h.store.GetChunkManifests(ctx, version.ID)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get chunk manifests: %v", err)
	}

	// build response
	chunks := make([]*genproto.ChunkManifestEntry, len(manifests))
	for i, m := range manifests {
		chunks[i] = &genproto.ChunkManifestEntry{
			ChunkIndex:  int32(m.ChunkIndex),
			ChunkId:     m.ChunkID,
			SizeBytes:   m.SizeBytes,
			ChecksumCrc: m.ChecksumCRC,
			NodeIds:     m.NodeIDs,
		}
	}

	// log and return response
	h.logger.Info("chunk manifest retrieved",
		zap.String("bucket", req.GetBucket()),
		zap.String("key", req.GetKey()),
		zap.String("version_id", version.ID),
		zap.Int("chunks", len(chunks)),
	)
	return &genproto.GetChunkManifestResponse{
		VersionId: version.ID,
		Etag:      version.ETag,
		SizeBytes: version.SizeBytes,
		Chunks:    chunks,
	}, nil
}

func (h *Handler) DeleteObject(ctx context.Context, req *genproto.DeleteObjectRequest) (*genproto.DeleteObjectResponse, error) {
	if req.GetBucket() == "" || req.GetKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "bucket and key are required")
	}

	// get bucket
	bucket, err := h.store.GetBucket(ctx, req.GetBucket())
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Error(codes.NotFound, "bucket not found")
		}
		return nil, status.Errorf(codes.Internal, "get bucket: %v", err)
	}

	// get object
	object, err := h.store.GetObject(ctx, bucket.ID, req.GetKey())
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Error(codes.NotFound, "object not found")
		}
		return nil, status.Errorf(codes.Internal, "get object: %v", err)
	}

	// get latest version
	version, err := h.store.GetLatestVersion(ctx, object.ID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Error(codes.NotFound, "no version found")
		}
		return nil, status.Errorf(codes.Internal, "get latest version: %v", err)
	}

	// get chunk manifests — need chunk IDs to return to Vault-Gate
	manifests, err := h.store.GetChunkManifests(ctx, version.ID)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get chunk manifests: %v", err)
	}

	// collect chunk manifests — return full entries with node_ids
	chunks := make([]*genproto.ChunkManifestEntry, len(manifests))
	for i, m := range manifests {
		chunks[i] = &genproto.ChunkManifestEntry{
			ChunkIndex:  int32(m.ChunkIndex),
			ChunkId:     m.ChunkID,
			SizeBytes:   m.SizeBytes,
			ChecksumCrc: m.ChecksumCRC,
			NodeIds:     m.NodeIDs,
		}
	}

	// mark version deleted
	if err := h.store.DeleteVersion(ctx, version.ID); err != nil {
		return nil, status.Errorf(codes.Internal, "delete version: %v", err)
	}

	// collect chunk IDs — Vault-Gate deletes from Granite
	chunkIDs := make([]string, len(manifests))
	for i, m := range manifests {
		chunkIDs[i] = m.ChunkID
	}

	// log and return response
	h.logger.Info("object deleted",
		zap.String("bucket", req.GetBucket()),
		zap.String("key", req.GetKey()),
		zap.String("version_id", version.ID),
		zap.Int("chunks", len(chunkIDs)),
	)

	return &genproto.DeleteObjectResponse{
		VersionId: version.ID,
		Chunks:    chunks,
	}, nil
}
