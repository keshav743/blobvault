package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/blobvault/genproto"
	"github.com/blobvault/granite/config"
	"github.com/blobvault/granite/internal/checksum"
	"github.com/blobvault/granite/internal/chunkstore"
	"github.com/blobvault/granite/types"
	"github.com/shirou/gopsutil/v4/disk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type Handler struct {
	genproto.UnimplementedGraniteServer

	cfg        config.Config
	checksum   checksum.StreamingChecksum
	chunkstore chunkstore.Store
}

func NewHandler(cfg config.Config, checksum checksum.StreamingChecksum, chunkstore chunkstore.Store) *Handler {
	return &Handler{
		cfg:        cfg,
		checksum:   checksum,
		chunkstore: chunkstore,
	}
}

func (h *Handler) PutChunk(stream genproto.Granite_PutChunkServer) error {
	req, err := stream.Recv()
	if err != nil {
		return status.Errorf(codes.Internal, "recv metadata: %v", err)
	}

	// First message should be metadata, subsequent requests will be chunk bytes
	metaReq, ok := req.Data.(*genproto.PutChunkRequest_Meta)
	if !ok || metaReq.Meta == nil {
		return status.Error(codes.InvalidArgument, "first message must be metadata")
	}

	meta := metaReq.Meta
	if meta.GetChunkId() == "" {
		return status.Error(codes.InvalidArgument, "chunk_id is required")
	}
	filePath, err := chunkPath(h.cfg.DataDir, meta.GetChunkId(), types.DefaultVolumeName)
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "invalid chunk_id: %v", err)
	}

	// Create the file before we accept the stream of data bytes
	file, err := os.Create(filePath)
	if err != nil {
		return status.Errorf(codes.Internal, "create chunk file: %v", err)
	}

	// Cleans up underlying file on any errors
	defer func() {
		file.Close()
		if err != nil {
			os.Remove(filePath)
		}
	}()

	var totalBytes int64
	hasher := h.checksum.Hasher()
	writer := io.MultiWriter(file, hasher)

	// Stream bytes into the file
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return status.Errorf(codes.Internal, "recv chunk bytes: %v", err)
		}

		chunkReq, ok := req.Data.(*genproto.PutChunkRequest_Chunk)
		if !ok {
			return status.Error(codes.InvalidArgument, "expected chunk message")
		}

		n, err := writer.Write(chunkReq.Chunk)
		if err != nil {
			return status.Errorf(codes.Internal, "write chunk: %v", err)
		}

		totalBytes += int64(n)
	}

	checksum := hasher.Sum32()
	createdAt := time.Now()

	err = h.chunkstore.Put(stream.Context(), chunkstore.ChunkMeta{
		ChunkID:     meta.GetChunkId(),
		BlobID:      meta.GetBlobId(),
		ChunkIndex:  int(meta.GetChunkIndex()),
		ChecksumCRC: checksum,
		SizeBytes:   totalBytes,
		Status:      genproto.ChunkStatus_CHUNK_STATUS_HEALTHY,
		CreatedAt:   createdAt,
	})
	if err != nil {
		return status.Errorf(codes.Internal, "failed to persist in meta store: %v", err)
	}

	return stream.SendAndClose(
		&genproto.PutChunkResponse{
			ChunkId:  meta.GetChunkId(),
			Checksum: checksum,
		},
	)
}

func (h *Handler) GetChunk(req *genproto.GetChunkRequest, stream grpc.ServerStreamingServer[genproto.GetChunkResponse]) error {
	if req.GetChunkId() == "" {
		return status.Error(codes.InvalidArgument, "chunk_id is required")
	}

	chunkMeta, err := h.chunkstore.Get(stream.Context(), req.GetChunkId())
	if err != nil {
		if errors.Is(err, chunkstore.ErrNotFound) {
			return status.Error(codes.NotFound, "chunk meta not found")
		}
		return status.Errorf(codes.Internal, "failed to get meta for chunk: %v", err)
	}

	filePath, err := chunkPath(h.cfg.DataDir, req.GetChunkId(), types.DefaultVolumeName)
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "failed to local chunk: %v", err)
	}

	file, err := os.Open(filePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return status.Errorf(codes.DataLoss, "chunk file missing, metadata exists: %v", err)
		}
		return status.Errorf(codes.Internal, "failed to open chunk file: %v", err)
	}
	defer file.Close()

	// Send the meta info for chunk first
	err = stream.Send(&genproto.GetChunkResponse{
		Data: &genproto.GetChunkResponse_Meta{
			Meta: &genproto.GetChunkMeta{
				ChunkId:    chunkMeta.ChunkID,
				SizeBytes:  chunkMeta.SizeBytes,
				Checksum:   chunkMeta.ChecksumCRC,
				ChunkIndex: int32(chunkMeta.ChunkIndex),
				BlobId:     chunkMeta.BlobID,
				Status:     chunkMeta.Status.Enum(),
			},
		},
	})
	if err != nil {
		return status.Errorf(codes.Internal, "failed to send meta info: %v", err)
	}

	// Stream bytes, compute checksum simultaneously
	hasher := h.checksum.Hasher()
	reader := io.TeeReader(file, hasher)
	buf := make([]byte, 1024*1024) // 1MB blocks
	for {
		// TODO: handle cancellation later
		n, err := reader.Read(buf)
		if n > 0 {
			if senderr := stream.Send(&genproto.GetChunkResponse{
				Data: &genproto.GetChunkResponse_Chunk{
					Chunk: buf[:n],
				},
			}); senderr != nil {
				return status.Errorf(codes.Internal, "failed to stream chunk bytes: %v", senderr)
			}
		}
		if err != nil {
			if err == io.EOF {
				break
			}
			return status.Errorf(codes.Internal, "failed reading chunk file: %v", err)
		}
	}

	calculatedChecksum := hasher.Sum32()
	if chunkMeta.ChecksumCRC != calculatedChecksum {
		return status.Errorf(codes.DataLoss, "chunk corrupted on disk, expected checksum: %d, calculated checksum: %d", chunkMeta.ChecksumCRC, calculatedChecksum)
	}

	return nil
}

func (h *Handler) DeleteChunk(ctx context.Context, req *genproto.DeleteChunkRequest) (*genproto.DeleteChunkResponse, error) {
	if req.GetChunkId() == "" {
		return nil, status.Error(codes.InvalidArgument, "chunk_id is required")
	}

	// Check existence first
	meta, err := h.chunkstore.Get(ctx, req.GetChunkId())
	if err != nil {
		if errors.Is(err, chunkstore.ErrNotFound) {
			return nil, status.Error(codes.NotFound, "chunk not found")
		}
		return nil, status.Errorf(codes.Internal, "get chunk metadata: %v", err)
	}

	filePath, err := chunkPath(h.cfg.DataDir, req.GetChunkId(), types.DefaultVolumeName)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "failed to local chunk: %v", err)
	}

	err = os.Remove(filePath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, status.Errorf(codes.Internal, "failed to delete chunk file: %v", err)
	}

	if err := h.chunkstore.Delete(ctx, req.GetChunkId()); err != nil {
		if errors.Is(err, chunkstore.ErrNotFound) {
			log.Println("meta info not found, chunk already deleted")
		} else {
			return nil, status.Errorf(codes.Internal, "failed to delete meta info: %v", err)
		}
	}

	return &genproto.DeleteChunkResponse{
		ChunkId: req.GetChunkId(),
		Size:    meta.SizeBytes,
	}, nil
}

func (h *Handler) ChunkStat(ctx context.Context, req *genproto.ChunkStatRequest) (*genproto.ChunkStatResponse, error) {
	if req.GetChunkId() == "" {
		return nil, status.Error(codes.InvalidArgument, "chunk_id is required")
	}

	meta, err := h.chunkstore.Get(ctx, req.GetChunkId())
	if err != nil {
		if errors.Is(err, chunkstore.ErrNotFound) {
			return nil, status.Error(codes.NotFound, "chunk not found")
		}
		return nil, status.Errorf(codes.Internal, "get chunk metadata: %v", err)
	}

	return &genproto.ChunkStatResponse{
		Meta: &genproto.GetChunkMeta{
			ChunkId:    req.GetChunkId(),
			Checksum:   meta.ChecksumCRC,
			SizeBytes:  meta.SizeBytes,
			BlobId:     meta.BlobID,
			ChunkIndex: int32(meta.ChunkIndex),
			Status:     meta.Status.Enum(),
			CreatedAt:  timestamppb.New(meta.CreatedAt),
		},
	}, nil
}

func (h *Handler) NodeHealth(ctx context.Context, _ *genproto.HealthRequest) (*genproto.HealthResponse, error) {
	stats, err := h.chunkstore.Stats(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to fetch stats from chunkstore: %v", err)
	}

	usage, err := disk.Usage(h.cfg.DataDir)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to get disk usage: %v", err)
	}

	nodeHealthStatus := genproto.NodeStatus_NODE_STATUS_HEALTHY
	if usage.UsedPercent >= h.cfg.DiskUsagePctLimit {
		nodeHealthStatus = genproto.NodeStatus_NODE_STATUS_UNHEALTHY
	} else if stats.CorruptChunks > h.cfg.CorruptChunkThreshold {
		nodeHealthStatus = genproto.NodeStatus_NODE_STATUS_DEGRADED
	}

	return &genproto.HealthResponse{
		NodeId:           h.cfg.NodeID,
		Region:           h.cfg.Region,
		Zone:             h.cfg.Zone,
		HealthyChunks:    stats.HealthyChunks,
		CorruptChunks:    stats.CorruptChunks,
		PendingDelete:    stats.PendingDelete,
		UsedBytes:        stats.UsedBytes,
		ReclaimableBytes: stats.ReclaimableBytes,
		CorruptBytes:     stats.CorruptBytes,
		Status:           nodeHealthStatus,
		UptimeSeconds:    int64(time.Since(h.cfg.RunningSince)),
	}, nil
}

func chunkPath(dataDir, chunkID, volume string) (string, error) {
	if len(chunkID) < 2 {
		return "", fmt.Errorf("chunk_id too short: %q", chunkID)
	}

	// First 2 hex chars → subdirectory
	// Gives 256 subdirs (00-ff), evenly distributes millions of files
	subdir := strings.ToLower(chunkID[:2])
	return filepath.Join(
		dataDir,
		"volumes", volume,
		"chunks", subdir,
		chunkID+".chunk",
	), nil
}
