package server

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"

	"github.com/blobvault/internal/checksum"
	"github.com/blobvault/vaultgate/config"
	"github.com/blobvault/vaultgate/internal/chunker"
	"github.com/blobvault/vaultgate/internal/graniteclient"
	"github.com/blobvault/vaultgate/internal/manifest"
	"github.com/blobvault/vaultgate/internal/obsidianclient"
	"github.com/blobvault/vaultgate/internal/writer"
	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Handler struct {
	cfg           config.Config
	checksum      checksum.StreamingChecksum
	chunker       *chunker.Chunker
	graniteClient graniteclient.Client
	obsidian      obsidianclient.Client
	manifest      *manifest.Manifest
	writer        *writer.QuoromWriter
	logger        *zap.Logger
}

func NewHandler(
	cfg config.Config,
	checksum checksum.StreamingChecksum,
	chunker *chunker.Chunker,
	graniteClient graniteclient.Client,
	obsidian obsidianclient.Client,
	manifest *manifest.Manifest,
	writer *writer.QuoromWriter,
	logger *zap.Logger,
) *Handler {
	return &Handler{
		cfg:           cfg,
		checksum:      checksum,
		chunker:       chunker,
		graniteClient: graniteClient,
		obsidian:      obsidian,
		manifest:      manifest,
		writer:        writer,
		logger:        logger,
	}
}

func (h *Handler) HandlePut(w http.ResponseWriter, r *http.Request) {
	bucket := chi.URLParam(r, "bucket")
	key := chi.URLParam(r, "*")
	if bucket == "" || key == "" {
		http.Error(w, "bucket and key are required", http.StatusBadRequest)
		return
	}

	// initiate upload — Obsidian creates bucket/object/version
	versionID, objectID, bucketID, err := h.obsidian.PutObject(
		r.Context(), bucket, key, r.Header.Get("Content-Type"),
	)
	if err != nil {
		h.logger.Error("put object failed", zap.String("bucket", bucket), zap.String("key", key), zap.Error(err))
		http.Error(w, "failed to initiate upload", http.StatusInternalServerError)
		return
	}

	md5Hasher := md5.New()
	var chunkEntries []obsidianclient.ChunkEntry
	var writtenChunks []struct{ id, addr string } // for cleanup on failure
	err = h.chunker.Stream(r.Context(), r.Body, bucket, key, versionID,
		func(ctx context.Context, chunk chunker.Chunk) error {
			md5Hasher.Write(chunk.Data)
			chunkID, nodeAddrs, err := h.obsidian.GetChunkPlacement(
				ctx, versionID, int32(chunk.Index), int64(len(chunk.Data)),
			)
			if err != nil {
				return fmt.Errorf("get placement chunk %d: %w", chunk.Index, err)
			}

			// transit checksum
			chunkHasher := h.checksum.Hasher()
			chunkHasher.Write(chunk.Data)
			ourChecksum := chunkHasher.Sum32()

			// fan out to all nodeAddrs with quorum
			chunk.ID = chunkID
			writerResult, err := h.writer.Write(ctx, chunk, bucket+"/"+key, nodeAddrs, ourChecksum)
			if err != nil {
				return fmt.Errorf("put chunk %d: %w", chunk.Index, err)
			}

			var successfulNodeIDs []string
			for _, result := range writerResult {
				successfulNodeIDs = append(successfulNodeIDs, result.NodeAddr)
				writtenChunks = append(writtenChunks, struct{ id, addr string }{chunkID, nodeAddrs[0]})
			}

			// one entry per chunk, not per result
			chunkEntries = append(chunkEntries, obsidianclient.ChunkEntry{
				ChunkIndex:  int32(chunk.Index),
				ChunkID:     chunkID,
				SizeBytes:   int64(len(chunk.Data)),
				ChecksumCRC: writerResult[0].Checksum, // all successful nodes have same checksum
				NodeIDs:     successfulNodeIDs,        // only nodes that confirmed
			})
			return nil
		},
	)

	// cleanup written chunks - on stream failures
	// writer internally does clean up on failed writes as well
	if err != nil {
		for _, c := range writtenChunks {
			if cleanupErr := h.graniteClient.DeleteChunk(r.Context(), c.id, c.addr); cleanupErr != nil {
				h.logger.Warn("cleanup failed", zap.String("chunk_id", c.id), zap.Error(cleanupErr))
			}
		}
		h.logger.Error("put failed", zap.String("bucket", bucket), zap.String("key", key), zap.Error(err))
		http.Error(w, "failed to store object", http.StatusInternalServerError)
		return
	}

	// commit to Obsidian
	etag := hex.EncodeToString(md5Hasher.Sum(nil))
	totalSize := int64(0)
	for _, c := range chunkEntries {
		totalSize += c.SizeBytes
	}

	if err := h.obsidian.CommitObject(r.Context(), obsidianclient.CommitRequest{
		VersionID: versionID,
		ObjectID:  objectID,
		BucketID:  bucketID,
		ETag:      etag,
		SizeBytes: totalSize,
		Chunks:    chunkEntries,
	}); err != nil {
		h.logger.Error("commit failed", zap.String("version_id", versionID), zap.Error(err))
		http.Error(w, "failed to commit upload", http.StatusInternalServerError)
		return
	}

	w.Header().Set("ETag", fmt.Sprintf("%q", etag))
	w.WriteHeader(http.StatusOK)
	h.logger.Info("object stored",
		zap.String("bucket", bucket),
		zap.String("key", key),
		zap.String("version_id", versionID),
		zap.String("etag", etag),
		zap.Int("chunks", len(chunkEntries)),
	)
}

func (h *Handler) HandleGet(w http.ResponseWriter, r *http.Request) {
	bucket := chi.URLParam(r, "bucket")
	key := chi.URLParam(r, "*")
	if bucket == "" || key == "" {
		http.Error(w, "bucket and key are required", http.StatusBadRequest)
		return
	}

	manifest, err := h.obsidian.GetChunkManifest(r.Context(), bucket, key)
	if err != nil {
		if isNotFound(err) {
			http.Error(w, "object not found", http.StatusNotFound)
			return
		}
		h.logger.Error("get chunk manifest failed", zap.String("bucket", bucket), zap.String("key", key), zap.Error(err))
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	// Apparently we cannot modify headers once we start the steam it seems
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("ETag", fmt.Sprintf("%q", manifest.ETag))
	w.Header().Set("Trailer", "X-Checksum-Error")
	w.WriteHeader(http.StatusOK)

	// Stream chunk one by one
	// Only trying once that too from the first node always
	// TODO: should try from other node if this errors out, should choose node intelligently
	var streamError bool
	for _, chunk := range manifest.Chunks {
		chunkData, err := h.graniteClient.GetChunk(r.Context(), chunk.ChunkID, chunk.NodeIDs[0])
		if err != nil {
			streamError = true
			h.logger.Error("get chunk failed", zap.String("chunk_id", chunk.ChunkID), zap.Error(err))
			break
		}

		// stream chunk to client + verify checksum simultaneously
		hasher := h.checksum.Hasher()
		tee := io.TeeReader(chunkData.Reader, hasher)
		if _, err := io.Copy(w, tee); err != nil {
			streamError = true
			h.logger.Error("stream chunk failed", zap.String("chunk_id", chunk.ChunkID), zap.Error(err))
			break
		}

		// If the chunk doesn't match the expected checksum, it's probably irrecoverrable
		// In that case, we should just take over the conn and close to prevent a successfull read.
		if hasher.Sum32() != chunkData.Checksum {
			streamError = true
			h.logger.Error("checksum mismatch on read — corruption detected",
				zap.String("chunk_id", chunk.ChunkID),
				zap.Uint32("expected", chunkData.Checksum),
				zap.Uint32("got", hasher.Sum32()),
			)
			break
		}
	}

	if streamError {
		w.Header().Set("X-Stream-Error", "data may be incomplete (or) corrupted")
	} else {
		w.Header().Set("X-Stream-Error", "none")
		h.logger.Info("object served",
			zap.String("bucket", bucket),
			zap.String("key", key),
			zap.Int("num_chunks", len(manifest.Chunks)),
		)
	}
}

func (h *Handler) HandleDelete(w http.ResponseWriter, r *http.Request) {
	bucket := chi.URLParam(r, "bucket")
	key := chi.URLParam(r, "*")
	if bucket == "" || key == "" {
		http.Error(w, "bucket and key are required", http.StatusBadRequest)
		return
	}

	// tell Obsidian to delete — get back chunk locations
	manifest, err := h.obsidian.DeleteObject(r.Context(), bucket, key)
	if err != nil {
		if isNotFound(err) {
			http.Error(w, "object not found", http.StatusNotFound)
			return
		}
		h.logger.Error("delete object failed", zap.String("bucket", bucket), zap.String("key", key), zap.Error(err))
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	// Delete chunks first — parallel, best effort
	// Left over will be removed by background jobs
	// For now, removing the data just from first node
	// TODO: will have to remove from all nodes
	var wg sync.WaitGroup
	for _, chunk := range manifest.Chunks {
		wg.Add(1)
		go func(chunk obsidianclient.ChunkEntry) {
			defer wg.Done()
			if err := h.graniteClient.DeleteChunk(r.Context(), chunk.ChunkID, chunk.NodeIDs[0]); err != nil {
				h.logger.Warn("delete chunk failed — will be cleaned up by scrub", zap.String("chunk_id", chunk.ChunkID), zap.Error(err))
			}
		}(chunk)
	}
	wg.Wait()

	w.WriteHeader(http.StatusNoContent)
	h.logger.Info("object deleted",
		zap.String("bucket", bucket),
		zap.String("key", key),
		zap.Int("chunks", len(manifest.Chunks)),
	)
}

func (h *Handler) HandleHead(w http.ResponseWriter, r *http.Request) {
	bucket := chi.URLParam(r, "bucket")
	key := chi.URLParam(r, "*")
	if bucket == "" || key == "" {
		http.Error(w, "bucket and key are required", http.StatusBadRequest)
		return
	}

	manifestEntry, err := h.manifest.Get(bucket, key)
	if err != nil {
		if errors.Is(err, manifest.ManifestNotFoundError) {
			http.Error(w, "blob manifest not found", http.StatusNotFound)
			return
		}
		h.logger.Error("get manifest failed", zap.String("key", key), zap.Error(err))
		http.Error(w, "failed to get blob manifest", http.StatusInternalServerError)
		return
	}

	// TODO: Set ETag
	w.Header().Set("ETag", fmt.Sprintf("%q", manifestEntry.ETag))
	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) HandleListBucket(w http.ResponseWriter, r *http.Request) {
	http.Error(w, "not implemented", http.StatusNotImplemented)
}

func isNotFound(err error) bool {
	return status.Code(err) == codes.NotFound
}
