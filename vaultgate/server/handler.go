package server

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/blobvault/internal/checksum"
	"github.com/blobvault/vaultgate/config"
	"github.com/blobvault/vaultgate/internal/chunker"
	"github.com/blobvault/vaultgate/internal/graniteclient"
	"github.com/blobvault/vaultgate/internal/manifest"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

type Handler struct {
	cfg           config.Config
	checksum      checksum.StreamingChecksum
	chunker       *chunker.Chunker
	graniteClient graniteclient.Client
	manifest      *manifest.Manifest
	logger        *zap.Logger
}

func NewHandler(
	cfg config.Config,
	checksum checksum.StreamingChecksum,
	chunker *chunker.Chunker,
	graniteClient graniteclient.Client,
	manifest *manifest.Manifest,
	logger *zap.Logger,
) *Handler {
	return &Handler{
		cfg:           cfg,
		checksum:      checksum,
		chunker:       chunker,
		graniteClient: graniteClient,
		manifest:      manifest,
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

	versionID := uuid.Must(uuid.NewV7()).String()
	oldChunkIDs, _ := h.manifest.Get(bucket, key)

	// For ETag: (Entity Tag) is an HTTP header field acting as a unique
	// identifier for a specific version of a web resource.
	md5Hasher := md5.New()
	var chunkIDs []string
	err := h.chunker.Stream(r.Context(), r.Body, bucket, key, versionID,
		func(ctx context.Context, chunk chunker.Chunk) error {
			md5Hasher.Write(chunk.Data)        // feed into ETag hasher
			chunkHasher := h.checksum.Hasher() // For per chunk transport verification
			chunkHasher.Write(chunk.Data)
			ourChecksum := chunkHasher.Sum32()
			graniteChecksum, err := h.graniteClient.PutChunk(ctx, chunk, bucket+"/"+key)
			if err != nil {
				return fmt.Errorf("put chunk %d: %w", chunk.Index, err)
			}
			if ourChecksum != graniteChecksum {
				_ = h.graniteClient.DeleteChunk(ctx, chunk.ID)
				return fmt.Errorf("chunk %d checksum mismatch", chunk.Index)
			}
			chunkIDs = append(chunkIDs, chunk.ID)
			return nil
		},
	)
	if err != nil {
		// cleanup already written chunks — orphan prevention
		for _, id := range chunkIDs {
			if cleanupErr := h.graniteClient.DeleteChunk(r.Context(), id); cleanupErr != nil {
				h.logger.Warn("failed to cleanup chunk after failed put", zap.String("chunk_id", id), zap.Error(cleanupErr))
			}
		}
		h.logger.Error("put failed", zap.String("bucket", bucket), zap.String("key", key), zap.Error(err))
		http.Error(w, "failed to store object", http.StatusInternalServerError)
		return
	}

	h.manifest.Put(bucket, key, chunkIDs)
	for _, id := range oldChunkIDs {
		if err := h.graniteClient.DeleteChunk(r.Context(), id); err != nil {
			h.logger.Warn("failed to delete old chunk", zap.String("chunk_id", id), zap.Error(err))
		}
	}

	etag := hex.EncodeToString(md5Hasher.Sum(nil))
	w.Header().Set("ETag", fmt.Sprintf("%q", etag))
	w.WriteHeader(http.StatusOK)
	h.logger.Info("object stored",
		zap.String("bucket", bucket),
		zap.String("key", key),
		zap.String("version_id", versionID),
		zap.String("etag", etag),
		zap.Int("chunks", len(chunkIDs)),
	)
}

func (h *Handler) HandleGet(w http.ResponseWriter, r *http.Request) {
	bucket := chi.URLParam(r, "bucket")
	key := chi.URLParam(r, "*")
	if bucket == "" || key == "" {
		http.Error(w, "bucket and key are required", http.StatusBadRequest)
		return
	}

	chunks, err := h.manifest.Get(bucket, key)
	if err != nil {
		if errors.Is(err, manifest.ManifestNotFoundError) {
			http.Error(w, "blob manifest not found", http.StatusNotFound)
			return
		}
		http.Error(w, "failed to get blob manifest", http.StatusInternalServerError)
		return
	}

	// Apparently we cannot modify headers once we start the steam it seems
	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(http.StatusOK)

	// Stream chunk one by one
	for _, chunkID := range chunks {
		chunkData, err := h.graniteClient.GetChunk(r.Context(), chunkID)
		if err != nil {
			h.logger.Error("get chunk failed", zap.String("chunk_id", chunkID), zap.Error(err))
			abortStream(w)
			return
		}

		// stream chunk to client + verify checksum simultaneously
		hasher := h.checksum.Hasher()
		tee := io.TeeReader(chunkData.Reader, hasher)
		if _, err := io.Copy(w, tee); err != nil {
			h.logger.Error("stream chunk failed", zap.String("chunk_id", chunkID), zap.Error(err))
			return
		}

		// If the chunk doesn't match the expected checksum, it's probably irrecoverrable
		// In that case, we should just take over the conn and close to prevent a successfull read.
		if hasher.Sum32() != chunkData.Checksum {
			h.logger.Error("checksum mismatch on read — corruption detected",
				zap.String("chunk_id", chunkID),
				zap.Uint32("expected", chunkData.Checksum),
				zap.Uint32("got", hasher.Sum32()),
			)
			abortStream(w)
			return
		}
	}

	h.logger.Info("object served",
		zap.String("bucket", bucket),
		zap.String("key", key),
		zap.Int("num_chunks", len(chunks)),
	)
}

func (h *Handler) HandleDelete(w http.ResponseWriter, r *http.Request) {
	bucket := chi.URLParam(r, "bucket")
	key := chi.URLParam(r, "*")
	if bucket == "" || key == "" {
		http.Error(w, "bucket and key are required", http.StatusBadRequest)
		return
	}

	chunks, err := h.manifest.Get(bucket, key)
	if err != nil {
		if errors.Is(err, manifest.ManifestNotFoundError) {
			http.Error(w, "blob manifest not found", http.StatusNotFound)
			return
		}
		h.logger.Error("get manifest failed", zap.String("key", key), zap.Error(err))
		http.Error(w, "failed to get blob manifest", http.StatusInternalServerError)
		return
	}

	// TODO: Delete Chunks
	for _, chunkID := range chunks {
		fmt.Println(chunkID)
	}

	if err := h.manifest.Delete(bucket, key); err != nil {
		if errors.Is(err, manifest.ManifestNotFoundError) {
			http.Error(w, "blob manifest not found", http.StatusNotFound)
			return
		}
		h.logger.Error("delete manifest failed", zap.String("key", key), zap.Error(err))
		http.Error(w, "failed to delete blob manifest", http.StatusInternalServerError)
		return
	}

	h.logger.Info("object deleted",
		zap.String("bucket", bucket),
		zap.String("key", key),
		zap.Int("num_chunks", len(chunks)),
	)
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) HandleHead(w http.ResponseWriter, r *http.Request) {
	bucket := chi.URLParam(r, "bucket")
	key := chi.URLParam(r, "*")
	if bucket == "" || key == "" {
		http.Error(w, "bucket and key are required", http.StatusBadRequest)
		return
	}

	_, err := h.manifest.Get(bucket, key)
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
	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) HandleListBucket(w http.ResponseWriter, r *http.Request) {
	http.Error(w, "not implemented", http.StatusNotImplemented)
}

// Use this when one of the chunks fail irrecoverrably, to close the connection
// abrubtly -> can do better, with trailing headers.
func abortStream(w http.ResponseWriter) {
	if hijacker, ok := w.(http.Hijacker); ok {
		conn, _, _ := hijacker.Hijack()
		conn.Close()
	}
}
