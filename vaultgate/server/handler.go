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
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

type Handler struct {
	cfg            config.Config
	checksum       checksum.StreamingChecksum
	chunker        *chunker.Chunker
	graniteClient  graniteclient.Client
	obsidianclient obsidianclient.Client
	manifest       *manifest.Manifest
	logger         *zap.Logger
}

func NewHandler(
	cfg config.Config,
	checksum checksum.StreamingChecksum,
	chunker *chunker.Chunker,
	graniteClient graniteclient.Client,
	obsidianclient obsidianclient.Client,
	manifest *manifest.Manifest,
	logger *zap.Logger,
) *Handler {
	return &Handler{
		cfg:            cfg,
		checksum:       checksum,
		chunker:        chunker,
		graniteClient:  graniteClient,
		obsidianclient: obsidianclient,
		manifest:       manifest,
		logger:         logger,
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
	oldManifestEntry, _ := h.manifest.Get(bucket, key)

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

	etag := hex.EncodeToString(md5Hasher.Sum(nil))
	h.manifest.Put(bucket, key, chunkIDs, etag)
	for _, id := range oldManifestEntry.ChunkIDs {
		if err := h.graniteClient.DeleteChunk(r.Context(), id); err != nil {
			h.logger.Warn("failed to delete old chunk", zap.String("chunk_id", id), zap.Error(err))
		}
	}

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

	manifestEntry, err := h.manifest.Get(bucket, key)
	if err != nil {
		if errors.Is(err, manifest.ManifestNotFoundError) {
			http.Error(w, "blob manifest not found", http.StatusNotFound)
			return
		}
		http.Error(w, "failed to get blob manifest", http.StatusInternalServerError)
		return
	}

	// Apparently we cannot modify headers once we start the steam it seems
	w.Header().Set("Trailer", "X-Stream-Error")
	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(http.StatusOK)

	// Stream chunk one by one
	var streamError bool
	for _, chunkID := range manifestEntry.ChunkIDs {
		chunkData, err := h.graniteClient.GetChunk(r.Context(), chunkID)
		if err != nil {
			streamError = true
			h.logger.Error("get chunk failed", zap.String("chunk_id", chunkID), zap.Error(err))
			break
		}

		// stream chunk to client + verify checksum simultaneously
		hasher := h.checksum.Hasher()
		tee := io.TeeReader(chunkData.Reader, hasher)
		if _, err := io.Copy(w, tee); err != nil {
			streamError = true
			h.logger.Error("stream chunk failed", zap.String("chunk_id", chunkID), zap.Error(err))
			break
		}

		// If the chunk doesn't match the expected checksum, it's probably irrecoverrable
		// In that case, we should just take over the conn and close to prevent a successfull read.
		if hasher.Sum32() != chunkData.Checksum {
			streamError = true
			h.logger.Error("checksum mismatch on read — corruption detected",
				zap.String("chunk_id", chunkID),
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
			zap.Int("num_chunks", len(manifestEntry.ChunkIDs)),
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

	// delete chunks first — parallel, best effort
	// Left over will be removed by background jobs
	var wg sync.WaitGroup
	for _, chunkID := range manifestEntry.ChunkIDs {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			if err := h.graniteClient.DeleteChunk(r.Context(), id); err != nil {
				h.logger.Warn("delete chunk failed — will be cleaned up by scrub",
					zap.String("chunk_id", id),
					zap.Error(err),
				)
			}
		}(chunkID)
	}
	wg.Wait()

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
		zap.Int("num_chunks", len(manifestEntry.ChunkIDs)),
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
