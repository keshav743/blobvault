package server

import (
	"net/http"

	"github.com/blobvault/internal/checksum"
	"github.com/blobvault/vaultgate/config"
	"github.com/blobvault/vaultgate/internal/chunker"
	"github.com/blobvault/vaultgate/internal/graniteclient"
	"github.com/blobvault/vaultgate/internal/manifest"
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
	http.Error(w, "not implemented", http.StatusNotImplemented)
}

func (h *Handler) HandleGet(w http.ResponseWriter, r *http.Request) {
	http.Error(w, "not implemented", http.StatusNotImplemented)
}

func (h *Handler) HandleDelete(w http.ResponseWriter, r *http.Request) {
	http.Error(w, "not implemented", http.StatusNotImplemented)
}

func (h *Handler) HandleHead(w http.ResponseWriter, r *http.Request) {
	http.Error(w, "not implemented", http.StatusNotImplemented)
}

func (h *Handler) HandleListBucket(w http.ResponseWriter, r *http.Request) {
	http.Error(w, "not implemented", http.StatusNotImplemented)
}
