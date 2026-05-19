package server

import (
	"context"

	"github.com/blobvault/genproto"
	"github.com/blobvault/obsidian/config"
	"github.com/blobvault/obsidian/internal/store"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Handler struct {
	genproto.UnimplementedObsidianServer
	cfg    config.Config
	logger *zap.Logger
	store  store.Store
}

func NewHandler(store store.Store, logger *zap.Logger, cfg config.Config) *Handler {
	return &Handler{
		cfg:    cfg,
		logger: logger,
		store:  store,
	}
}

func (h *Handler) PutObject(ctx context.Context, req *genproto.PutObjectRequest) (*genproto.PutObjectResponse, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}

func (h *Handler) CommitObject(ctx context.Context, req *genproto.CommitObjectRequest) (*genproto.CommitObjectResponse, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}

func (h *Handler) GetChunkManifest(ctx context.Context, req *genproto.GetChunkManifestRequest) (*genproto.GetChunkManifestResponse, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}

func (h *Handler) DeleteObject(ctx context.Context, req *genproto.DeleteObjectRequest) (*genproto.DeleteObjectResponse, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
