package server

import (
	"context"
	"fmt"
	"log"
	"net"
	"time"

	"github.com/blobvault/genproto"
	"github.com/blobvault/obsidian/config"
	"go.uber.org/fx"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func NewGRPCServer(lifecycle fx.Lifecycle, logger *zap.Logger, handler *Handler) *grpc.Server {
	srv := grpc.NewServer(
		grpc.ChainUnaryInterceptor(loggingInterceptor(logger)),
	)
	genproto.RegisterObsidianServer(srv, handler)
	reflection.Register(srv)
	return srv
}

func RegisterLifecycle(lifecycle fx.Lifecycle, srv *grpc.Server, cfg config.Config) {
	var listener net.Listener
	var err error
	lifecycle.Append(fx.Hook{
		OnStart: func(ctx context.Context) error {
			listener, err = net.Listen("tcp", fmt.Sprintf(":%s", cfg.GRPCPort))
			if err != nil {
				return err
			}
			go func() {
				if err := srv.Serve(listener); err != nil {
					log.Printf("gRPC Serve stopped: %v", err)
				}
			}()
			return nil
		},
		OnStop: func(ctx context.Context) error {
			log.Println("Stopping Obsidian gRPC server")
			srv.GracefulStop()
			if listener != nil {
				listener.Close()
			}
			return nil
		},
	})
}

func loggingInterceptor(logger *zap.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		logger.Info("gRPC request", zap.String("method", info.FullMethod), zap.Duration("duration", time.Since(start)), zap.Error(err))
		return resp, err
	}
}
