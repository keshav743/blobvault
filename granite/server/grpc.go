package server

import (
	"context"
	"fmt"
	"log"
	"net"

	"github.com/blobvault/genproto"
	"github.com/blobvault/granite/config"
	"go.uber.org/fx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func NewGRPCServer(lifecycle fx.Lifecycle, handler *Handler) *grpc.Server {
	srv := grpc.NewServer()
	genproto.RegisterGraniteServer(srv, handler)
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
			log.Println("Stopping gRPC server")
			srv.GracefulStop()
			if listener != nil {
				listener.Close()
			}
			return nil
		},
	})
}
