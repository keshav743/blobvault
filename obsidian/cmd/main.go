package main

import (
	"github.com/blobvault/internal/etcd"
	"github.com/blobvault/obsidian/config"
	"github.com/blobvault/obsidian/internal/chunkplacement"
	obsidianetcd "github.com/blobvault/obsidian/internal/etcd"
	"github.com/blobvault/obsidian/internal/noderegistry"
	"github.com/blobvault/obsidian/internal/store"
	"github.com/blobvault/obsidian/server"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

func main() {
	fx.New(
		fx.Provide(zap.NewProduction),
		fx.Provide(NewEtcdClient),
		config.Module,
		store.Module,
		server.Module,
		noderegistry.Module,
		chunkplacement.Module,
		obsidianetcd.Module,
	).Run()
}

// TODO: Pass endpoints
func NewEtcdClient(cfg config.Config) (*clientv3.Client, error) {
	return etcd.NewClient(cfg.EtcdEndpoints)
}
