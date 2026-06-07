package main

import (
	"github.com/blobvault/internal/checksum"
	"github.com/blobvault/internal/etcd"
	"github.com/blobvault/vaultgate/config"
	"github.com/blobvault/vaultgate/internal/chunker"
	"github.com/blobvault/vaultgate/internal/graniteclient"
	"github.com/blobvault/vaultgate/internal/manifest"
	"github.com/blobvault/vaultgate/internal/obsidianclient"
	"github.com/blobvault/vaultgate/server"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

func main() {
	fx.New(
		fx.Provide(zap.NewProduction),
		fx.Provide(NewEtcdClient),
		config.Module,
		server.Module,
		manifest.Module,
		checksum.Module,
		chunker.Module,
		graniteclient.Module,
		obsidianclient.Module,
	).Run()
}

func NewEtcdClient(cfg config.Config) (*clientv3.Client, error) {
	return etcd.NewClient(cfg.EtcdEndpoints)
}
