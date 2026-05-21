package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/blobvault/granite/config"
	"github.com/blobvault/granite/internal/chunkstore"
	"github.com/blobvault/granite/internal/topostore"
	"github.com/blobvault/granite/server"
	"github.com/blobvault/granite/types"
	"github.com/blobvault/internal/checksum"
	"github.com/blobvault/internal/etcd"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

func main() {
	fx.New(
		server.Module,
		config.Module,
		chunkstore.Module,
		checksum.Module,
		topostore.Module,
		fx.Provide(zap.NewProduction),
		fx.Provide(NewEtcdClient),
		fx.Invoke(InitDataDir),
	).Run()
}

func InitDataDir(cfg config.Config) error {
	// /granite-data/volumes/{volume-id}/chunks/
	// Create all 256 subdirs: 00/ through ff/
	for i := 0; i < 256; i++ {
		subdir := filepath.Join(cfg.DataDir, "volumes", types.DefaultVolumeName, "chunks", fmt.Sprintf("%02x", i))
		if err := os.MkdirAll(subdir, 0755); err != nil {
			return err
		}
	}

	log.Printf("initialized data dir: %s (volume=%s)", cfg.DataDir, types.DefaultVolumeName)
	return nil
}

func NewEtcdClient(cfg config.Config) (*clientv3.Client, error) {
	return etcd.NewClient(cfg.EtcdEndpoints)
}
