package main

import (
	"github.com/blobvault/internal/checksum"
	"github.com/blobvault/vaultgate/config"
	"github.com/blobvault/vaultgate/internal/chunker"
	"github.com/blobvault/vaultgate/internal/graniteclient"
	"github.com/blobvault/vaultgate/internal/manifest"
	"github.com/blobvault/vaultgate/internal/obsidianclient"
	"github.com/blobvault/vaultgate/server"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

func main() {
	fx.New(
		fx.Provide(zap.NewProduction),
		config.Module,
		server.Module,
		manifest.Module,
		checksum.Module,
		chunker.Module,
		graniteclient.Module,
		obsidianclient.Module,
	).Run()
}
