package main

import (
	"github.com/blobvault/vaultgate/config"
	"github.com/blobvault/vaultgate/internal/manifest"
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
	).Run()
}
