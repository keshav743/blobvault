package main

import (
	"github.com/blobvault/obsidian/config"
	"github.com/blobvault/obsidian/internal/store"
	"github.com/blobvault/obsidian/server"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

func main() {
	fx.New(
		fx.Provide(zap.NewProduction),
		config.Module,
		store.Module,
		server.Module,
	).Run()
}
