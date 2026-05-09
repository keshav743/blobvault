package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/blobvault/granite/config"
	"github.com/blobvault/granite/internal/checksum"
	"github.com/blobvault/granite/internal/chunkstore"
	"github.com/blobvault/granite/server"
	"github.com/blobvault/granite/types"
	"go.uber.org/fx"
)

func main() {
	fx.New(
		server.Module,
		config.Module,
		chunkstore.Module,
		checksum.Module,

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
