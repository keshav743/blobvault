package config

import (
	"time"

	"github.com/blobvault/internal/utils"
)

type Config struct {
	HTTPPort          int64
	GraniteAddr       string
	ObsidianAddr      string
	PerChunkSizeBytes int64
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
}

func Load() (Config, error) {
	var cfg Config = Config{}
	var err error

	cfg.GraniteAddr, err = utils.RequireEnv("GRANITE_ADDR")
	if err != nil {
		return cfg, err
	}
	cfg.ObsidianAddr, err = utils.RequireEnv("OBSIDIAN_ADDR")
	if err != nil {
		return cfg, err
	}
	cfg.HTTPPort, err = utils.RequireInt64Env("HTTP_PORT")
	if err != nil {
		return cfg, err
	}
	cfg.PerChunkSizeBytes, err = utils.RequireInt64Env("PER_CHUNK_SIZE_BYTES")
	if err != nil {
		return cfg, err
	}

	cfg.ReadTimeout = utils.OptionalDurationEnv("READ_TIMEOUT", 30*time.Second)
	cfg.WriteTimeout = utils.OptionalDurationEnv("WRITE_TIMEOUT", 5*time.Minute)
	return cfg, nil
}
