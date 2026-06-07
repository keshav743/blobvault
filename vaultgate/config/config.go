package config

import (
	"time"

	"github.com/blobvault/internal/utils"
)

type Config struct {
	HTTPPort          int64
	Region            string
	PerChunkSizeBytes int64
	EtcdEndpoints     []string
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
}

func Load() (Config, error) {
	var cfg Config
	var err error

	cfg.HTTPPort, err = utils.RequireInt64Env("HTTP_PORT")
	if err != nil {
		return cfg, err
	}
	cfg.Region, err = utils.RequireEnv("INFRA_REGION")
	if err != nil {
		return cfg, err
	}
	cfg.PerChunkSizeBytes, err = utils.RequireInt64Env("PER_CHUNK_SIZE_BYTES")
	if err != nil {
		return cfg, err
	}
	cfg.EtcdEndpoints, err = utils.RequireStringSliceEnv("ETCD_ENDPOINTS", ",")
	if err != nil {
		return cfg, err
	}

	cfg.ReadTimeout = utils.OptionalDurationEnv("READ_TIMEOUT", 30*time.Second)
	cfg.WriteTimeout = utils.OptionalDurationEnv("WRITE_TIMEOUT", 5*time.Minute)
	return cfg, nil
}
