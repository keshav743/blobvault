package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

type Config struct {
	HTTPPort          int64
	GraniteAddr       string
	PerChunkSizeBytes int64
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
}

func Load() (Config, error) {
	var cfg Config = Config{}
	var err error

	cfg.GraniteAddr, err = requireEnv("GRANITE_ADDR")
	if err != nil {
		return cfg, err
	}
	cfg.HTTPPort, err = requireInt64Env("HTTP_PORT")
	if err != nil {
		return cfg, err
	}
	cfg.PerChunkSizeBytes, err = requireInt64Env("PER_CHUNK_SIZE_BYTES")
	if err != nil {
		return cfg, err
	}

	cfg.ReadTimeout = optionalDurationEnv("READ_TIMEOUT", 30*time.Second)
	cfg.WriteTimeout = optionalDurationEnv("WRITE_TIMEOUT", 5*time.Minute)
	return cfg, nil
}

func requireEnv(key string) (string, error) {
	v := os.Getenv(key)
	if v == "" {
		return "", fmt.Errorf("required env var %q is not set", key)
	}
	return v, nil
}

func requireInt64Env(key string) (int64, error) {
	v, err := requireEnv(key)
	if err != nil {
		return 0, err
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("env var %q must be an integer: %w", key, err)
	}
	return n, nil
}

func optionalDurationEnv(key string, defaultVal time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return defaultVal
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return defaultVal
	}
	return d
}
