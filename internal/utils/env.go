package utils

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

func RequireEnv(key string) (string, error) {
	v := os.Getenv(key)
	if v == "" {
		return "", fmt.Errorf("required env var %q is not set", key)
	}
	return v, nil
}

// parse comma separated string → []string
func RequireStringSliceEnv(key, sep string) ([]string, error) {
	v, err := RequireEnv(key)
	if err != nil {
		return nil, err
	}
	return strings.Split(v, sep), nil
}

func RequireInt64Env(key string) (int64, error) {
	v, err := RequireEnv(key)
	if err != nil {
		return 0, err
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("env var %q must be an integer: %w", key, err)
	}
	return n, nil
}

func OptionalDurationEnv(key string, defaultVal time.Duration) time.Duration {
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
