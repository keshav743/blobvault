package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/blobvault/granite/types"
	"github.com/blobvault/internal/utils"
	"github.com/google/uuid"
)

type Config struct {
	ClusterID             string
	NodeID                string
	Zone                  string
	Region                string
	DataDir               string
	Hostname              string
	EtcdEndpoints         []string // ETCD_ENDPOINTS comma separated
	GRPCPort              string
	CorruptChunkThreshold int64
	DiskUsagePctLimit     float64
	RunningSince          time.Time
}

func Load() (Config, error) {
	dataDir, infraZone, infraRegion, grpcPort, clusterID, err := loadEnv()
	if err != nil {
		return Config{}, err
	}

	meta, err := LoadOrCreateNodeMeta(dataDir)
	if err != nil {
		return Config{}, err
	}

	etcdEndpoints, err := utils.RequireStringSliceEnv("ETCD_ENDPOINTS", ",")
	if err != nil || len(etcdEndpoints) == 0 {
		return Config{}, fmt.Errorf("can't find etcd addresses")
	}

	hostname, err := utils.RequireEnv("HOSTNAME")
	if err != nil {
		return Config{}, fmt.Errorf("HOSTNAME required")
	}

	cfg := Config{
		ClusterID:             clusterID,
		NodeID:                meta.NodeID,
		Zone:                  infraZone,
		Region:                infraRegion,
		DataDir:               dataDir,
		Hostname:              hostname,
		EtcdEndpoints:         etcdEndpoints,
		GRPCPort:              grpcPort,
		CorruptChunkThreshold: 0,
		DiskUsagePctLimit:     95,
		RunningSince:          time.Now(),
	}

	log.Printf("Config: %+v", cfg)
	return cfg, nil
}

func LoadOrCreateNodeMeta(dataDir string) (types.NodeMeta, error) {
	path := filepath.Join(dataDir, types.NodeMetaFile)

	// Try reading existing
	data, err := os.ReadFile(path)
	if err == nil {
		var meta types.NodeMeta
		if err := json.Unmarshal(data, &meta); err != nil {
			return types.NodeMeta{}, fmt.Errorf("corrupt node.meta: %w", err)
		}
		return meta, nil
	}

	// First boot — generate and persist
	if !errors.Is(err, os.ErrNotExist) {
		return types.NodeMeta{}, fmt.Errorf("reading node.meta: %w", err)
	}

	meta := types.NodeMeta{
		NodeID:    uuid.NewString(),
		CreatedAt: time.Now().UTC().Format(time.RFC3339),
	}

	data, _ = json.MarshalIndent(meta, "", "  ")
	if err := os.WriteFile(path, data, 0644); err != nil {
		return types.NodeMeta{}, fmt.Errorf("writing node.meta: %w", err)
	}

	return meta, nil
}

func loadEnv() (dataDir, infraZone, infraRegion, grpcPort, clusterID string, err error) {
	var missing []string
	getRequired := func(key string) string {
		v := os.Getenv(key)
		if v == "" {
			missing = append(missing, key)
		}
		return v
	}

	dataDir = getRequired("DATA_DIR")
	infraZone = getRequired("INFRA_ZONE")
	infraRegion = getRequired("INFRA_REGION")
	grpcPort = getRequired("GRPC_PORT")
	clusterID = getRequired("CLUSTER_ID")

	if len(missing) > 0 {
		return "", "", "", "", "", fmt.Errorf("required env vars not set: %v", missing)
	}
	return dataDir, infraZone, infraRegion, grpcPort, clusterID, nil
}
