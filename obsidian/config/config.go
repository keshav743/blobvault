package config

import (
	"fmt"

	"github.com/blobvault/internal/nodemeta"
	"github.com/blobvault/internal/utils"
)

type Config struct {
	GRPCPort               int64
	Region                 string
	DataDir                string
	ClusterID              string
	NodeID                 string
	NodeAddr               string
	CreatedAt              string
	PostgresDSN            string
	VNodesPerGraniteServer int
	EtcdEndpoints          []string // ETCD_ENDPOINTS comma separated
}

func Load() (Config, error) {
	dataDir, err := utils.RequireEnv("DATA_DIR")
	if err != nil || dataDir == "" {
		return Config{}, fmt.Errorf("can't find region")
	}

	meta, err := nodemeta.LoadOrCreateNodeMeta(dataDir)
	if err != nil {
		return Config{}, err
	}

	hostname, err := utils.RequireEnv("HOSTNAME")
	if err != nil {
		return Config{}, fmt.Errorf("HOSTNAME required")
	}

	region, err := utils.RequireEnv("INFRA_REGION")
	if err != nil || region == "" {
		return Config{}, fmt.Errorf("can't find region")
	}

	clusterID, err := utils.RequireEnv("CLUSTER_ID")
	if err != nil || region == "" {
		return Config{}, fmt.Errorf("can't find cluster_id")
	}

	postgresDSN, err := utils.RequireEnv("POSTGRES_DSN")
	if err != nil || region == "" {
		return Config{}, fmt.Errorf("can't find postgres_dsn")
	}

	grpcPort, err := utils.RequireInt64Env("GRPC_PORT")
	if err != nil || grpcPort == 0 {
		return Config{}, fmt.Errorf("can't find grpc_port")
	}

	etcdEndpoints, err := utils.RequireStringSliceEnv("ETCD_ENDPOINTS", ",")
	if err != nil || len(etcdEndpoints) == 0 {
		return Config{}, fmt.Errorf("can't find etcd addresses")
	}

	return Config{
		GRPCPort:               grpcPort,
		Region:                 region,
		DataDir:                dataDir,
		ClusterID:              clusterID,
		PostgresDSN:            postgresDSN,
		VNodesPerGraniteServer: 150,
		NodeID:                 meta.NodeID,
		NodeAddr:               fmt.Sprintf("%s:%s", hostname, grpcPort),
		CreatedAt:              meta.CreatedAt,
		EtcdEndpoints:          etcdEndpoints,
	}, nil
}
