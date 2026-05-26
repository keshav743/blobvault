package config

import (
	"fmt"

	"github.com/blobvault/internal/utils"
)

type Config struct {
	GRPCPort               int64
	Region                 string
	ClusterID              string
	PostgresDSN            string
	VNodesPerGraniteServer int
	EtcdEndpoints          []string // ETCD_ENDPOINTS comma separated
}

func Load() (Config, error) {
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
		ClusterID:              clusterID,
		PostgresDSN:            postgresDSN,
		VNodesPerGraniteServer: 150,
		EtcdEndpoints:          etcdEndpoints,
	}, nil
}
