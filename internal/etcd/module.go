package etcd

import "go.uber.org/fx"

var Module = fx.Module("EtcdClient",
	fx.Provide(NewClient),
)
