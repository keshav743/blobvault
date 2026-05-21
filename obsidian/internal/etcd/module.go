package etcd

import "go.uber.org/fx"

var Module = fx.Module("ObsidianEtcd",
	fx.Provide(NewWatcher),
	fx.Invoke(RegisterWatchLifecycle),
)
