package topostore

import "go.uber.org/fx"

var Module = fx.Module("ObsidianTopoStore",
	fx.Provide(NewWatcher),
	fx.Invoke(RegisterWatchLifecycle),
)
