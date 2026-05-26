package store

import "go.uber.org/fx"

var Module = fx.Module("ObdisianMetaStore",
	fx.Provide(NewStore),
	fx.Invoke(RegisterLifecycle),
)
