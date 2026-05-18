package config

import "go.uber.org/fx"

var Module = fx.Module("ObisidianConfig",
	fx.Provide(Load),
)
