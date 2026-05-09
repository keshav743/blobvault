package config

import "go.uber.org/fx"

var Module = fx.Module("GraniteConfig",
	fx.Provide(Load),
)
