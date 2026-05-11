package config

import "go.uber.org/fx"

var Module = fx.Module("VaultGateConfig",
	fx.Provide(Load),
)
