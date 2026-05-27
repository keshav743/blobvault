package obsidianclient

import "go.uber.org/fx"

var Module = fx.Module("VaultGateObsidianClient",
	fx.Provide(NewClient),
)
