package manifest

import "go.uber.org/fx"

var Module = fx.Module("VaultGateManifest",
	fx.Provide(NewManifest),
)
