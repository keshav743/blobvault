package writer

import "go.uber.org/fx"

var Module = fx.Module("VaultGateQuoromWriter",
	fx.Provide(NewQuoromWriter),
	fx.Invoke(RegisterQuoromWriterLifecycle),
)
