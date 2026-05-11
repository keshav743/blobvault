package server

import "go.uber.org/fx"

var Module = fx.Module("VaultGateServer",
	fx.Provide(NewHandler),
	fx.Provide(NewHTTPServer),
	fx.Invoke(RegisterLifecycle),
)
