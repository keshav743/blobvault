package server

import "go.uber.org/fx"

var Module = fx.Module("ObsidianServer",
	fx.Provide(NewHandler),
	fx.Provide(NewGRPCServer),
	fx.Invoke(RegisterLifecycle),
)
