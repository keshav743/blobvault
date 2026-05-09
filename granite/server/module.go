package server

import (
	"go.uber.org/fx"
)

var Module = fx.Module("GraniteServer",
	fx.Provide(NewHandler),
	fx.Provide(NewGRPCServer),
	fx.Invoke(RegisterLifecycle),
)
