package topostore

import "go.uber.org/fx"

var Module = fx.Module("GraniteTopoServer",
	fx.Provide(NewHeartbeat),
	fx.Invoke(RegisterGraniteServer),
)
