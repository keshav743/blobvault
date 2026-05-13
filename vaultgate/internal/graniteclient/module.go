package graniteclient

import "go.uber.org/fx"

var Module = fx.Module("GraniteClient",
	fx.Provide(NewGraniteClient),
)
