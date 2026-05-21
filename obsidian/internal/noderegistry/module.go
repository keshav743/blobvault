package noderegistry

import "go.uber.org/fx"

var Module = fx.Module("ObisidianNodeRegistry",
	fx.Provide(New),
)
