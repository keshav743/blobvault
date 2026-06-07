package repair

import "go.uber.org/fx"

var Module = fx.Module("ObsidianRepairer",
	fx.Provide(NewRepairer),
)
