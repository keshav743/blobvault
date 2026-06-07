package repair

import (
	internal_gc "github.com/blobvault/internal/graniteclient"
	"go.uber.org/fx"
)

var Module = fx.Module("ObsidianRepairer",
	fx.Provide(internal_gc.NewGraniteClient),
	fx.Provide(NewRepairer),
)
