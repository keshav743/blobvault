package chunkplacement

import "go.uber.org/fx"

var Module = fx.Module("ObsidianChunkPlacement",
	fx.Provide(NewProvider),
)
