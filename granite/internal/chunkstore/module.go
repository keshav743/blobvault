package chunkstore

import "go.uber.org/fx"

var Module = fx.Module("GraniteChunkStore",
	fx.Provide(NewSQLiteStore),
)
