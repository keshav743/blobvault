package checksum

import "go.uber.org/fx"

var Module = fx.Module("GraniteChecksum",
	fx.Provide(NewCRC32C),
)
