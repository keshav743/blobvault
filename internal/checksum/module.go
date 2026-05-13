package checksum

import "go.uber.org/fx"

var Module = fx.Module("Checksum",
	fx.Provide(NewCRC32C),
)
