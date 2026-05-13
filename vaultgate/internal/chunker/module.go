package chunker

import "go.uber.org/fx"

var Module = fx.Module("VaultGateChunker",
	fx.Provide(NewChunker),
)
