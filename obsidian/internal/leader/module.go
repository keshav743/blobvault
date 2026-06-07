package leader

import (
	"go.uber.org/fx"
)

var Module = fx.Module("ObsidianLeaderElection",
	fx.Provide(NewElection),
	fx.Invoke(RegisterElectionLifecycle),
)
