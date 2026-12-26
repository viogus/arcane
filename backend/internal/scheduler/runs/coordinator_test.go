package runs

import (
	"context"
	"testing"
	"time"

	"github.com/go-openapi/testify/v2/require"

	"getarcane.dev/arcane/v3/pkg/envcontext"
	"getarcane.dev/types/v3"
)

// A job belonging to a docker-host environment must run against that environment's daemon, so the
// execution context it receives carries the endpoint; local and agent-backed runs stay unscoped.
func TestExecutionContextScopesDockerHostRunsToTheirDaemon(t *testing.T) {
	q := New(nil, nil, time.UTC)
	q.SetEnvironmentTargetResolver(func(_ context.Context, environmentID string) string {
		if environmentID == "dh-1" {
			return "tcp://192.168.2.33:2375"
		}
		return ""
	})

	dockerHostRun := types.SchedulerRun{EnvironmentID: "dh-1"}
	target, ok := envcontext.TargetFromContext(q.ExecutionContext(t.Context(), dockerHostRun, ""))
	require.True(t, ok)
	require.Equal(t, envcontext.Target{EnvironmentID: "dh-1", DockerHost: "tcp://192.168.2.33:2375"}, target)

	for _, run := range []types.SchedulerRun{{EnvironmentID: "0"}, {EnvironmentID: "env-agent"}, {}} {
		_, scoped := envcontext.TargetFromContext(q.ExecutionContext(t.Context(), run, ""))
		require.False(t, scoped, "environment %q must not be scoped to a daemon", run.EnvironmentID)
	}
}
