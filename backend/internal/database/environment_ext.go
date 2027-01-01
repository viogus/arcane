package database

import "strings"

// DockerHostURL returns the configured Docker API endpoint for a docker-host environment, or an
// empty string for agent-backed environments.
func (e Environment) DockerHostURL() string {
	if e.DockerHost == nil {
		return ""
	}
	return strings.TrimSpace(*e.DockerHost)
}

// IsDockerHost reports whether the manager talks to this environment's Docker API directly
// instead of routing through an Arcane agent tunnel.
func (e Environment) IsDockerHost() bool {
	return e.DockerHostURL() != ""
}
