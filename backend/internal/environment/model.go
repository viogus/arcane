package environment

import (
	"strings"

	"getarcane.dev/arcane/v3/internal/database"
	"getarcane.dev/types/v3"
)

type EnvironmentStatus string

const (
	EnvironmentStatusOnline  EnvironmentStatus = "online"
	EnvironmentStatusOffline EnvironmentStatus = "offline"
	EnvironmentStatusError   EnvironmentStatus = "error"
	EnvironmentStatusPending EnvironmentStatus = "pending"
)

// DockerHostURL returns the configured Docker API endpoint for a docker-host environment, or an
// empty string for agent-backed environments.
func DockerHostURL(e *database.Environment) string {
	if e == nil || e.DockerHost == nil {
		return ""
	}
	return strings.TrimSpace(*e.DockerHost)
}

// IsDockerHost reports whether the manager talks to this environment's Docker API directly
// instead of routing through an Arcane agent tunnel.
func IsDockerHost(e *database.Environment) bool {
	return DockerHostURL(e) != ""
}

func toDTO(e *database.Environment) types.Environment {
	return types.Environment{ //exhaustruct:enforce
		ID:                   e.ID,
		Name:                 e.Name,
		ApiUrl:               e.ApiURL,
		Status:               e.Status,
		Enabled:              e.Enabled,
		LastSeen:             e.LastSeen,
		LastAgentTransport:   e.LastAgentTransport,
		AgentTransport:       nil,
		AgentSecurityMode:    nil,
		AgentSessionID:       nil,
		AgentInstance:        nil,
		AgentCapabilities:    nil,
		AgentRoundTripMs:     nil,
		AgentOpenStreams:     nil,
		Connected:            nil,
		ConnectedAt:          nil,
		LastHeartbeat:        nil,
		AgentMTLSCertificate: nil,
		AgentHost:            nil,
		AgentTunnelStats:     nil,
		DockerHost:           e.DockerHost,
		LocalDockerEnabled:   nil,
	}
}
