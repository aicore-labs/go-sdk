package sdk

import "os"

// Environment variable names the host injects into every extension process
// (as-ext v1 §9).
const (
	EnvExtensionID      = "AGENT_STUDIO_EXTENSION_ID"
	EnvExtensionRoot    = "AGENT_STUDIO_EXTENSION_ROOT"
	EnvExtensionVersion = "AGENT_STUDIO_EXTENSION_VERSION"
	EnvExtensionData    = "AGENT_STUDIO_EXTENSION_DATA"
	EnvExtensionToken   = "AGENT_STUDIO_EXTENSION_TOKEN"
)

// Env mirrors the AGENT_STUDIO_EXTENSION_* variables of the current launch.
//
// DataDir is empty when the host does not configure a data directory, and
// Token is rotated on every launch. The token is the only credential for the
// loopback service; it must never be logged, written to disk or put in a URL.
type Env struct {
	ID      string
	Root    string
	Version string
	DataDir string
	Token   string
}

// ReadEnv reads the host-injected variables of the current process.
func ReadEnv() Env {
	return ReadEnvFrom(os.Getenv)
}

// ReadEnvFrom reads the host-injected variables through getenv so tests and
// embedders can supply their own lookup instead of mutating the process
// environment. A nil lookup yields an empty Env.
func ReadEnvFrom(getenv func(string) string) Env {
	if getenv == nil {
		return Env{}
	}
	return Env{
		ID:      getenv(EnvExtensionID),
		Root:    getenv(EnvExtensionRoot),
		Version: getenv(EnvExtensionVersion),
		DataDir: getenv(EnvExtensionData),
		Token:   getenv(EnvExtensionToken),
	}
}
